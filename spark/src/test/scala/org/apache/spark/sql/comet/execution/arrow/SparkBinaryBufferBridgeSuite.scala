/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.comet.execution.arrow

import java.nio.file.{Files, Paths}
import java.sql.{Date, Timestamp}
import java.time.LocalDateTime

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.Using

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import org.apache.arrow.c.{ArrowArray, ArrowSchema, Data}
import org.apache.arrow.memory.{ArrowBuf, BufferAllocator, OutOfMemoryException, RootAllocator}
import org.apache.arrow.vector._
import org.apache.arrow.vector.compare.VectorEqualsVisitor
import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, FieldType}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}

class SparkBinaryBufferBridgeSuite extends AnyFunSuite with Matchers {
  import SparkBinaryBufferBridge.borrowable

  private val flat = StructType(
    Seq(
      StructField("boolean", BooleanType),
      StructField("byte", ByteType),
      StructField("short", ShortType),
      StructField("int", IntegerType),
      StructField("long", LongType),
      StructField("float", FloatType),
      StructField("double", DoubleType),
      StructField("decimal", DecimalType(10, 2)),
      StructField("wide_decimal", DecimalType(38, 6)),
      StructField("date", DateType),
      StructField("timestamp", TimestampType),
      StructField("timestamp_ntz", TimestampNTZType),
      StructField("string", StringType),
      StructField("binary", BinaryType),
      StructField("all_null", StringType),
      StructField("all_null_int", IntegerType),
      StructField("no_null", LongType)))

  private val nested = StructType(
    Seq(
      StructField("array", ArrayType(IntegerType)),
      StructField(
        "struct",
        StructType(Seq(StructField("a", LongType), StructField("b", StringType)))),
      StructField("map", MapType(StringType, IntegerType))))

  private val mixed = StructType(flat.fields.take(4) ++ nested.fields ++ flat.fields.drop(4))

  /** A value for every field of `mixed`, null at a different period in every column. */
  private def row(schema: StructType, i: Int): Row = {
    val values = Map[String, Any](
      "boolean" -> (i % 3 == 0),
      "byte" -> (i - 5).toByte,
      "short" -> (i * 1000).toShort,
      "int" -> (i * 100003 - 7),
      "long" -> (i * 10000000019L - 3),
      "float" -> (if (i == 4) -0.0f else i / 7.0f),
      "double" -> (if (i == 4) Double.NegativeInfinity else i / 3.0),
      "decimal" -> new java.math.BigDecimal(java.math.BigInteger.valueOf(i * 1234567L - 99), 2),
      "wide_decimal" -> new java.math.BigDecimal(
        new java.math.BigInteger("-12345678901234567890123456789012")
          .add(java.math.BigInteger.valueOf(i)),
        6),
      "date" -> Date.valueOf("2020-02-28").toLocalDate.plusDays(i * 400L - 800),
      "timestamp" -> new Timestamp(1600000000123L + i * 86400017L).toInstant,
      "timestamp_ntz" -> LocalDateTime.of(1969, 12, 31, 23, 59, 58).plusSeconds(i),
      "string" -> (if (i % 5 == 0) "" else s"värde-$i" * (i % 4)),
      "binary" -> (if (i % 5 == 1) Array.emptyByteArray else Array.fill(i % 6)((i - 3).toByte)),
      "no_null" -> i.toLong,
      "array" -> Seq[Any](i, null, i + 1).take(i % 4),
      "struct" -> Row(if (i % 3 == 0) null else i.toLong, s"b$i"),
      "map" -> Map(s"k$i" -> i))
    Row.fromSeq(schema.fields.toSeq.zipWithIndex.map { case (field, column) =>
      values.get(field.name) match {
        case Some(value) if field.name == "no_null" || (i + column) % (column % 4 + 2) != 0 =>
          value
        case _ => null
      }
    })
  }

  private def rows(schema: StructType, range: Range): Seq[Row] = range.map(row(schema, _))

  private def wrap(vectors: Iterable[_ <: ValueVector], rows: Int): ColumnarBatch =
    new ColumnarBatch(vectors.map(new ArrowColumnVector(_): ColumnVector).toArray, rows)

  /** The batch that Spark's Arrow cache would hand over, owned by `allocator`. */
  private def sparkBatch(
      schema: StructType,
      rows: Seq[Row],
      allocator: BufferAllocator): ColumnarBatch = {
    val root = VectorSchemaRoot.create(Utils.toArrowSchema(schema, "UTC"), allocator)
    val writer = ArrowWriter.create(root, rows.size)
    val toCatalyst = CatalystTypeConverters.createToCatalystConverter(schema)
    rows.foreach(row => writer.write(toCatalyst(row).asInstanceOf[InternalRow]))
    writer.finish()
    wrap(root.getFieldVectors.asScala, rows.size)
  }

  private def sourceVectors(batch: ColumnarBatch): Seq[FieldVector] =
    (0 until batch.numCols()).map(
      batch.column(_).asInstanceOf[ArrowColumnVector].getValueVector.asInstanceOf[FieldVector])

  private def comparable(row: Any): Seq[Any] =
    row.asInstanceOf[Row].toSeq.map {
      case bytes: Array[Byte] => bytes.toSeq
      case other => other
    }

  // Reads through Spark's own accessors, which test validity rather than rely on the value that
  // an Arrow getter returns for a null.
  private def read(schema: StructType, root: VectorSchemaRoot): Seq[Seq[Any]] = {
    val toScala = CatalystTypeConverters.createToScalaConverter(schema)
    wrap(root.getFieldVectors.asScala, root.getRowCount)
      .rowIterator()
      .asScala
      .map(row => comparable(toScala(row)))
      .toSeq
  }

  private def within(buffer: ArrowBuf, address: Long): Boolean =
    address >= buffer.memoryAddress() && address < buffer.memoryAddress() + buffer.capacity()

  /** Requires `out` to hold rows of `source` from `start` on in the memory `source` owns. */
  private def assertRetained(source: FieldVector, out: FieldVector, start: Int): Unit = {
    def bits(sourceBuffer: ArrowBuf, address: Long): Unit =
      if (start % 8 == 0) {
        address shouldBe sourceBuffer.memoryAddress() + start / 8
      } else {
        // Bits that start inside a byte cannot be shared.
        within(sourceBuffer, address) shouldBe false
      }
    bits(source.getValidityBuffer, out.getValidityBufferAddress)
    source match {
      case _: BitVector => bits(source.getDataBuffer, out.getDataBufferAddress)
      case fixed: BaseFixedWidthVector =>
        out.getDataBufferAddress shouldBe
          source.getDataBufferAddress + start.toLong * fixed.getTypeWidth
      case variable: BaseVariableWidthVector =>
        out.getDataBufferAddress shouldBe
          source.getDataBufferAddress + variable.getStartOffset(start)
        if (variable.getStartOffset(start) == 0) {
          out.getOffsetBufferAddress shouldBe source.getOffsetBufferAddress + start * 4L
        } else {
          // Offsets that do not start at zero are rebased into a new buffer.
          within(source.getOffsetBuffer, out.getOffsetBufferAddress) shouldBe false
        }
    }
  }

  private def isFlat(vector: FieldVector): Boolean =
    vector.isInstanceOf[BaseFixedWidthVector] || vector.isInstanceOf[BaseVariableWidthVector]

  /**
   * Reads `batches` through the retaining reader and through C Data. Each Arrow batch must equal
   * what the copying writer produces for the same rows, share the flat columns' memory with the
   * source, and stay readable after Spark closed the source. Every allocator must end empty.
   */
  private def check(schema: StructType, batches: Seq[Seq[Row]], batchSize: Int): Unit = {
    Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
    val toCatalyst = CatalystTypeConverters.createToCatalystConverter(schema)
    val toScala = CatalystTypeConverters.createToScalaConverter(schema)
    val expected = batches.flatten.map(row => comparable(toScala(toCatalyst(row))))
    val arrowSchema = Utils.toArrowSchema(schema, "UTC")
    Using.Manager { use =>
      val spark = use(new RootAllocator(Long.MaxValue))
      val comet = use(new RootAllocator(Long.MaxValue))
      val consumer = use(new RootAllocator(Long.MaxValue))
      val child = spark.newChildAllocator("spark-cache", 0, Long.MaxValue)
      val inputs = batches.map(sparkBatch(schema, _, child))
      val nonEmpty = inputs.filter(_.numRows() > 0).iterator.buffered
      val imported = ArrayBuffer.empty[VectorSchemaRoot]
      var retained = 0
      var emitted = 0
      try {
        Using.resource(
          new SparkColumnarArrowReader(
            comet,
            arrowSchema,
            inputs.iterator,
            batchSize,
            onZeroCopyBatch = Some(() => retained += 1))) { reader =>
          var start = 0
          while (reader.loadNextBatch()) {
            val out = reader.getVectorSchemaRoot
            val input = nonEmpty.head
            val sources = sourceVectors(input)
            Using.resource(VectorSchemaRoot.create(arrowSchema, comet)) { copied =>
              val writer = ArrowWriter.create(copied, out.getRowCount)
              writer.writeColumns(wrap(sources, input.numRows()), start, out.getRowCount)
              writer.finish()
              out.getRowCount shouldBe copied.getRowCount
              out.getFieldVectors.asScala
                .zip(copied.getFieldVectors.asScala)
                .zip(sources)
                .foreach { case ((vector, copy), source) =>
                  withClue(s"${vector.getField.getName} from row $start: ") {
                    vector.getClass shouldBe copy.getClass
                    vector.getField shouldBe copy.getField
                    vector.getValueCount shouldBe copy.getValueCount
                    vector.getNullCount shouldBe copy.getNullCount
                    VectorEqualsVisitor.vectorEquals(vector, copy) shouldBe true
                    if (isFlat(source)) {
                      assertRetained(source, vector, start)
                    } else {
                      within(source.getValidityBuffer, vector.getValidityBufferAddress) shouldBe
                        false
                    }
                  }
                }
            }
            Using.Manager { ffi =>
              val array = ffi(ArrowArray.allocateNew(comet))
              val ffiSchema = ffi(ArrowSchema.allocateNew(comet))
              Data.exportVectorSchemaRoot(comet, out, null, array, ffiSchema)
              imported += Data.importVectorSchemaRoot(consumer, array, ffiSchema, null)
            }.get
            emitted += 1
            start += out.getRowCount
            if (start == input.numRows()) {
              nonEmpty.next()
              start = 0
            }
          }
        }
        nonEmpty.hasNext shouldBe false
        retained shouldBe emitted
        inputs.foreach(_.close())
        child.close()
        imported.flatMap(read(schema, _)).toSeq shouldBe expected
      } finally {
        imported.foreach(_.close())
        // Vector and allocator closes are idempotent after the explicit source close above.
        inputs.foreach(_.close())
        child.close()
      }
      spark.getAllocatedMemory shouldBe 0L
      comet.getAllocatedMemory shouldBe 0L
      consumer.getAllocatedMemory shouldBe 0L
    }.get
  }

  // 0 emits each source batch whole. 8 and 16 slice on a byte, 3 and 7 inside one.
  for (batchSize <- Seq(0, 3, 7, 8, 16)) {
    test(s"retains every flat column through C Data and source close, batch size $batchSize") {
      check(flat, Seq(rows(flat, 0 until 21)), batchSize)
    }

    test(s"retains the flat columns beside copied nested ones, batch size $batchSize") {
      check(mixed, Seq(rows(mixed, 0 until 21)), batchSize)
    }
  }

  test("retains a single binary column") {
    val schema = StructType(Seq(StructField("binary", BinaryType)))
    for (batchSize <- Seq(0, 2, 4)) {
      check(schema, Seq(rows(schema, 0 until 6)), batchSize)
    }
  }

  test("skips empty source batches and emits each of the others separately") {
    for (schema <- Seq(flat, mixed); batchSize <- Seq(0, 4)) {
      check(
        schema,
        Seq(
          Seq.empty,
          rows(schema, 0 until 5),
          Seq.empty,
          Seq.empty,
          rows(schema, 5 until 8),
          rows(schema, 8 until 9),
          Seq.empty),
        batchSize)
    }
  }

  test("copies a batch that has no flat column") {
    Using.Manager { use =>
      val spark = use(new RootAllocator(Long.MaxValue))
      val comet = use(new RootAllocator(Long.MaxValue))
      val input = sparkBatch(nested, rows(nested, 0 until 5), spark)
      try {
        var retained = 0
        Using.resource(
          new SparkColumnarArrowReader(
            comet,
            Utils.toArrowSchema(nested, "UTC"),
            Iterator(input, input),
            10,
            onZeroCopyBatch = Some(() => retained += 1))) { reader =>
          reader.loadNextBatch() shouldBe true
          // The copying path fills one Arrow batch from both source batches.
          reader.getVectorSchemaRoot.getRowCount shouldBe 10
          reader.loadNextBatch() shouldBe false
        }
        retained shouldBe 0
      } finally {
        input.close()
      }
      spark.getAllocatedMemory shouldBe 0L
      comet.getAllocatedMemory shouldBe 0L
    }.get
  }

  for (batchSize <- Seq(0, 3)) {
    test(s"a failure at any buffer releases those retained before it, batch size $batchSize") {
      val schema = StructType(
        Seq(
          StructField("long", LongType),
          StructField("string", StringType),
          StructField("boolean", BooleanType),
          StructField("array", ArrayType(IntegerType))))
      val arrowSchema = Utils.toArrowSchema(schema, "UTC")
      Using.Manager { use =>
        val spark = use(new RootAllocator(Long.MaxValue))
        def input(allocator: BufferAllocator): ColumnarBatch =
          sparkBatch(schema, rows(schema, 0 until 9), allocator)
        // The sizes of the buffers in the order the reader retains them.
        val sizes = Using.resource(input(spark)) { batch =>
          sourceVectors(batch).filter(isFlat).flatMap(bufferSizes)
        }
        sizes should have size 7
        all(sizes) should be > 0L
        for (failing <- sizes.indices) {
          withClue(s"buffer $failing: ") {
            val child = spark.newChildAllocator("spark-cache", 0, Long.MaxValue)
            val batch = input(child)
            // Room for the buffers before the failing one. The copied column comes after them all.
            val target = new RootAllocator(sizes.take(failing).sum)
            var retained = 0
            try {
              val reader = new SparkColumnarArrowReader(
                target,
                arrowSchema,
                Iterator.single(batch),
                batchSize,
                onZeroCopyBatch = Some(() => retained += 1))
              try {
                intercept[OutOfMemoryException](reader.loadNextBatch())
              } finally {
                reader.close()
              }
              retained shouldBe 0
              target.getAllocatedMemory shouldBe 0L
            } finally {
              batch.close()
              child.close()
              target.close()
            }
            spark.getAllocatedMemory shouldBe 0L
          }
        }
      }.get
    }
  }

  /** The capacities of `vector`'s buffers in the order the reader retains them. */
  /** The bytes an Arrow root of `schema` holds before any row is written to it. */
  private def emptyRootBytes(schema: StructType): Long =
    Using.Manager { use =>
      val allocator = use(new RootAllocator(Long.MaxValue))
      val root = use(VectorSchemaRoot.create(Utils.toArrowSchema(schema, "UTC"), allocator))
      root.setRowCount(0)
      allocator.getAllocatedMemory
    }.get

  private def bufferSizes(vector: FieldVector): Seq[Long] = {
    val offsets = vector match {
      case _: BaseVariableWidthVector => Seq(vector.getOffsetBuffer)
      case _ => Seq.empty
    }
    (vector.getValidityBuffer +: offsets :+ vector.getDataBuffer).map(_.capacity())
  }

  test("a failure on a later slice releases the buffers of that slice and the one before") {
    val schema =
      StructType(Seq(StructField("string", StringType), StructField("long", LongType)))
    val arrowSchema = Utils.toArrowSchema(schema, "UTC")
    Using.Manager { use =>
      val spark = use(new RootAllocator(Long.MaxValue))
      def input(allocator: BufferAllocator): ColumnarBatch =
        sparkBatch(schema, rows(schema, 0 until 9), allocator)
      val (first, whole) = Using.resource(input(spark)) { batch =>
        val sizes = sourceVectors(batch).map(bufferSizes)
        (sizes.head, sizes.flatten)
      }
      all(first) should be > 0L
      // The second slice retains the first column again while the root still holds the first
      // slice, which is every buffer of the batch.
      for (failing <- first.indices) {
        withClue(s"buffer $failing of the second slice: ") {
          val child = spark.newChildAllocator("spark-cache", 0, Long.MaxValue)
          val batch = input(child)
          val target = new RootAllocator(whole.sum + first.take(failing).sum)
          var retained = 0
          try {
            val reader = new SparkColumnarArrowReader(
              target,
              arrowSchema,
              Iterator.single(batch),
              3,
              onZeroCopyBatch = Some(() => retained += 1))
            try {
              reader.loadNextBatch() shouldBe true
              reader.getVectorSchemaRoot.getRowCount shouldBe 3
              target.getAllocatedMemory shouldBe whole.sum
              intercept[OutOfMemoryException](reader.loadNextBatch())
            } finally {
              reader.close()
            }
            retained shouldBe 1
            target.getAllocatedMemory shouldBe 0L
          } finally {
            batch.close()
            child.close()
            target.close()
          }
          spark.getAllocatedMemory shouldBe 0L
        }
      }
    }.get
  }

  test("a failure copying a nested column releases the flat columns retained before it") {
    val schema = StructType(
      Seq(
        StructField("long", LongType),
        StructField("string", StringType),
        StructField("array", ArrayType(IntegerType)),
        StructField("boolean", BooleanType)))
    val arrowSchema = Utils.toArrowSchema(schema, "UTC")
    Using.Manager { use =>
      val spark = use(new RootAllocator(Long.MaxValue))
      val child = spark.newChildAllocator("spark-cache", 0, Long.MaxValue)
      val batch = sparkBatch(schema, rows(schema, 0 until 9), child)
      // Room for the two flat columns before the array, and none to copy the array into. An
      // empty vector can hold a buffer of its own, such as the first offset of a string.
      val before = sourceVectors(batch).take(2).flatMap(bufferSizes).sum
      val target = new RootAllocator(before + emptyRootBytes(schema))
      var retained = 0
      try {
        val reader = new SparkColumnarArrowReader(
          target,
          arrowSchema,
          Iterator.single(batch),
          0,
          onZeroCopyBatch = Some(() => retained += 1))
        try {
          intercept[OutOfMemoryException](reader.loadNextBatch())
          target.getAllocatedMemory shouldBe before + emptyRootBytes(StructType(schema.drop(2)))
        } finally {
          reader.close()
        }
        retained shouldBe 0
        target.getAllocatedMemory shouldBe 0L
      } finally {
        batch.close()
        child.close()
        target.close()
      }
      spark.getAllocatedMemory shouldBe 0L
    }.get
  }

  test("a column whose layout the copying path would not reproduce is not retained") {
    Using.Manager { use =>
      val allocator = use(new RootAllocator(Long.MaxValue))
      def filled[V <: FieldVector](vector: V): V = {
        use(vector)
        vector.allocateNew()
        vector.setValueCount(2)
        vector
      }
      def spark(vector: FieldVector): ColumnVector = new ArrowColumnVector(vector)
      def first(dataType: DataType): FieldVector = {
        val schema = Utils.toArrowSchema(StructType(Seq(StructField("c", dataType))), "UTC")
        filled(use(VectorSchemaRoot.create(schema, allocator)).getVector(0))
      }

      val ints = filled(new IntVector("c", allocator))
      borrowable(spark(ints), 2, first(IntegerType)) shouldBe true
      withClue("a vector shorter or longer than its batch: ") {
        borrowable(spark(ints), 1, first(IntegerType)) shouldBe false
        borrowable(spark(ints), 3, first(IntegerType)) shouldBe false
      }
      withClue("another type of the same width: ") {
        borrowable(spark(ints), 2, first(DateType)) shouldBe false
        borrowable(spark(ints), 2, first(FloatType)) shouldBe false
        borrowable(spark(first(TimestampNTZType)), 2, first(TimestampType)) shouldBe false
        borrowable(spark(first(StringType)), 2, first(BinaryType)) shouldBe false
      }
      withClue("a dictionary-encoded vector: ") {
        val encoding = new DictionaryEncoding(1L, false, null)
        val encoded = filled(
          new IntVector(
            "c",
            new FieldType(true, new ArrowType.Int(32, true), encoding),
            allocator))
        borrowable(spark(encoded), 2, first(IntegerType)) shouldBe false
      }
      withClue("large offsets: ") {
        borrowable(
          spark(filled(new LargeVarCharVector("c", allocator))),
          2,
          first(StringType)) shouldBe
          false
        borrowable(
          spark(filled(new LargeVarBinaryVector("c", allocator))),
          2,
          first(BinaryType)) shouldBe
          false
      }
      withClue("a decimal of another precision or scale: ") {
        val decimal = first(DecimalType(10, 2))
        borrowable(spark(decimal), 2, first(DecimalType(10, 2))) shouldBe true
        borrowable(spark(decimal), 2, first(DecimalType(12, 2))) shouldBe false
        borrowable(spark(decimal), 2, first(DecimalType(10, 3))) shouldBe false
      }
      withClue("a nested vector: ") {
        for (dataType <- nested.fields.map(_.dataType)) {
          borrowable(spark(first(dataType)), 2, first(dataType)) shouldBe false
        }
      }
      withClue("a vector that is not Arrow: ") {
        val onHeap = use(new OnHeapColumnVector(2, IntegerType))
        borrowable(onHeap, 2, first(IntegerType)) shouldBe false
      }
    }.get
  }
}
