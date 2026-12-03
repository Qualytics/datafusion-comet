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

import scala.collection.mutable.ArrayBuffer
import scala.util.Using

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import org.apache.arrow.c.{ArrowArray, ArrowSchema, Data}
import org.apache.arrow.memory.{OutOfMemoryException, RootAllocator}
import org.apache.arrow.vector.{VarBinaryVector, VectorSchemaRoot}
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.types.{BinaryType, StructField, StructType}
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}

class SparkBinaryBufferBridgeSuite extends AnyFunSuite with Matchers {
  for (batchSize <- Seq(2, 4)) {
    test(
      s"retains binary payload addresses through C Data and source close, batch size $batchSize") {
      Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
      Using.Manager { use =>
        val spark = use(new RootAllocator(Long.MaxValue))
        val comet = use(new RootAllocator(Long.MaxValue))
        val consumer = use(new RootAllocator(Long.MaxValue))
        val child = spark.newChildAllocator("spark-cache", 0, Long.MaxValue)
        val key = new VarBinaryVector("k", child)
        val expected =
          Seq(Some(Array[Byte](-1)), None, Some(Array.emptyByteArray), Some(Array[Byte](-2)))
        expected.zipWithIndex.foreach {
          case (Some(bytes), i) => key.setSafe(i, bytes)
          case (None, i) => key.setNull(i)
        }
        key.setValueCount(expected.size)
        val address = key.getDataBufferAddress
        val input =
          new ColumnarBatch(Array[ColumnVector](new ArrowColumnVector(key)), expected.size)
        val schema = Utils.toArrowSchema(StructType(Seq(StructField("k", BinaryType))), "UTC")
        var borrowed = 0
        val exported = ArrayBuffer.empty[VarBinaryVector]
        try {
          Using.resource(
            new SparkColumnarArrowReader(
              comet,
              schema,
              Iterator.single(input),
              batchSize,
              onZeroCopyBatch = Some(() => borrowed += 1))) { reader =>
            var index = 0
            while (reader.loadNextBatch()) {
              val out = reader.getVectorSchemaRoot.getVector(0).asInstanceOf[VarBinaryVector]
              val expectedAddress = address + key.getStartOffset(index)
              out.getDataBufferAddress shouldBe expectedAddress
              Using.Manager { ffi =>
                val array = ffi(ArrowArray.allocateNew(comet))
                val ffiSchema = ffi(ArrowSchema.allocateNew(comet))
                Data.exportVector(comet, out, null, array, ffiSchema)
                val imported =
                  Data
                    .importVector(consumer, array, ffiSchema, null)
                    .asInstanceOf[VarBinaryVector]
                exported += imported
                imported.getDataBufferAddress shouldBe expectedAddress
              }.get
              index += out.getValueCount
            }
          }
          borrowed shouldBe (expected.size / batchSize)
          input.close()
          child.close()
          val actual = exported.flatMap { vector =>
            (0 until vector.getValueCount).map(i => Option(vector.get(i)).map(_.toSeq))
          }
          actual.toSeq shouldBe expected.map(_.map(_.toSeq))
        } finally {
          exported.foreach(_.close())
          // Vector and allocator closes are idempotent after the explicit source close above.
          input.close()
          child.close()
        }
        spark.getAllocatedMemory shouldBe 0L
        comet.getAllocatedMemory shouldBe 0L
        consumer.getAllocatedMemory shouldBe 0L
      }.get
    }
  }

  test("foreign allocation failure releases acquired Spark references") {
    Using.Manager { use =>
      val spark = use(new RootAllocator(Long.MaxValue))
      val child = spark.newChildAllocator("spark-cache", 0, Long.MaxValue)
      val key = new VarBinaryVector("k", child)
      key.setSafe(0, Array[Byte](-1))
      key.setValueCount(1)
      val input = new ColumnarBatch(Array[ColumnVector](new ArrowColumnVector(key)), 1)
      try {
        val limit = key.getValidityBuffer.capacity() + key.getOffsetBuffer.capacity()
        val target = use(new RootAllocator(limit))
        val schema = Utils.toArrowSchema(StructType(Seq(StructField("k", BinaryType))), "UTC")
        val root = use(VectorSchemaRoot.create(schema, target))
        intercept[OutOfMemoryException] {
          SparkBinaryBufferBridge.load(input, 0, 1, root)
        }
        target.getAllocatedMemory shouldBe 0L
      } finally {
        input.close()
        child.close()
      }
      spark.getAllocatedMemory shouldBe 0L
    }.get
  }
}
