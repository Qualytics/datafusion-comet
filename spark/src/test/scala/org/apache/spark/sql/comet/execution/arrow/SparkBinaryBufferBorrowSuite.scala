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

import java.io.{PrintWriter, StringWriter}
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._
import scala.util.Try

import org.scalatest.concurrent.Eventually

import org.apache.logging.log4j.core.LogEvent
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.spark.{SparkConf, SparkException, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd, SparkListenerTaskStart}
import org.apache.spark.sql.{Column, CometTestBase, DataFrame, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.comet.{CometCoalesceExec, CometFilterExec, CometHashAggregateExec, CometScanWrapper, CometSortExec, CometSparkToColumnarExec}
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.columnar.{CometInMemoryRelationHelper, InMemoryRelation}
import org.apache.spark.sql.functions.{col, concat, count, expr, length, lit, max, min, repeat, when, xxhash64}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.util.ArrowUtils

import org.apache.comet.{CometArrowAllocator, CometConf}

/**
 * Runs the retained buffers of Spark's Arrow cache through real native plans, and through tasks
 * that stop early, fail or are killed while they hold retained buffers. Every case runs on a
 * single binary column, on a wide row of flat columns, and on flat columns beside nested ones
 * that are copied, and checks that Spark's and Comet's Arrow allocators return to where they
 * started.
 */
class SparkBinaryBufferBorrowSuite extends CometTestBase with Eventually {
  import SparkBinaryBufferBorrowSuite._
  import testImplicits._

  private val sparkArrowCacheSerializer =
    "org.apache.spark.sql.execution.columnar.ArrowCachedBatchSerializer"

  // Only Spark builds with an Arrow cache format have anything to retain.
  private lazy val sparkArrowCacheAvailable =
    Try(Class.forName(sparkArrowCacheSerializer, false, getClass.getClassLoader)).isSuccess

  private val prefetchKey = "spark.sql.execution.arrow.cache.prefetch.enabled"
  private val arrowCodecKey = "spark.sql.execution.arrow.compression.codec"

  private val cacheBatchRows = 100
  private val rowsPerPartition = 1000
  private val batchesPerPartition = rowsPerPartition / cacheBatchRows
  // More kept rows than one cache batch holds, so a probing task has pulled at least two.
  private val rowsBeforeProbe = 150

  private val taskEvents = new TaskEvents

  // InMemoryRelation memoizes the serializer per JVM, see CometInMemoryRelationHelper.
  override protected def beforeAll(): Unit = {
    CometInMemoryRelationHelper.clearSerializer()
    super.beforeAll()
    spark.sparkContext.addSparkListener(taskEvents)
  }

  override protected def afterAll(): Unit = {
    try {
      spark.sparkContext.removeSparkListener(taskEvents)
      super.afterAll()
    } finally {
      CometInMemoryRelationHelper.clearSerializer()
    }
  }

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf
    if (sparkArrowCacheAvailable) {
      conf.set(StaticSQLConf.SPARK_CACHE_SERIALIZER.key, sparkArrowCacheSerializer)
    }
    // Without it a round-robin exchange is a JVM shuffle, which reads the cache as rows.
    conf.set(CometConf.COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_ENABLED.key, "true")
  }

  private def borrowTest(name: String)(body: => Unit): Unit =
    test(name) {
      assume(sparkArrowCacheAvailable, "this Spark version has no Arrow cache format")
      body
    }

  /**
   * A borrow test whose native plan emits a batch for about every cache batch that it reads,
   * rather than draining a partition into one batch before its consumer sees a row. That leaves
   * cached batches unread when the consumer stops.
   */
  private def midStreamTest(name: String)(body: => Unit): Unit =
    borrowTest(name) {
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> cacheBatchRows.toString)(body)
    }

  private def withZeroCopy[T](enabled: Boolean)(body: => T): T = {
    var result: Option[T] = None
    withSQLConf(CometConf.COMET_CACHE_BINARY_ZERO_COPY_ENABLED.key -> enabled.toString) {
      result = Some(body)
    }
    result.get
  }

  /**
   * Caches the binary column `k`, with nulls, empty values and repeated keys, followed by the
   * columns of `shape`, then runs `body`.
   */
  private def withCache(shape: Shape, partitions: Int)(body: DataFrame => Unit): Unit = {
    val id = col("id")
    val key = when(id % 11 === 0, lit(null).cast("binary"))
      .when(id % 7 === 0, lit(Array.emptyByteArray))
      .otherwise(
        concat(lit("key-"), (id % 211).cast("string"), repeat(lit("x"), (id % 13).cast("int")))
          .cast("binary"))
    withCachedColumns(key.as("k") +: shape.columns.map(expr), partitions)(body)
  }

  /**
   * Caches `columns` of `spark.range` in Spark's Arrow format under `codec`, then runs `body`.
   */
  private def withCachedColumns(columns: Seq[Column], partitions: Int, codec: String = "none")(
      body: DataFrame => Unit): Unit = {
    var cached: DataFrame = null
    try {
      // Built from Spark rows, so that the Arrow batch size alone decides how many cached batches
      // each partition holds.
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "false",
        SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> cacheBatchRows.toString,
        arrowCodecKey -> codec) {
        cached = spark
          .range(0, partitions.toLong * rowsPerPartition, 1, partitions)
          .select(columns: _*)
          .cache()
        assert(cached.count() == partitions.toLong * rowsPerPartition)
      }
      val relation = cached.queryExecution.withCachedData.collectFirst {
        case r: InMemoryRelation => r
      }
      assert(
        relation.exists(_.cacheBuilder.serializer.getClass.getName == sparkArrowCacheSerializer),
        s"expected a relation cached by $sparkArrowCacheSerializer")
      body(cached)
    } finally {
      if (cached != null) {
        cached.unpersist(blocking = true)
      }
    }
  }

  private def conversions(plan: SparkPlan): Seq[CometSparkToColumnarExec] =
    collect(plan) {
      case CometScanWrapper(_, conversion: CometSparkToColumnarExec) => conversion
      case conversion: CometSparkToColumnarExec => conversion
    }

  private def metric(plan: SparkPlan, name: String): Long = {
    val found = conversions(plan)
    assert(
      found.nonEmpty,
      s"expected the cache scan to reach native through a conversion:\n$plan")
    found.map(_.metrics(name).value).sum
  }

  private case class Outcome(rows: Seq[Seq[Any]], plan: SparkPlan) {
    def zeroCopyBatches: Long = metric(plan, "zeroCopyBatches")
    def outputBatches: Long = metric(plan, "numOutputBatches")
  }

  private def comparable(rows: Seq[Row]): Seq[Seq[Any]] =
    rows.map(_.toSeq.map {
      case bytes: Array[Byte] => bytes.toSeq
      case other => other
    })

  private def unordered(rows: Seq[Seq[Any]]): Seq[Seq[Any]] = rows.sortBy(_.toString)

  private def execute(df: DataFrame): Outcome =
    Outcome(comparable(df.collect().toSeq), df.queryExecution.executedPlan)

  /**
   * Runs `body` and requires both Arrow root allocators to return to the bytes they held before
   * it, once every task that it started has ended, with no allocator reporting a leak on close.
   */
  private def assertNoArrowLeak(body: => Unit): Unit = {
    val sparkBefore = ArrowUtils.rootAllocator.getAllocatedMemory
    val cometBefore = CometArrowAllocator.getAllocatedMemory
    val leaks = new LeakReports
    withLogAppender(leaks) {
      body
      eventually(timeout(2.minutes), interval(20.millis)) {
        spark.sparkContext.listenerBus.waitUntilEmpty()
        assert(taskEvents.running == 0, "tasks are still running")
        assert(
          ArrowUtils.rootAllocator.getAllocatedMemory == sparkBefore,
          "Spark's Arrow allocator still holds retained cache buffers")
        assert(
          CometArrowAllocator.getAllocatedMemory == cometBefore,
          "Comet's Arrow allocator still holds borrowed cache buffers")
      }
    }
    assert(
      leaks.reports.isEmpty,
      s"an Arrow allocator reported a leak:\n${leaks.reports.asScala}")
  }

  /** A value that reads every column of `df`, so that no query prunes the cached scan. */
  private def digest(df: DataFrame): Column = xxhash64(df.columns.toSeq.map(col): _*)

  private def aggregate(df: DataFrame): DataFrame =
    df.groupBy("k").agg(count(lit(1)), min(digest(df)), max(digest(df)))

  private def nativeQueries(
      shape: Shape): Seq[(String, DataFrame => DataFrame, Class[_ <: SparkPlan], Boolean)] =
    Seq(
      (
        "a native hash aggregate on the binary key",
        aggregate,
        classOf[CometHashAggregateExec],
        false),
      (
        "a native shuffle on the binary key",
        _.repartition(3, $"k"),
        classOf[CometShuffleExchangeExec],
        false),
      (
        "a native round-robin shuffle",
        _.repartition(3),
        classOf[CometShuffleExchangeExec],
        false),
      ("a native coalesce", _.coalesce(2), classOf[CometCoalesceExec], false),
      (
        "a native sort on the binary key",
        _.sort(shape.order.map(col): _*),
        classOf[CometSortExec],
        true),
      (
        "a native filter whose output returns to the JVM",
        _.filter(length($"k") > 4),
        classOf[CometFilterExec],
        false))

  /** The key and the digest of every cached row that a native filter keeps. */
  private def keysAndDigests(cached: DataFrame): DataFrame =
    cached.filter(length($"k") > 4).select($"k", digest(cached))

  /**
   * Runs the cached scan through a native filter into a row consumer that reads `rowsBeforeProbe`
   * rows and then takes `action`, and hands the driver the probe that each task reports to. The
   * returned plan is the one the RDD executes.
   */
  private def probed(
      cached: DataFrame,
      partitions: Int,
      action: Action): (Probe, RDD[(Option[Seq[Byte]], Long)], SparkPlan) = {
    val execution = keysAndDigests(cached).queryExecution
    val plan = execution.executedPlan
    val rows = execution.toRdd
    val metricName = CometSparkToColumnarExec(plan).metrics("zeroCopyBatches").name.get
    val token = UUID.randomUUID().toString
    val probe = Probes.register(token, partitions)
    (probe, consume(rows, token, metricName, rowsBeforeProbe, action), plan)
  }

  private def expectedKeys(cached: DataFrame): Seq[Seq[Any]] =
    withZeroCopy(enabled = false)(execute(keysAndDigests(cached))).rows

  private def assertEveryTaskBorrowed(probe: Probe, partitions: Int): Unit = {
    val borrowed = probe.borrowedAtProbe.asScala.toSeq
    assert(borrowed.size == partitions)
    assert(borrowed.forall(_ >= 2), s"every task should hold retained payloads: $borrowed")
    assert(
      borrowed.forall(_ < batchesPerPartition),
      s"every task should stop with cached batches unread: $borrowed")
  }

  // One column per cache, so that a retained batch can only have retained that column's type.
  for ((name, column) <- singleColumns; codec <- Seq("none", "zstd", "lz4")) {
    borrowTest(s"a cached $name column alone is retained, cache codec $codec") {
      withCachedColumns(Seq(expr(column).as("c")), partitions = 2, codec) { cached =>
        val copied = withZeroCopy(enabled = false)(execute(cached.sort("c")))
        assert(copied.zeroCopyBatches == 0)
        assert(copied.rows.exists(_.head == null) && copied.rows.exists(_.head != null))
        assertNoArrowLeak {
          val borrowed = withZeroCopy(enabled = true)(execute(cached.sort("c")))
          assert(
            collect(borrowed.plan) { case sort: CometSortExec => sort }.nonEmpty,
            s"expected a native sort:\n${borrowed.plan}")
          assert(borrowed.zeroCopyBatches >= 2 * batchesPerPartition, borrowed.plan)
          assert(borrowed.zeroCopyBatches == borrowed.outputBatches)
          assert(borrowed.rows == copied.rows)
        }
      }
    }
  }

  shapes.foreach(borrowTests)

  private def borrowTests(shape: Shape): Unit = {
    def named(name: String): String = s"$name, ${shape.name}"

    for ((name, query, operator, ordered) <- nativeQueries(shape); prefetch <- Seq(true, false)) {
      borrowTest(named(s"retained payloads feed $name, cache prefetch $prefetch")) {
        withCache(shape, partitions = 4) { cached =>
          withSQLConf(prefetchKey -> prefetch.toString) {
            val copied = withZeroCopy(enabled = false)(execute(query(cached)))
            assert(copied.zeroCopyBatches == 0)
            assert(
              collect(copied.plan) { case p if operator.isInstance(p) => p }.nonEmpty,
              s"expected ${operator.getSimpleName}:\n${copied.plan}")

            assertNoArrowLeak {
              val borrowed = withZeroCopy(enabled = true)(execute(query(cached)))
              assert(
                collect(borrowed.plan) { case p if operator.isInstance(p) => p }.nonEmpty,
                s"expected ${operator.getSimpleName}:\n${borrowed.plan}")
              assert(borrowed.zeroCopyBatches >= 4 * batchesPerPartition, borrowed.plan)
              assert(borrowed.zeroCopyBatches == borrowed.outputBatches)
              if (ordered) {
                assert(borrowed.rows == copied.rows)
              } else {
                assert(unordered(borrowed.rows) == unordered(copied.rows))
              }
            }
          }
        }
      }
    }

    borrowTest(
      named("retained payloads are sliced when Comet batches are smaller than cache batches")) {
      withCache(shape, partitions = 2) { cached =>
        withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "37") {
          val query = aggregate _
          val copied = withZeroCopy(enabled = false)(execute(query(cached)))
          assertNoArrowLeak {
            val borrowed = withZeroCopy(enabled = true)(execute(query(cached)))
            // Three slices per 100-row cache batch.
            assert(borrowed.zeroCopyBatches >= 2 * batchesPerPartition * 3)
            assert(borrowed.zeroCopyBatches == borrowed.outputBatches)
            assert(unordered(borrowed.rows) == unordered(copied.rows))
          }
        }
      }
    }

    midStreamTest(named("a limit that stops the native plan early releases retained payloads")) {
      withCache(shape, partitions = 4) { cached =>
        val all = withZeroCopy(enabled = false)(execute(cached.filter(length($"k") > 4)))
        val known = all.rows.toSet
        assertNoArrowLeak {
          withZeroCopy(enabled = true) {
            val collected = execute(cached.filter(length($"k") > 4).limit(7))
            assert(collected.rows.size == 7)
            assert(collected.rows.forall(known.contains))
            assert(collected.zeroCopyBatches > 0)
            assert(collected.zeroCopyBatches < 4 * batchesPerPartition)

            val counted = execute(cached.filter(length($"k") > 4).limit(250).groupBy().count())
            assert(counted.rows == Seq(Seq(250L)))
            assert(counted.zeroCopyBatches > 0)
            assert(counted.zeroCopyBatches < 4 * batchesPerPartition)
          }
        }
      }
    }

    midStreamTest(
      named("a consumer that abandons the native iterator releases retained payloads")) {
      withCache(shape, partitions = 4) { cached =>
        val known = expectedKeys(cached).toSet
        assertNoArrowLeak {
          withZeroCopy(enabled = true) {
            val (probe, keys, plan) = probed(cached, 4, StopEarly)
            val taken = keys.collect().toSeq
            assert(taken.size == 4 * rowsBeforeProbe)
            assert(taken.forall { case (key, digest) => known.contains(Seq(key.orNull, digest)) })
            assertEveryTaskBorrowed(probe, 4)
            assert(metric(plan, "zeroCopyBatches") < 4 * batchesPerPartition)
          }
        }
      }
    }

    for (prefetch <- Seq(true, false)) {
      midStreamTest(
        named(s"a task that fails while holding retained payloads, cache prefetch $prefetch")) {
        withCache(shape, partitions = 1) { cached =>
          withSQLConf(prefetchKey -> prefetch.toString) {
            assertNoArrowLeak {
              withZeroCopy(enabled = true) {
                val (probe, keys, _) = probed(cached, 1, Fail(partition = 0))
                val failure = intercept[SparkException](keys.collect())
                assert(
                  causeChain(failure).exists(e =>
                    String.valueOf(e.getMessage).contains(Injected)),
                  failure)
                assertEveryTaskBorrowed(probe, 1)
              }
            }
          }
        }
      }
    }

    midStreamTest(named("a failing task aborts sibling tasks that hold retained payloads")) {
      withCache(shape, partitions = 4) { cached =>
        assertNoArrowLeak {
          withZeroCopy(enabled = true) {
            val (probe, keys, _) = probed(cached, 4, Fail(partition = 0))
            val failure = intercept[SparkException](keys.collect())
            assert(
              causeChain(failure).exists(e => String.valueOf(e.getMessage).contains(Injected)),
              failure)
            assertEveryTaskBorrowed(probe, 4)
          }
        }
      }
    }

    for (interrupt <- Seq(false, true)) {
      midStreamTest(
        named(s"a cancelled job releases retained payloads, thread interrupt $interrupt")) {
        withCache(shape, partitions = 4) { cached =>
          assertNoArrowLeak {
            withZeroCopy(enabled = true) {
              val (probe, keys, _) = probed(cached, 4, AwaitKill)
              val group = s"borrow-cancel-${UUID.randomUUID()}"
              val context = spark.sparkContext
              val job = Future {
                context.setJobGroup(group, "cancelled while holding payloads", interrupt)
                try keys.collect()
                finally context.clearJobGroup()
              }
              try {
                assert(probe.reached.await(2, TimeUnit.MINUTES), "tasks never reached the probe")
                assertEveryTaskBorrowed(probe, 4)
              } finally {
                context.cancelJobGroup(group)
              }
              val failure = intercept[SparkException](Await.result(job, 2.minutes))
              assert(failure.getMessage.contains("cancelled"), failure)
            }
          }
        }
      }
    }

    borrowTest(
      named("concurrent queries over many partitions each retain and release payloads")) {
      withCache(shape, partitions = 8) { cached =>
        val queries = Seq[DataFrame => DataFrame](
          aggregate,
          _.repartition(3, $"k"),
          _.filter(length($"k") > 4),
          _.repartition(3))
        val copied = withZeroCopy(enabled = false)(queries.map(q => execute(q(cached))))
        assertNoArrowLeak {
          withZeroCopy(enabled = true) {
            // The session conf is inherited by the threads below only through the plans built here.
            val frames = queries.map(q => q(cached))
            frames.foreach(_.queryExecution.executedPlan)
            val running = frames.map(df => Future(execute(df)))
            val borrowed = running.map(Await.result(_, 5.minutes))
            borrowed.zip(copied).foreach { case (actual, expected) =>
              assert(actual.zeroCopyBatches >= 8 * batchesPerPartition, actual.plan)
              assert(actual.zeroCopyBatches == actual.outputBatches)
              assert(unordered(actual.rows) == unordered(expected.rows))
            }
          }
        }
      }
    }

    midStreamTest(
      named("unpersisting the cache under an open native iterator keeps its payloads valid")) {
      withCache(shape, partitions = 2) { cached =>
        val expected = expectedKeys(cached)
        assertNoArrowLeak {
          withZeroCopy(enabled = true) {
            val (probe, keys, _) = probed(cached, 2, AwaitRelease)
            val job = Future(keys.collect().toSeq)
            try {
              assert(probe.reached.await(2, TimeUnit.MINUTES), "tasks never reached the probe")
              assertEveryTaskBorrowed(probe, 2)
              // A blocking unpersist would wait for the read locks that the paused tasks hold.
              cached.unpersist(blocking = false)
            } finally {
              probe.release.countDown()
            }
            val actual = Await.result(job, 2.minutes).map { case (key, digest) =>
              Seq[Any](key.orNull, digest)
            }
            assert(unordered(actual) == unordered(expected))
          }
        }
      }
    }
  }
}

object SparkBinaryBufferBorrowSuite {

  /**
   * The columns cached after the binary key, as SQL over `id`, and the columns that give the
   * cached rows a total order.
   */
  case class Shape(name: String, columns: Seq[String], order: Seq[String])

  private val flatColumns = Seq(
    "id",
    "if(id % 5 = 0, null, id % 3 = 0) as flag",
    "cast(if(id % 6 = 1, null, id % 100 - 50) as tinyint) as tiny",
    "cast(id % 30000 as smallint) as small",
    "cast(if(id % 4 = 2, null, id * 31 - 1000) as int) as num",
    "cast(id / 7 as float) as f",
    "if(id % 9 = 3, null, id / 3) as d",
    "cast(id - 500 as decimal(12, 2)) as dec",
    "cast(if(id % 8 = 4, null, id * 1000003) as decimal(38, 10)) as wide_dec",
    "date_add(date'2020-01-01', cast(id % 1000 as int)) as day",
    "if(id % 10 = 5, null, timestamp_micros(1600000000000000 + id * 1000001)) as ts",
    "cast(timestamp_micros(id * 86400000123) as timestamp_ntz) as ntz",
    "if(id % 12 = 6, null, repeat(concat('s', id % 17), cast(id % 4 as int))) as s",
    "cast(null as string) as nothing")

  /** Each retained type as a column with nulls, as SQL over `id`. */
  val singleColumns: Seq[(String, String)] = Seq(
    "boolean" -> "if(id % 5 = 0, null, id % 3 = 0)",
    "byte" -> "cast(if(id % 6 = 1, null, id % 100 - 50) as tinyint)",
    "short" -> "cast(if(id % 6 = 2, null, id % 30000 - 9000) as smallint)",
    "int" -> "cast(if(id % 4 = 2, null, id * 31 - 1000) as int)",
    "long" -> "if(id % 4 = 3, null, id * 10000000019 - 7)",
    "float" -> "cast(if(id % 9 = 2, null, id / 7) as float)",
    "double" -> "if(id % 9 = 3, null, id / 3)",
    "decimal(12, 2)" -> "cast(if(id % 8 = 3, null, id - 500.25) as decimal(12, 2))",
    "decimal(38, 10)" -> "cast(if(id % 8 = 4, null, id * 1000003) as decimal(38, 10))",
    "date" -> "if(id % 7 = 2, null, date_add(date'2020-01-01', cast(id % 1000 - 500 as int)))",
    "timestamp" ->
      "if(id % 10 = 5, null, timestamp_micros(1600000000000000 + id * 1000001))",
    "timestamp_ntz" ->
      "cast(if(id % 10 = 6, null, timestamp_micros(id * 86400000123)) as timestamp_ntz)",
    "string" -> "if(id % 12 = 6, null, repeat(concat('s', id % 17), cast(id % 4 as int)))",
    "binary" ->
      "cast(if(id % 11 = 0, null, repeat(concat('b', id % 19), cast(id % 3 as int))) as binary)")

  private val nestedColumns = Seq(
    "if(id % 9 = 0, null, array(cast(id as int), null, cast(id % 3 as int))) as arr",
    "if(id % 7 = 3, null, named_struct('a', id, 'b', concat('b', id % 5))) as st")

  val shapes: Seq[Shape] = Seq(
    Shape("one binary column", Seq.empty, Seq("k")),
    Shape("flat columns", flatColumns, Seq("k", "id")),
    Shape(
      "flat and nested columns",
      flatColumns.take(5) ++ nestedColumns ++ flatColumns.takeRight(2),
      Seq("k", "id")))

  val Injected = "injected consumer failure"

  sealed trait Action extends Serializable

  /** End the partition after the probe, leaving the native iterator unfinished. */
  case object StopEarly extends Action

  /**
   * Throw from `partition` once every task holds retained payloads. The other tasks wait to be
   * killed.
   */
  case class Fail(partition: Int) extends Action

  /** Wait at the probe until the task is killed. */
  case object AwaitKill extends Action

  /** Wait at the probe until the driver releases it, then read the rest of the partition. */
  case object AwaitRelease extends Action

  final class Probe(tasks: Int) {
    val reached = new CountDownLatch(tasks)
    val release = new CountDownLatch(1)
    val borrowedAtProbe = new ConcurrentLinkedQueue[Long]()
  }

  /** Tasks run in the driver JVM in local mode, so they find their probe by token. */
  object Probes {
    private val probes = new ConcurrentHashMap[String, Probe]()

    def register(token: String, tasks: Int): Probe = {
      val probe = new Probe(tasks)
      probes.put(token, probe)
      probe
    }

    def apply(token: String): Probe = probes.get(token)
  }

  /**
   * The value of the task's own copy of the conversion metric. A failed or killed task does not
   * report SQL metrics to the driver, so this is the only place they can be read.
   */
  private def borrowedBatches(metricName: String): Long =
    TaskContext
      .get()
      .taskMetrics()
      .accumulators()
      .filter(_.name.contains(metricName))
      .map(_.value)
      .collect { case count: Long => count }
      .sum

  private def awaitKill(): Nothing = {
    val context = TaskContext.get()
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2)
    while (!context.isInterrupted()) {
      if (System.nanoTime() > deadline) {
        throw new IllegalStateException("the task was never killed")
      }
      Thread.sleep(5)
    }
    context.killTaskIfInterrupted()
    throw new IllegalStateException("unreachable")
  }

  def consume(
      rows: RDD[InternalRow],
      token: String,
      metricName: String,
      rowsBeforeProbe: Int,
      action: Action): RDD[(Option[Seq[Byte]], Long)] =
    rows.mapPartitionsWithIndex { (partition, iterator) =>
      def key(row: InternalRow): (Option[Seq[Byte]], Long) =
        (if (row.isNullAt(0)) None else Some(row.getBinary(0).toSeq), row.getLong(1))

      val probe = Probes(token)
      val head = ArrayBuffer.empty[(Option[Seq[Byte]], Long)]
      while (head.size < rowsBeforeProbe && iterator.hasNext) {
        head += key(iterator.next())
      }
      probe.borrowedAtProbe.add(borrowedBatches(metricName))
      probe.reached.countDown()
      action match {
        case StopEarly => head.iterator
        case Fail(failing) if failing == partition =>
          if (!probe.reached.await(2, TimeUnit.MINUTES)) {
            throw new IllegalStateException("sibling tasks never reached the probe")
          }
          throw new IllegalStateException(Injected)
        case Fail(_) | AwaitKill => awaitKill()
        case AwaitRelease =>
          if (!probe.release.await(2, TimeUnit.MINUTES)) {
            throw new IllegalStateException("the driver never released the probe")
          }
          head.iterator ++ iterator.map(key)
      }
    }

  final class TaskEvents extends SparkListener {
    private val active = new AtomicInteger()

    def running: Int = active.get()

    override def onTaskStart(taskStart: SparkListenerTaskStart): Unit = active.incrementAndGet()

    override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = active.decrementAndGet()
  }

  /** Keeps what Arrow logs or throws when an allocator closes with outstanding buffers. */
  final class LeakReports
      extends AbstractAppender("arrow-leak-reports", null, null, true, Property.EMPTY_ARRAY) {
    val reports = new ConcurrentLinkedQueue[String]()

    override def append(event: LogEvent): Unit = {
      val text = new StringWriter()
      text.write(String.valueOf(event.getMessage.getFormattedMessage))
      Option(event.getThrown).foreach { thrown =>
        text.write("\n")
        thrown.printStackTrace(new PrintWriter(text, true))
      }
      val report = text.toString
      if (report.contains("Memory was leaked") || report.contains("closed with outstanding")) {
        reports.add(report)
      }
    }
  }
}
