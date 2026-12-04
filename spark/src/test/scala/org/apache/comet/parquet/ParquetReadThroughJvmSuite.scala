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

package org.apache.comet.parquet

import java.io.File
import java.nio.file.{Files, Paths}
import java.security.PrivilegedAction

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import org.apache.commons.io.FileUtils
import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.{Partition, SparkConf, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{CometTestBase, DataFrame}
import org.apache.spark.sql.comet.CometNativeScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.{col, sum}

import org.apache.comet.CometConf
import org.apache.comet.hadoop.fs.{FakeAbfsFileSystem, ReadTrackingFileSystem}
import org.apache.comet.objectstore.JvmRangeReader

/**
 * End-to-end coverage of native Parquet scans whose bytes are fetched through Hadoop's FileSystem
 * API (`fs.comet.jvm.schemes`) and decoded natively.
 */
class ParquetReadThroughJvmSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  private var rootDir: File = _

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set(
        s"spark.hadoop.fs.${ReadTrackingFileSystem.SCHEME}.impl",
        classOf[ReadTrackingFileSystem].getName)
      .set("spark.hadoop.fs.abfss.impl", classOf[FakeAbfsFileSystem].getName)
      .set("spark.hadoop.fs.abfss.impl.disable.cache", "true")

  override def beforeAll(): Unit = {
    // java.io.tmpdir is under target/, which a fresh checkout may not have yet.
    val tmp = Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
    rootDir = Files.createTempDirectory(tmp, "comet-jvm-read").toFile
    super.beforeAll()
  }

  protected override def afterAll(): Unit = {
    if (rootDir != null) FileUtils.deleteDirectory(rootDir)
    super.afterAll()
  }

  private def localDir(name: String): String = new File(rootDir, name).getAbsolutePath

  private def nativeScans(df: DataFrame): Seq[CometNativeScanExec] =
    collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec => scan }

  /** What the JVM range readers of this JVM served while `body` ran: (calls, bytes, files). */
  private def servedByJvm(body: => Unit): (Long, Long, Long) = {
    val before = (
      JvmRangeReader.totalReadCalls(),
      JvmRangeReader.totalBytesRead(),
      JvmRangeReader.totalFilesOpened())
    body
    (
      JvmRangeReader.totalReadCalls() - before._1,
      JvmRangeReader.totalBytesRead() - before._2,
      JvmRangeReader.totalFilesOpened() - before._3)
  }

  test("a file:// table read through the JVM returns the rows of the native local read") {
    // A directory with a space, a partition column and several files of several row groups.
    val dir = localDir("local table")
    withSQLConf("parquet.block.size" -> "16384") {
      spark
        .range(0, 20000)
        .selectExpr(
          "id",
          "cast(id % 7 as int) as part",
          "concat('value-', cast(id as string)) as text",
          "cast(id as double) / 3 as ratio",
          "case when id % 11 = 0 then null else id * 2 end as maybe")
        .repartition(3)
        .write
        .partitionBy("part")
        .parquet(dir)
    }
    val dataBytes = FileUtils
      .listFiles(new File(dir), Array("parquet"), true)
      .asScala
      .map(_.length())
      .sum

    def query(df: DataFrame): DataFrame =
      df.where(col("id") % 3 === 0).select("id", "text", "ratio", "maybe", "part")

    val native = query(spark.read.parquet(dir))
    val throughJvm =
      query(spark.read.option(CometConf.COMET_JVM_SCHEMES_KEY, "file").parquet(dir))

    var nativeRows: Seq[org.apache.spark.sql.Row] = Nil
    val servedForNative = servedByJvm { nativeRows = native.collect().toSeq }
    assert(nativeScans(native).size == 1)
    assert(servedForNative == ((0L, 0L, 0L)), "the native local read must not use the JVM")

    var jvmRows: Seq[org.apache.spark.sql.Row] = Nil
    val (calls, bytes, files) = servedByJvm { jvmRows = throughJvm.collect().toSeq }
    assert(nativeScans(throughJvm).size == 1, "the scan must stay native")
    assert(nativeScans(throughJvm).head.rangeReaderConf.isDefined)
    assert(nativeScans(native).head.rangeReaderConf.isEmpty)
    assert(calls > 0 && files > 0, "the JVM range reader must have served the read")
    // Every byte the scan decoded came through the reader: at least each file's footer and the
    // projected columns, and no more than the files hold in total.
    assert(bytes > 0 && bytes <= dataBytes * 2, s"read $bytes bytes of $dataBytes")

    assert(jvmRows.size == nativeRows.size && jvmRows.nonEmpty)
    checkAnswer(throughJvm, nativeRows)
    // And both agree with Spark's own reader.
    checkSparkAnswer(throughJvm)
  }

  test("a scheme no native store knows is read through the JVM in a fused plan") {
    val dir = localDir("tracking-agg")
    spark.range(0, 1000).toDF("id").repartition(2).write.parquet(dir)
    withSQLConf(CometConf.COMET_JVM_SCHEMES_KEY -> ReadTrackingFileSystem.SCHEME) {
      ReadTrackingFileSystem.reset()
      val df = spark.read
        .parquet(ReadTrackingFileSystem.PREFIX + dir)
        .agg(sum(col("id")))
      val (calls, _, _) = servedByJvm { assert(df.first().getLong(0) == 499500L) }
      assert(nativeScans(df).size == 1)
      assert(calls > 0)
      assert(ReadTrackingFileSystem.reads.asScala.nonEmpty)
      assert(ReadTrackingFileSystem.openStreams.get() == 0, "every stream is closed at task end")
    }
  }

  test("a file is opened with the length the scan has, without a status request") {
    val dir = localDir("no-status")
    spark.range(0, 1000).toDF("id").repartition(3).write.parquet(dir)
    withSQLConf(CometConf.COMET_JVM_SCHEMES_KEY -> ReadTrackingFileSystem.SCHEME) {
      val df = spark.read.parquet(ReadTrackingFileSystem.PREFIX + dir)
      assert(nativeScans(df).size == 1)
      val statusCalls = JvmRangeReader.totalStatusCalls()
      val (calls, _, files) = servedByJvm { assert(df.collect().length == 1000) }
      assert(calls > 0 && files >= 3)
      assert(JvmRangeReader.totalStatusCalls() == statusCalls)
    }
  }

  test("a task keeps a bounded number of files open") {
    val dir = localDir("many-files")
    spark.range(0, 2400).toDF("id").repartition(12).write.parquet(dir)
    withSQLConf(
      CometConf.COMET_JVM_SCHEMES_KEY -> ReadTrackingFileSystem.SCHEME,
      JvmRangeReader.MAX_OPEN_FILES_KEY -> "3",
      // Pack the files into one task.
      "spark.sql.files.openCostInBytes" -> "0",
      "spark.sql.files.minPartitionNum" -> "1") {
      val df = spark.read.parquet(ReadTrackingFileSystem.PREFIX + dir)
      val scan = nativeScans(df).head
      // The files are small enough to be packed into fewer tasks than there are files.
      val mostFilesInATask = scan.perPartitionFilePaths.map(_.size).max
      assert(scan.perPartitionFilePaths.length == 1 && mostFilesInATask == 12)
      ReadTrackingFileSystem.reset()
      checkSparkAnswer(df)
      assert(ReadTrackingFileSystem.opens.size() >= 12)
      // The one task of the native run holds at most 3 streams, and Spark's own run, which
      // checkSparkAnswer makes first, holds one at a time.
      val mostOpen = ReadTrackingFileSystem.maxOpenStreams.get()
      assert(mostOpen > 0 && mostOpen <= 3, s"$mostOpen streams were open at once")
      assert(ReadTrackingFileSystem.openStreams.get() == 0)
    }
  }

  test("a scan reads through the JVM as it was planned, whatever the session says later") {
    val dir = localDir("planned")
    spark.range(0, 500).toDF("id").write.parquet(dir)
    val df = withSQLConf(CometConf.COMET_JVM_SCHEMES_KEY -> ReadTrackingFileSystem.SCHEME) {
      val planned = spark.read.parquet(ReadTrackingFileSystem.PREFIX + dir)
      assert(nativeScans(planned).size == 1)
      planned
    }
    // The list is unset again. The plan still routes the files through the JVM, so each task
    // must still get a reader.
    assert(spark.conf.getOption(CometConf.COMET_JVM_SCHEMES_KEY).isEmpty)
    val (calls, _, _) = servedByJvm { assert(df.collect().map(_.getLong(0)).sum == 124750L) }
    assert(calls > 0)
  }

  test("a file deleted after planning is reported as Spark reports a missing file") {
    val dir = localDir("deleted")
    spark.range(0, 100).toDF("id").repartition(1).write.parquet(dir)
    withSQLConf(CometConf.COMET_JVM_SCHEMES_KEY -> ReadTrackingFileSystem.SCHEME) {
      val df = spark.read.parquet(ReadTrackingFileSystem.PREFIX + dir)
      assert(nativeScans(df).size == 1)
      FileUtils.listFiles(new File(dir), Array("parquet"), true).asScala.foreach { file =>
        assert(file.delete())
      }
      var error: Throwable = intercept[Throwable](df.collect())
      val messages = scala.collection.mutable.ArrayBuffer[String]()
      while (error != null) {
        messages += s"${error.getClass.getName}: ${error.getMessage}"
        error = error.getCause
      }
      assert(
        messages.exists(_.contains("It is possible the underlying files have been updated")),
        messages.mkString("\n  "))
    }
  }

  test("without the scheme list, a scheme no native store knows falls back to Spark") {
    val dir = localDir("tracking-fallback")
    spark.range(0, 10).toDF("id").write.parquet(dir)
    val df = spark.read.parquet(ReadTrackingFileSystem.PREFIX + dir)
    val (calls, _, _) = servedByJvm { checkSparkAnswer(df) }
    assert(nativeScans(df).isEmpty)
    assert(calls == 0)
  }

  test("an ABFS account with a Custom auth type is read through the JVM") {
    // The native Azure store cannot use a Custom token provider, so without the list this scan
    // falls back (see AbfsScanFallbackSuite). Listed, the scan is admitted before that check and
    // Hadoop's FileSystem authenticates.
    val dir = localDir("abfs-custom")
    spark.range(0, 100).toDF("id").write.parquet(dir)
    withSQLConf(
      "fs.azure.account.auth.type.accta.dfs.core.windows.net" -> "Custom",
      CometConf.COMET_JVM_SCHEMES_KEY -> "abfs,abfss") {
      val df = spark.read.parquet(s"abfss://data@accta.dfs.core.windows.net$dir")
      var rows: Seq[org.apache.spark.sql.Row] = Nil
      val (calls, _, _) = servedByJvm { rows = df.collect().toSeq }
      assert(nativeScans(df).size == 1)
      assert(calls > 0)
      assert(rows.map(_.getLong(0)).sorted == (0L until 100L))
      // No storage option or credential travels to native for a scheme read through the JVM.
      val options =
        nativeScans(df).head.nativeOp.getNativeScan.getCommon.getObjectStoreOptionsMap.asScala
      assert(options.keySet == Set(CometConf.COMET_JVM_SCHEMES_KEY), options.keySet)
    }
  }

  test(
    "concurrent reads of one authority keep their identities, and a read after another closed") {
    val users = Seq("alice", "bob")
    val dirs = users.map(user => user -> localDir(s"owned-by-$user")).toMap
    dirs.foreach { case (user, dir) =>
      val base = if (user == "alice") 0L else 1000000L
      spark.range(base, base + 5000).toDF("id").repartition(4).write.parquet(dir)
    }
    withSQLConf(CometConf.COMET_JVM_SCHEMES_KEY -> ReadTrackingFileSystem.SCHEME) {
      // One scan per user, of the same scheme and authority. The scan is executed on its own so
      // that the test can choose the user each task runs as.
      val scans = dirs.map { case (user, dir) =>
        val df = spark.read.parquet(ReadTrackingFileSystem.PREFIX + dir)
        val scan = nativeScans(df).head
        assert(scan.rangeReaderConf.isDefined)
        user -> scan
      }
      def sumAs(user: String): Long =
        new RunAsRDD(scans(user).executeColumnar(), user)
          .mapPartitions { batches =>
            Iterator(batches.map { batch =>
              val ids = batch.column(0)
              (0 until batch.numRows()).map(ids.getLong(_)).sum
            }.sum)
          }
          .collect()
          .sum
      val expected = Map("alice" -> (0L until 5000L).sum, "bob" -> (1000000L until 1005000L).sum)

      // Planning and schema inference above opened files as the test's own user.
      ReadTrackingFileSystem.reset()

      // Both users read the same authority at once, several times over.
      val concurrent = (1 to 4).flatMap(_ => users).map(user => Future(user -> sumAs(user)))
      Await.result(Future.sequence(concurrent), 5.minutes).foreach { case (user, total) =>
        assert(total == expected(user), s"wrong rows for $user")
      }
      // Every reader of the runs above is closed now. A later attempt of either scan gets a
      // reader and a store of its own, not one that an earlier attempt left registered.
      assert(ReadTrackingFileSystem.openStreams.get() == 0)
      users.foreach(user => assert(sumAs(user) == expected(user)))
      assert(ReadTrackingFileSystem.openStreams.get() == 0)

      // Native threads carry no user of their own: each file was opened and read as the user of
      // the task that scanned it, and never as the other one or as the process user.
      val accesses =
        ReadTrackingFileSystem.opens.asScala.toSeq ++ ReadTrackingFileSystem.reads.asScala
      assert(accesses.nonEmpty)
      dirs.foreach { case (user, dir) =>
        val usersOfDir = accesses.filter(_.path.startsWith(dir)).map(_.user).toSet
        assert(usersOfDir == Set(user), s"files of $user were accessed by $usersOfDir")
      }
    }
  }
}

/**
 * Computes each partition of `parent` as `user`, as an executor runs a task as the application's
 * user. Only the computation is wrapped: the rows are consumed, and native code reads the files,
 * outside of it.
 */
private class RunAsRDD[T: ClassTag](parent: RDD[T], user: String) extends RDD[T](parent) {
  override protected def getPartitions: Array[Partition] = parent.partitions

  override def compute(split: Partition, context: TaskContext): Iterator[T] =
    UserGroupInformation
      .createRemoteUser(user)
      .doAs(new PrivilegedAction[Iterator[T]] {
        override def run(): Iterator[T] = parent.iterator(split, context)
      })
}
