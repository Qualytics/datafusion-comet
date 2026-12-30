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
import java.security.PrivilegedAction

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.{Partition, SparkConf, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{CometTestBase, DataFrame}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.comet.CometNativeScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.{col, sum}

import org.apache.comet.CometConf.COMET_JVM_SCHEMES_KEY
import org.apache.comet.hadoop.fs.{FakeAbfsFileSystem, ReadTrackingFileSystem}
import org.apache.comet.hadoop.fs.ReadTrackingFileSystem.{PREFIX, SCHEME, TOKEN}

/** Native Parquet scans whose bytes come through Hadoop's FileSystem (`fs.comet.jvm.schemes`). */
class ParquetReadThroughJvmSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set(s"spark.hadoop.fs.$SCHEME.impl", classOf[ReadTrackingFileSystem].getName)
      .set(s"spark.hadoop.fs.$SCHEME.impl.disable.cache", "true")
      .set("spark.hadoop.fs.abfss.impl", classOf[FakeAbfsFileSystem].getName)
      .set("spark.hadoop.fs.abfss.impl.disable.cache", "true")

  private def nativeScans(df: DataFrame): Seq[CometNativeScanExec] =
    collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec => scan }

  private def readsThroughJvm(df: DataFrame): Boolean =
    nativeScans(df).nonEmpty && nativeScans(df).forall(_.rangeReaderConf.isDefined)

  private def opens: Seq[Array[String]] =
    ReadTrackingFileSystem.opens.asScala.toSeq.map(_.split('|'))

  private def withTable(rows: Long, start: Long = 0)(body: String => Unit): Unit =
    withTempPath { dir =>
      spark.range(start, start + rows).repartition(4).write.parquet(dir.getPath)
      body(dir.getPath)
    }

  test("the rows of a native local read") {
    withTempPath { parent =>
      val dir = new File(parent, "a table").getPath
      withSQLConf("parquet.block.size" -> "16384") {
        spark
          .range(0, 20000)
          .selectExpr(
            "id",
            "cast(id % 7 as int) as part",
            "concat('value-', cast(id as string)) as text",
            "case when id % 11 = 0 then null else id * 2 end as maybe")
          .repartition(3)
          .write
          .partitionBy("part")
          .parquet(dir)
      }
      val df = spark.read.option(COMET_JVM_SCHEMES_KEY, "file").parquet(dir).where("id % 3 = 0")
      checkSparkAnswer(df)
      assert(readsThroughJvm(df))
      assert(!readsThroughJvm(spark.read.parquet(dir)))
    }
  }

  test("a fused plan closes every stream when its tasks end") {
    withTable(1000) { dir =>
      withSQLConf(COMET_JVM_SCHEMES_KEY -> SCHEME) {
        ReadTrackingFileSystem.opens.clear()
        ReadTrackingFileSystem.openStreams.set(0)
        val df = spark.read.parquet(PREFIX + dir).agg(sum(col("id")))
        assert(df.first().getLong(0) == 499500L)
        assert(readsThroughJvm(df) && opens.nonEmpty)
        assert(ReadTrackingFileSystem.openStreams.get() == 0)
      }
    }
  }

  test("a scan reads as it was planned, whatever the session says later") {
    withTable(500) { dir =>
      val df = spark.read.parquet(PREFIX + dir)
      withSQLConf(COMET_JVM_SCHEMES_KEY -> SCHEME) {
        assert(nativeScans(df).size == 1)
      }
      assert(df.collect().map(_.getLong(0)).sum == 124750L)
    }
  }

  test("a missing file is reported as Spark reports it") {
    withTable(100) { dir =>
      withSQLConf(COMET_JVM_SCHEMES_KEY -> SCHEME) {
        val df = spark.read.parquet(PREFIX + dir)
        assert(readsThroughJvm(df))
        new File(dir).listFiles().foreach(_.delete())
        val causes = Iterator.iterate[Throwable](intercept[Throwable](df.collect()))(_.getCause)
        assert(
          causes
            .takeWhile(_ != null)
            .exists(e =>
              String
                .valueOf(e.getMessage)
                .contains("It is possible the underlying files have been updated")))
      }
    }
  }

  test("Spark reads an unlisted scheme, and two authorities") {
    withTable(10) { dir =>
      val unlisted = spark.read.parquet(PREFIX + dir)
      checkSparkAnswer(unlisted)
      assert(nativeScans(unlisted).isEmpty)
      withSQLConf(COMET_JVM_SCHEMES_KEY -> s"$SCHEME,abfss") {
        val two = spark.read.parquet(s"abfss://a@x.net$dir", s"abfss://b@x.net$dir")
        checkSparkAnswer(two)
        assert(nativeScans(two).isEmpty)
      }
    }
  }

  test("an ABFS account that no native client can authenticate") {
    withTable(100) { dir =>
      withSQLConf(
        "fs.azure.account.auth.type.accta.dfs.core.windows.net" -> "Custom",
        COMET_JVM_SCHEMES_KEY -> "abfs,abfss") {
        val df = spark.read.parquet(s"abfss://data@accta.dfs.core.windows.net$dir")
        checkSparkAnswer(df)
        assert(readsThroughJvm(df))
        // Nothing about the store travels to native.
        assert(
          nativeScans(df).head.nativeOp.getNativeScan.getCommon.getObjectStoreOptionsMap.isEmpty)
      }
    }
  }

  // Scans of one scheme and authority, each with its own token, run at the same time.
  private def checkIsolation(userOf: String => UserGroupInformation): Unit =
    withTable(5000) { alice =>
      withTable(5000, start = 1000000) { bob =>
        withSQLConf(COMET_JVM_SCHEMES_KEY -> SCHEME) {
          val dirs = Map("alice" -> alice, "bob" -> bob)
          val scans = dirs.map { case (name, dir) =>
            val df = spark.read.option(TOKEN, s"$name-token").parquet(PREFIX + dir)
            assert(readsThroughJvm(df))
            name -> new SumAs(df.queryExecution.toRdd, userOf(name))
          }
          ReadTrackingFileSystem.opens.clear()
          val runs = Seq.fill(4)(dirs.keys).flatten.map(n => Future(n -> scans(n).collect().sum))
          Await.result(Future.sequence(runs), 3.minutes).foreach { case (name, total) =>
            val start = if (name == "alice") 0L else 1000000L
            assert(total == (start until start + 5000).sum)
          }
          dirs.foreach { case (name, dir) =>
            val seen = opens.collect {
              case Array(path, user, token) if path.startsWith(dir) =>
                (user, token)
            }
            assert(seen.toSet == Set((userOf(name).getShortUserName, s"$name-token")))
          }
        }
      }
    }

  test("concurrent scans of one authority as two users") {
    val users = Seq("alice", "bob").map(n => n -> UserGroupInformation.createRemoteUser(n)).toMap
    checkIsolation(users)
  }

  test("concurrent scans of one authority as one user with two credentials") {
    val shared = UserGroupInformation.createRemoteUser("shared")
    checkIsolation(_ => shared)
  }
}

/** Sums `parent`'s first column, running each task as `user`. */
private class SumAs(parent: RDD[InternalRow], @transient ugi: UserGroupInformation)
    extends RDD[Long](parent) {
  private val user = ugi.getShortUserName

  override protected def getPartitions: Array[Partition] = parent.partitions

  override def compute(split: Partition, context: TaskContext): Iterator[Long] =
    SumAs
      .login(user)
      .doAs(new PrivilegedAction[Iterator[Long]] {
        override def run(): Iterator[Long] =
          Iterator(parent.iterator(split, context).map(_.getLong(0)).sum)
      })
}

private object SumAs {
  private val logins =
    new java.util.concurrent.ConcurrentHashMap[String, UserGroupInformation]()

  def login(user: String): UserGroupInformation =
    logins.computeIfAbsent(user, name => UserGroupInformation.createRemoteUser(name))
}
