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

import org.apache.spark.sql.{CometTestBase, DataFrame}
import org.apache.spark.sql.comet.CometNativeScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.col

import org.apache.comet.{CometConf, WithHdfsCluster}
import org.apache.comet.objectstore.JvmRangeReader

/**
 * End-to-end coverage of a native Parquet scan of `hdfs://` whose bytes are fetched by the JVM
 * HDFS client (`fs.comet.jvm.schemes=hdfs`), against an in-process `MiniDFSCluster`.
 *
 * Unlike `ParquetReadFromFakeHadoopFsSuite`, nothing here loads libhdfs: a scheme listed for the
 * JVM is decided before the libhdfs list is consulted.
 *
 * The tests are cancelled when the cluster cannot start, which depends on the
 * `hadoop-client-minicluster` the build pins matching the Hadoop client that Spark supplies (see
 * `hadoop.version` in the root `pom.xml`). On the Spark 4.3 profile the cluster starts with
 * `-Dhadoop.version=3.5.0` and `junit-jupiter-api` on the test class path, which Hadoop 3.5.0's
 * test utilities need.
 */
class ParquetReadThroughJvmHdfsSuite
    extends CometTestBase
    with AdaptiveSparkPlanHelper
    with WithHdfsCluster {

  private var clusterFailure: Option[Throwable] = None

  override def beforeAll(): Unit = {
    super.beforeAll()
    try startHdfsCluster()
    catch {
      case e: Throwable => clusterFailure = Some(e)
    }
  }

  protected override def afterAll(): Unit = {
    try stopHdfsCluster()
    finally super.afterAll()
  }

  private def nativeScans(df: DataFrame): Seq[CometNativeScanExec] =
    collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec => scan }

  test("an hdfs:// table is read through the JVM HDFS client") {
    assume(clusterFailure.isEmpty, s"MiniDFSCluster did not start: ${clusterFailure.orNull}")
    withTmpHdfsDir { dir =>
      val table = getFileSystem.makeQualified(dir).toString + "/table"
      assert(table.startsWith("hdfs://"))
      spark
        .range(0, 20000)
        .selectExpr("id", "concat('value-', cast(id as string)) as text", "id % 5 as part")
        .repartition(3)
        .write
        .partitionBy("part")
        .parquet(table)

      withSQLConf(CometConf.COMET_JVM_SCHEMES_KEY -> "hdfs") {
        val df = spark.read.parquet(table).where(col("id") % 2 === 0)
        val calls = JvmRangeReader.totalReadCalls()
        val direct = JvmRangeReader.totalDirectReadCalls()
        checkSparkAnswer(df)
        assert(nativeScans(df).size == 1, "the scan must be native")
        val served = JvmRangeReader.totalReadCalls() - calls
        assert(served > 0, "the JVM range reader must have served the read")
        // The HDFS stream reads into a ByteBuffer at a position, so every range lands in native
        // memory without a copy through a heap array.
        assert(JvmRangeReader.totalDirectReadCalls() - direct == served)
      }
    }
  }
}
