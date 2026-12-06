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

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.spark.rdd.InputFileBlockHolder
import org.apache.spark.sql.vectorized.ColumnarBatch

/**
 * Converts Spark column batches to Arrow for native consumers. Normally the reader copies and
 * coalesces values up to the configured batch size before a producer may reuse its input. For an
 * opted-in scan of Spark's Arrow cache, it retains the decoded buffers of the flat columns
 * instead, copies only the other columns, and emits one source batch or slice at a time. Both
 * paths honor input-file boundaries for expressions that read [[InputFileBlockHolder]].
 */
private[comet] class SparkColumnarArrowReader(
    allocator: BufferAllocator,
    arrowSchema: Schema,
    source: Iterator[ColumnarBatch],
    maxRecordsPerBatch: Int,
    onConversionNs: Long => Unit = _ => (),
    onZeroCopyBatch: Option[() => Unit] = None)
    extends ArrowReader(allocator) {

  private var current: ColumnarBatch = _
  private var rowsConsumedInCurrent: Int = 0
  private var currentInputFilePath: String = _
  private var currentInputFileStart: Long = -1L
  private var currentInputFileLength: Long = -1L

  override protected def readSchema(): Schema = arrowSchema

  override def bytesRead(): Long = 0L

  override protected def closeReadSource(): Unit = ()

  private def advanceToNonEmptyBatch(): Boolean = {
    while (current == null || rowsConsumedInCurrent >= current.numRows()) {
      if (current != null) {
        // We don't own Spark ColumnarBatches; just drop the reference.
        current = null
        rowsConsumedInCurrent = 0
      }
      if (!source.hasNext) {
        return false
      }
      current = source.next()
      rowsConsumedInCurrent = 0
      currentInputFilePath = InputFileBlockHolder.getInputFilePath.toString
      currentInputFileStart = InputFileBlockHolder.getStartOffset
      currentInputFileLength = InputFileBlockHolder.getLength
    }
    true
  }

  private def restoreInputFile(path: String, start: Long, length: Long): Unit = {
    if (start < 0) {
      if (InputFileBlockHolder.getStartOffset >= 0) {
        InputFileBlockHolder.unset()
      }
    } else {
      InputFileBlockHolder.set(path, start, length)
    }
  }

  /**
   * Loads the next `rows` rows of `current`, retaining the buffers of every column that
   * [[SparkBinaryBufferBridge]] can share and copying the other columns. Returns false, with the
   * root untouched, when no column can be shared.
   */
  private def loadRetained(rows: Int): Boolean = {
    val root = getVectorSchemaRoot
    val vectors = root.getFieldVectors
    if (current.numCols() < vectors.size) {
      return false
    }
    val retained = Array.tabulate(vectors.size) { i =>
      SparkBinaryBufferBridge.borrowable(current.column(i), current.numRows(), vectors.get(i))
    }
    if (!retained.contains(true)) {
      return false
    }
    var i = 0
    while (i < retained.length) {
      if (retained(i)) {
        SparkBinaryBufferBridge.load(
          current.column(i),
          rowsConsumedInCurrent,
          rows,
          vectors.get(i))
      } else {
        val writer = ArrowWriter.allocateFieldWriter(vectors.get(i), rows)
        writer.writeColumnSlice(current.column(i), rowsConsumedInCurrent, rows)
        writer.finish()
      }
      i += 1
    }
    root.setRowCount(rows)
    true
  }

  override def loadNextBatch(): Boolean = {
    prepareLoadNextBatch()

    if (!advanceToNonEmptyBatch()) {
      return false
    }
    // `current` may have been pulled while finishing the previous Arrow batch, then buffered
    // because its file context differed. Install its context only after that batch was consumed.
    restoreInputFile(currentInputFilePath, currentInputFileStart, currentInputFileLength)
    val outputInputFilePath = currentInputFilePath
    val outputInputFileStart = currentInputFileStart
    val outputInputFileLength = currentInputFileLength

    // Without a limit, each Spark batch becomes one Arrow batch.
    val batchSize =
      if (maxRecordsPerBatch <= 0) current.numRows() - rowsConsumedInCurrent
      else maxRecordsPerBatch
    // Pulling the next source batch is the producer's time, not conversion time.
    var conversionNs = 0L
    var startNs = System.nanoTime()
    val remaining = math.min(batchSize, current.numRows() - rowsConsumedInCurrent)
    if (onZeroCopyBatch.isDefined && loadRetained(remaining)) {
      rowsConsumedInCurrent += remaining
      onConversionNs(System.nanoTime() - startNs)
      onZeroCopyBatch.get.apply()
      return true
    }
    val writer = ArrowWriter.create(getVectorSchemaRoot, batchSize)
    var rowsProduced = 0
    var more = true
    while (more) {
      val rows = math.min(batchSize - rowsProduced, current.numRows() - rowsConsumedInCurrent)
      writer.writeColumns(current, rowsConsumedInCurrent, rows)
      rowsConsumedInCurrent += rows
      rowsProduced += rows
      more = rowsProduced < batchSize && {
        conversionNs += System.nanoTime() - startNs
        val advanced = advanceToNonEmptyBatch()
        startNs = System.nanoTime()
        val sameInputFile = advanced &&
          currentInputFilePath == outputInputFilePath &&
          currentInputFileStart == outputInputFileStart &&
          currentInputFileLength == outputInputFileLength
        if (!sameInputFile) {
          // `source.next()` updates InputFileBlockHolder before the current Arrow batch reaches
          // downstream Spark expressions. Keep the new Spark batch buffered and restore the
          // context that describes every row in the Arrow batch being returned.
          restoreInputFile(outputInputFilePath, outputInputFileStart, outputInputFileLength)
        }
        sameInputFile
      }
    }
    writer.finish()
    onConversionNs(conversionNs + System.nanoTime() - startNs)
    true
  }
}
