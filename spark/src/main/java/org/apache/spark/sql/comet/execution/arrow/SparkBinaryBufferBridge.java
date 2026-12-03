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

package org.apache.spark.sql.comet.execution.arrow;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.ForeignAllocation;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;

/** Shares plain binary payloads from an immutable Spark Arrow cache batch with Comet. */
public final class SparkBinaryBufferBridge {
  private SparkBinaryBufferBridge() {}

  // Spark exposes an unshaded Arrow ValueVector. The release JAR relocates Comet's Arrow classes:
  // even calling ArrowColumnVector.getValueVector directly would link to the wrong JVM descriptor.
  // Resolve public methods once from Spark's actual return types; exchange addresses and ownership
  // rather than objects that would cross the shaded type boundary.
  private static final class SparkArrow {
    final Method vector = ArrowColumnVector.class.getMethod("getValueVector");
    final Class<?> vectorType = vector.getReturnType();
    final Class<?> plainBinary =
        Class.forName(
            vectorType.getPackage().getName() + ".VarBinaryVector",
            false,
            vectorType.getClassLoader());
    final Method validity = vectorType.getMethod("getValidityBuffer");
    final Method offsets = vectorType.getMethod("getOffsetBuffer");
    final Method data = vectorType.getMethod("getDataBuffer");
    final Method size = vectorType.getMethod("getValueCount");
    final Method nulls = vectorType.getMethod("getNullCount");
    final Class<?> buf = data.getReturnType();
    final Method address = buf.getMethod("memoryAddress");
    final Method capacity = buf.getMethod("capacity");
    final Method manager = buf.getMethod("getReferenceManager");
    final Class<?> ref = manager.getReturnType();
    final Method allocator = ref.getMethod("getAllocator");
    final Method root = allocator.getReturnType().getMethod("getRoot");
    final Method retain = ref.getMethod("retain", buf, allocator.getReturnType());

    SparkArrow() throws ReflectiveOperationException {}
  }

  private static final class Access {
    static final SparkArrow API = resolve();

    static SparkArrow resolve() {
      try {
        return new SparkArrow();
      } catch (ReflectiveOperationException unavailable) {
        // An unsupported Spark Arrow version uses the standard copying reader.
        return null;
      }
    }
  }

  private static final class BorrowedAllocation extends ForeignAllocation {
    private final AutoCloseable owner;
    private final AtomicBoolean released = new AtomicBoolean();

    BorrowedAllocation(long size, long address, AutoCloseable owner) {
      super(size, address);
      this.owner = owner;
    }

    @Override
    protected void release0() {
      if (released.compareAndSet(false, true)) {
        try {
          owner.close();
        } catch (Exception e) {
          throw new IllegalStateException("Could not release Spark's retained Arrow buffer", e);
        }
      }
    }
  }

  private static ArrowBuf borrow(SparkArrow api, Object buf, BufferAllocator target)
      throws ReflectiveOperationException {
    long size = (long) api.capacity.invoke(buf);
    if (size == 0) {
      return target.getEmpty();
    }
    long address = (long) api.address.invoke(buf);
    Object manager = api.manager.invoke(buf);
    Object root = api.root.invoke(api.allocator.invoke(manager));
    // Spark closes its task allocator and source vectors independently of the native consumer.
    // Retaining into Spark's root also keeps that task allocator free to close.
    AutoCloseable owner = (AutoCloseable) api.retain.invoke(manager, buf, root);
    BorrowedAllocation allocation = new BorrowedAllocation(size, address, owner);
    try {
      return target.wrapForeignAllocation(allocation);
    } catch (Throwable error) {
      // Arrow may release the foreign reference itself if setup failed after reservation.
      allocation.release0();
      throw error;
    }
  }

  static boolean load(ColumnarBatch source, int first, int rows, VectorSchemaRoot target) {
    if (source.numCols() != 1
        || !(source.column(0) instanceof ArrowColumnVector)
        || target.getFieldVectors().size() != 1
        || !(target.getVector(0) instanceof VarBinaryVector)) {
      return false;
    }
    SparkArrow api = Access.API;
    if (api == null) {
      return false;
    }
    VarBinaryVector output = (VarBinaryVector) target.getVector(0);
    BufferAllocator allocator = output.getAllocator();
    try {
      Object sourceVector = api.vector.invoke(source.column(0));
      if (!api.plainBinary.isInstance(sourceVector)) {
        return false;
      }
      int length = (int) api.size.invoke(sourceVector);
      if (length != source.numRows()) {
        return false;
      }
      ArrowFieldNode node = new ArrowFieldNode(length, (int) api.nulls.invoke(sourceVector));
      try (ArrowBuf validity = borrow(api, api.validity.invoke(sourceVector), allocator);
          ArrowBuf offsets = borrow(api, api.offsets.invoke(sourceVector), allocator);
          ArrowBuf data = borrow(api, api.data.invoke(sourceVector), allocator)) {
        if (first == 0 && rows == length) {
          output.loadFieldBuffers(node, Arrays.asList(validity, offsets, data));
        } else {
          try (VarBinaryVector whole = new VarBinaryVector(output.getField(), allocator)) {
            whole.loadFieldBuffers(node, Arrays.asList(validity, offsets, data));
            // Arrow rebases offsets and validity bits where necessary and retains a slice of data.
            whole.splitAndTransferTo(first, rows, output);
          }
        }
        target.setRowCount(rows);
        return true;
      }
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Could not retain the Spark Arrow cache buffers", e);
    }
  }
}
