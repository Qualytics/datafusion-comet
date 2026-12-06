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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.ForeignAllocation;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnVector;

/** Shares the buffers of flat columns from an immutable Spark Arrow cache batch with Comet. */
public final class SparkBinaryBufferBridge {
  private SparkBinaryBufferBridge() {}

  // The vectors whose buffers Spark's Arrow cache and Comet's copying writer lay out identically.
  // Nested vectors, and the large and view layouts that neither side writes, are copied instead.
  private static final Class<?>[] FLAT_VECTORS = {
    BitVector.class,
    TinyIntVector.class,
    SmallIntVector.class,
    IntVector.class,
    BigIntVector.class,
    Float4Vector.class,
    Float8Vector.class,
    DecimalVector.class,
    DateDayVector.class,
    TimeStampMicroTZVector.class,
    TimeStampMicroVector.class,
    VarCharVector.class,
    VarBinaryVector.class
  };

  // Spark exposes an unshaded Arrow ValueVector. The release JAR relocates Comet's Arrow classes:
  // even calling ArrowColumnVector.getValueVector directly would link to the wrong JVM descriptor.
  // Resolve public methods once from Spark's actual return types; exchange addresses and ownership
  // rather than objects that would cross the shaded type boundary.
  private static final class SparkArrow {
    final Method vector = ArrowColumnVector.class.getMethod("getValueVector");
    final Class<?> vectorType = vector.getReturnType();
    // Comet's vector class to the Spark class of the same layout.
    final Map<Class<?>, Class<?>> flat = new HashMap<>();
    final Method field = vectorType.getMethod("getField");
    final Method dictionary = field.getReturnType().getMethod("getDictionary");
    final Method validity = vectorType.getMethod("getValidityBuffer");
    final Method offsets = vectorType.getMethod("getOffsetBuffer");
    final Method data = vectorType.getMethod("getDataBuffer");
    final Method size = vectorType.getMethod("getValueCount");
    final Method nulls = vectorType.getMethod("getNullCount");
    final Method precision;
    final Method scale;
    final Class<?> buf = data.getReturnType();
    final Method address = buf.getMethod("memoryAddress");
    final Method capacity = buf.getMethod("capacity");
    final Method manager = buf.getMethod("getReferenceManager");
    final Class<?> ref = manager.getReturnType();
    final Method allocator = ref.getMethod("getAllocator");
    final Method root = allocator.getReturnType().getMethod("getRoot");
    final Method retain = ref.getMethod("retain", buf, allocator.getReturnType());

    SparkArrow() throws ReflectiveOperationException {
      for (Class<?> comet : FLAT_VECTORS) {
        flat.put(
            comet,
            Class.forName(
                vectorType.getPackage().getName() + "." + comet.getSimpleName(),
                false,
                vectorType.getClassLoader()));
      }
      Class<?> decimal = flat.get(DecimalVector.class);
      precision = decimal.getMethod("getPrecision");
      scale = decimal.getMethod("getScale");
    }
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

  /**
   * Whether {@link #load} can share {@code source}, a column of a batch of {@code rows} rows, with
   * {@code target}: a plain Spark Arrow vector of exactly the layout that {@code target} holds.
   */
  static boolean borrowable(ColumnVector source, int rows, FieldVector target) {
    SparkArrow api = Access.API;
    if (api == null || !(source instanceof ArrowColumnVector)) {
      return false;
    }
    Class<?> layout = api.flat.get(target.getClass());
    if (layout == null) {
      return false;
    }
    try {
      Object vector = api.vector.invoke(source);
      if (vector.getClass() != layout
          || (int) api.size.invoke(vector) != rows
          || api.dictionary.invoke(api.field.invoke(vector)) != null) {
        return false;
      }
      if (target instanceof DecimalVector) {
        DecimalVector decimal = (DecimalVector) target;
        return (int) api.precision.invoke(vector) == decimal.getPrecision()
            && (int) api.scale.invoke(vector) == decimal.getScale();
      }
      return true;
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Could not inspect the Spark Arrow cache vector", e);
    }
  }

  /**
   * Makes {@code target} hold rows {@code [first, first + rows)} of {@code source}, which must be
   * {@link #borrowable}, by retaining the source buffers rather than copying them.
   */
  static void load(ColumnVector source, int first, int rows, FieldVector target) {
    SparkArrow api = Access.API;
    BufferAllocator allocator = target.getAllocator();
    List<ArrowBuf> buffers = new ArrayList<>(3);
    try {
      Object vector = api.vector.invoke(source);
      int length = (int) api.size.invoke(vector);
      ArrowFieldNode node = new ArrowFieldNode(length, (int) api.nulls.invoke(vector));
      buffers.add(borrow(api, api.validity.invoke(vector), allocator));
      if (target instanceof BaseVariableWidthVector) {
        buffers.add(borrow(api, api.offsets.invoke(vector), allocator));
      }
      buffers.add(borrow(api, api.data.invoke(vector), allocator));
      if (first == 0 && rows == length) {
        target.loadFieldBuffers(node, buffers);
      } else {
        try (FieldVector whole = (FieldVector) target.getField().createVector(allocator)) {
          whole.loadFieldBuffers(node, buffers);
          // Arrow retains a slice of each buffer that starts on a byte, and otherwise copies:
          // validity and boolean bits that start inside a byte, and offsets that need rebasing.
          whole.makeTransferPair(target).splitAndTransfer(first, rows);
        }
      }
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Could not retain the Spark Arrow cache buffers", e);
    } finally {
      // The vectors hold their own references by now. After a failure these are the only ones.
      for (ArrowBuf buffer : buffers) {
        buffer.close();
      }
    }
  }
}
