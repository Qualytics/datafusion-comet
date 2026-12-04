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

package org.apache.comet.objectstore;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.security.PrivilegedExceptionAction;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.functional.FutureIO;

/**
 * Reads byte ranges of the files of one native scan through Hadoop's FileSystem API.
 *
 * <p>The native Parquet reader decodes the files of a scheme listed in {@code
 * fs.comet.jvm.schemes}, but fetches their bytes through this class rather than through a native
 * storage client. The FileSystem then does everything it does for a JVM read: it resolves
 * credentials, delegation tokens and encryption zones, and a custom FileSystem implementation works
 * as it does for Spark's own reader.
 *
 * <p>A reader belongs to one scan of one task. It is created on the task's thread with that scan's
 * Hadoop configuration and the task's user, and it is closed when the task ends. Native code calls
 * {@link #status} and {@link #read} from its own threads, which carry neither the task's user nor
 * its context class loader, so every call runs as the user and with the class loader that were
 * captured at construction. Calls may overlap.
 *
 * <p>Each file is opened once and read with positioned reads, which leave the stream's position
 * alone and so may overlap on one stream.
 */
public final class JvmRangeReader implements Closeable {

  /**
   * The most bytes copied through a heap array at once, for a stream that cannot read into a {@link
   * ByteBuffer} at a position.
   */
  static final int COPY_CHUNK_BYTES = 8 * 1024 * 1024;

  // Totals for the whole JVM, so that a test or a diagnostic can tell that reads came through
  // here.
  private static final LongAdder READ_CALLS = new LongAdder();
  private static final LongAdder BYTES_READ = new LongAdder();
  private static final LongAdder FILES_OPENED = new LongAdder();
  private static final LongAdder DIRECT_READ_CALLS = new LongAdder();

  private final Configuration conf;
  private final UserGroupInformation user;
  private final ClassLoader classLoader;
  private final ConcurrentHashMap<String, OpenFile> files = new ConcurrentHashMap<>();
  private volatile boolean closed;

  /**
   * Creates a reader for one scan. Call on the task's thread.
   *
   * @param conf the scan's Hadoop configuration: the session's, with the scan's reader options
   * @param user the user the task runs as, whose credentials the reads use
   */
  public JvmRangeReader(Configuration conf, UserGroupInformation user) {
    this.conf = conf;
    this.user = user;
    this.classLoader = Thread.currentThread().getContextClassLoader();
  }

  /** The number of {@link #read} calls every reader of this JVM has completed. */
  public static long totalReadCalls() {
    return READ_CALLS.sum();
  }

  /** The number of bytes every reader of this JVM has read. */
  public static long totalBytesRead() {
    return BYTES_READ.sum();
  }

  /**
   * The number of {@link #read} calls that the stream filled in place, without a copy through a
   * heap array.
   */
  public static long totalDirectReadCalls() {
    return DIRECT_READ_CALLS.sum();
  }

  /** The number of files every reader of this JVM has opened. */
  public static long totalFilesOpened() {
    return FILES_OPENED.sum();
  }

  /**
   * The status of the file at {@code path}, a complete URI, as its length in bytes followed by its
   * modification time in milliseconds since the epoch. Called natively.
   */
  public long[] status(String path) throws IOException {
    FileStatus status = call(() -> file(path).status());
    return new long[] {status.getLen(), status.getModificationTime()};
  }

  /**
   * Fills {@code target} with the bytes of the file at {@code path}, a complete URI, that start at
   * {@code offset}. Fails with an {@link java.io.EOFException} when the file ends first. Called
   * natively, with a direct buffer over native memory that is not used after the call returns.
   */
  public void read(String path, long offset, ByteBuffer target) throws IOException {
    int length = target.remaining();
    call(
        () -> {
          file(path).read(offset, target);
          return null;
        });
    READ_CALLS.increment();
    BYTES_READ.add(length);
  }

  /**
   * Closes every file this reader opened. A call that is still reading fails, and so does every
   * later call.
   */
  @Override
  public void close() throws IOException {
    closed = true;
    IOException failure = null;
    for (OpenFile file : files.values()) {
      try {
        file.close();
      } catch (IOException e) {
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    files.clear();
    if (failure != null) {
      throw failure;
    }
  }

  private OpenFile file(String path) throws IOException {
    if (closed) {
      throw new IOException("The range reader of this scan is closed: cannot read " + path);
    }
    return files.computeIfAbsent(path, OpenFile::new);
  }

  /** Runs {@code action} as the task's user, with the task's context class loader. */
  private <T> T call(PrivilegedExceptionAction<T> action) throws IOException {
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    thread.setContextClassLoader(classLoader);
    try {
      return user.doAs(action);
    } catch (InterruptedException e) {
      thread.interrupt();
      InterruptedIOException interrupted = new InterruptedIOException(e.getMessage());
      interrupted.initCause(e);
      throw interrupted;
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  /** One file of the scan: its status, and its stream once something has been read from it. */
  private final class OpenFile {
    private final Path path;
    private FileStatus status;
    private FSDataInputStream in;
    // Whether the stream reads into a ByteBuffer at a position. Reads of one file can overlap, so
    // this is only ever cleared.
    private volatile boolean readsIntoByteBuffer;

    OpenFile(String path) {
      // The path is taken literally, as Spark's readers take the path of a file split.
      this.path = new Path(path);
    }

    synchronized FileStatus status() throws IOException {
      if (status == null) {
        status = path.getFileSystem(conf).getFileStatus(path);
      }
      return status;
    }

    private synchronized FSDataInputStream stream() throws IOException {
      if (in == null) {
        FileSystem fs = path.getFileSystem(conf);
        // The status saves an object store a second existence check. The options are hints that
        // a file system ignores when it does not know them: a Parquet read seeks between column
        // chunks, and ABFS otherwise serializes positioned reads behind its read-ahead buffer.
        FSDataInputStream opened =
            FutureIO.awaitFuture(
                fs.openFile(path)
                    .withFileStatus(status())
                    .opt("fs.option.openfile.read.policy", "parquet, columnar, vector, random")
                    .opt("fs.azure.buffered.pread.disable", "true")
                    .build());
        if (closed) {
          opened.close();
          throw new IOException("The range reader of this scan is closed: cannot read " + path);
        }
        readsIntoByteBuffer = opened.hasCapability(StreamCapabilities.PREADBYTEBUFFER);
        in = opened;
        FILES_OPENED.increment();
      }
      return in;
    }

    void read(long offset, ByteBuffer target) throws IOException {
      FSDataInputStream stream = stream();
      if (readsIntoByteBuffer) {
        try {
          stream.readFully(offset, target);
          DIRECT_READ_CALLS.increment();
          return;
        } catch (UnsupportedOperationException e) {
          // The stream claimed a capability it does not have. Nothing was read.
          readsIntoByteBuffer = false;
        }
      }
      byte[] chunk = new byte[Math.min(target.remaining(), COPY_CHUNK_BYTES)];
      long position = offset;
      while (target.hasRemaining()) {
        int length = Math.min(target.remaining(), chunk.length);
        stream.readFully(position, chunk, 0, length);
        target.put(chunk, 0, length);
        position += length;
      }
    }

    synchronized void close() throws IOException {
      if (in != null) {
        in.close();
        in = null;
      }
    }
  }
}
