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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FutureDataInputStreamBuilder;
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
 * <p>A file is read with positioned reads, which leave the stream's position alone and so may
 * overlap on one stream. A stream holds a connection of its file system's pool, so a reader keeps
 * at most {@link #MAX_OPEN_FILES_KEY} streams open. To open one more it closes the stream that has
 * been idle longest, and opens that file again if the scan comes back to it. When every open stream
 * is being read, the read of another file waits for one of them to return.
 */
public final class JvmRangeReader implements Closeable {

  /**
   * The most bytes copied through a heap array at once, for a stream that cannot read into a {@link
   * ByteBuffer} at a position.
   */
  static final int COPY_CHUNK_BYTES = 8 * 1024 * 1024;

  /**
   * The Hadoop configuration key for the most streams one reader keeps open. A scan reads its files
   * one after another, so a few are enough.
   */
  public static final String MAX_OPEN_FILES_KEY = "fs.comet.jvm.max.open.files";

  static final int MAX_OPEN_FILES_DEFAULT = 8;

  // Totals for the whole JVM, so that a test or a diagnostic can tell that reads came through
  // here.
  private static final LongAdder READ_CALLS = new LongAdder();
  private static final LongAdder BYTES_READ = new LongAdder();
  private static final LongAdder FILES_OPENED = new LongAdder();
  private static final LongAdder DIRECT_READ_CALLS = new LongAdder();
  private static final LongAdder STATUS_CALLS = new LongAdder();

  private final Configuration conf;
  private final UserGroupInformation user;
  private final ClassLoader classLoader;
  private final int maxOpenFiles;
  private final ConcurrentHashMap<String, OpenFile> files = new ConcurrentHashMap<>();
  // Guards openStreams, the number of places taken for open streams. Never taken while holding
  // the monitor of an OpenFile; an OpenFile's monitor may be taken while holding it.
  private final Object streams = new Object();
  private int openStreams;
  // Orders the uses of this reader's streams, to find the one idle longest.
  private final AtomicLong uses = new AtomicLong();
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
    this.maxOpenFiles = Math.max(1, conf.getInt(MAX_OPEN_FILES_KEY, MAX_OPEN_FILES_DEFAULT));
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

  /** The number of streams every reader of this JVM has opened. */
  public static long totalFilesOpened() {
    return FILES_OPENED.sum();
  }

  /** The number of times every reader of this JVM has asked a file system for a file's status. */
  public static long totalStatusCalls() {
    return STATUS_CALLS.sum();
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
   *
   * @param fileLength the length of the file when the scan knows it, which spares the file system a
   *     status request; negative when it does not
   */
  public void read(String path, long fileLength, long offset, ByteBuffer target)
      throws IOException {
    int length = target.remaining();
    call(
        () -> {
          file(path).read(fileLength, offset, target);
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
    synchronized (streams) {
      streams.notifyAll();
    }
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

  /**
   * Takes one of the {@link #maxOpenFiles} places for an open stream, closing the stream that has
   * been idle longest when none is free, and waiting for a read to return when none is idle.
   */
  private void reserveStream() throws IOException {
    synchronized (streams) {
      while (true) {
        if (closed) {
          throw new IOException("The range reader of this scan is closed");
        }
        if (openStreams < maxOpenFiles) {
          openStreams++;
          return;
        }
        OpenFile idlest = null;
        long idlestUse = Long.MAX_VALUE;
        for (OpenFile file : files.values()) {
          long lastUse = file.idleSince();
          if (lastUse < idlestUse) {
            idlest = file;
            idlestUse = lastUse;
          }
        }
        if (idlest != null) {
          // A read may have taken the stream since it was found idle; either way, look again.
          idlest.closeIfIdle();
        } else {
          try {
            streams.wait();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting to open a file");
          }
        }
      }
    }
  }

  /** Gives back a place taken with {@link #reserveStream}, or tells waiters a stream is idle. */
  private void streamReturned(boolean closedStream) {
    synchronized (streams) {
      if (closedStream) {
        openStreams--;
      }
      streams.notifyAll();
    }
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

  /** One file of the scan: its status when asked for, and its stream while it is being read. */
  private final class OpenFile {
    private final Path path;
    private FileStatus status;
    private FSDataInputStream in;
    // The reads that hold the stream, and the last use of it, for closeIdleStreams.
    private int readers;
    private long lastUse;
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
        STATUS_CALLS.increment();
      }
      return status;
    }

    /** The stream if it is open, held until {@link #release}; null if it is not. */
    private synchronized FSDataInputStream acquireOpen() {
      if (in == null) {
        return null;
      }
      readers++;
      lastUse = uses.incrementAndGet();
      return in;
    }

    /**
     * The stream, held until {@link #release}. The caller has reserved a place for it, which is
     * given back when another read opened the stream first or the open fails.
     */
    private FSDataInputStream acquire(long fileLength) throws IOException {
      boolean placeUsed = false;
      try {
        synchronized (this) {
          if (in == null) {
            in = open(fileLength);
            placeUsed = true;
          }
          readers++;
          lastUse = uses.incrementAndGet();
          return in;
        }
      } finally {
        if (!placeUsed) {
          streamReturned(true);
        }
      }
    }

    private FSDataInputStream open(long fileLength) throws IOException {
      FileSystem fs = path.getFileSystem(conf);
      // The options are hints that a file system ignores when it does not know them: a Parquet
      // read seeks between column chunks, and ABFS otherwise serializes positioned reads behind
      // its read-ahead buffer.
      FutureDataInputStreamBuilder builder =
          fs.openFile(path)
              .opt("fs.option.openfile.read.policy", "parquet, columnar, vector, random")
              .opt("fs.azure.buffered.pread.disable", "true");
      // The status, or failing that the length, saves an object store an existence check.
      if (status != null) {
        builder = builder.withFileStatus(status);
      } else if (fileLength >= 0) {
        builder = builder.opt("fs.option.openfile.length", Long.toString(fileLength));
      }
      FSDataInputStream opened = FutureIO.awaitFuture(builder.build());
      if (closed) {
        opened.close();
        throw new IOException("The range reader of this scan is closed: cannot read " + path);
      }
      readsIntoByteBuffer = opened.hasCapability(StreamCapabilities.PREADBYTEBUFFER);
      FILES_OPENED.increment();
      return opened;
    }

    private void release() {
      synchronized (this) {
        readers--;
      }
      streamReturned(false);
    }

    /** The last use of the stream if it is open and no read holds it; otherwise the maximum. */
    synchronized long idleSince() {
      return in != null && readers == 0 ? lastUse : Long.MAX_VALUE;
    }

    /**
     * Closes the stream if no read holds it, and says whether it did. Called with a place reserved
     * for the stream, which is then free: the caller holds {@link #streams}.
     */
    synchronized boolean closeIfIdle() throws IOException {
      if (in == null || readers != 0) {
        return false;
      }
      FSDataInputStream stream = in;
      in = null;
      openStreams--;
      stream.close();
      return true;
    }

    void read(long fileLength, long offset, ByteBuffer target) throws IOException {
      FSDataInputStream stream = acquireOpen();
      if (stream == null) {
        reserveStream();
        stream = acquire(fileLength);
      }
      try {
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
      } finally {
        release();
      }
    }

    /** Closes the stream when the reader closes, whether or not a read holds it. */
    void close() throws IOException {
      FSDataInputStream stream;
      synchronized (this) {
        stream = in;
        in = null;
      }
      if (stream != null) {
        streamReturned(true);
        stream.close();
      }
    }
  }
}
