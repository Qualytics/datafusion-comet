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
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.List;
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
   * The Hadoop configuration key for the most streams one reader keeps open: at least 1, which a
   * smaller value is raised to. A scan reads its files one after another, so a few are enough.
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
  // Guards openStreams, the number of places taken for streams that are open or being opened or
  // closed, and the stream fields of every OpenFile. Never held across a call to a file system,
  // so a stalled open or close delays no other file's reads.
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
    List<FSDataInputStream> open = new ArrayList<>();
    synchronized (streams) {
      closed = true;
      for (OpenFile file : files.values()) {
        if (file.in != null) {
          open.add(file.in);
          file.in = null;
          openStreams--;
        }
      }
      streams.notifyAll();
    }
    files.clear();
    IOException failure = null;
    for (FSDataInputStream stream : open) {
      try {
        stream.close();
      } catch (IOException e) {
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  private OpenFile file(String path) throws IOException {
    if (closed) {
      throw new IOException("The range reader of this scan is closed: cannot read " + path);
    }
    OpenFile file = files.get(path);
    if (file == null) {
      // The path is the URI of a file split, which Spark's readers parse the same way.
      Path parsed;
      try {
        parsed = new Path(new URI(path));
      } catch (URISyntaxException e) {
        throw new IOException("Cannot read " + path + ": not a valid URI", e);
      }
      file = files.computeIfAbsent(path, ignored -> new OpenFile(parsed));
    }
    return file;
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

  /** Waits on {@link #streams}, which the caller holds, for a stream to be returned. */
  private void awaitStream() throws IOException {
    try {
      streams.wait();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException("Interrupted while waiting to open a file");
    }
  }

  /** The open stream that no read holds and that was used longest ago, or null. */
  private OpenFile idlestStream() {
    OpenFile idlest = null;
    for (OpenFile file : files.values()) {
      if (file.in != null
          && file.readers == 0
          && (idlest == null || file.lastUse < idlest.lastUse)) {
        idlest = file;
      }
    }
    return idlest;
  }

  /** One file of the scan: its status when asked for, and its stream while it is being read. */
  private final class OpenFile {
    private final Path path;
    private volatile FileStatus status;
    // Guarded by `streams`: the stream when it is open, whether a read is opening it, the reads
    // that hold it, and its last use.
    private FSDataInputStream in;
    private boolean opening;
    private int readers;
    private long lastUse;
    // Whether the stream reads into a ByteBuffer at a position. Reads of one file can overlap, so
    // this is only ever cleared.
    private volatile boolean readsIntoByteBuffer;

    OpenFile(Path path) {
      this.path = path;
    }

    synchronized FileStatus status() throws IOException {
      if (status == null) {
        status = path.getFileSystem(conf).getFileStatus(path);
        STATUS_CALLS.increment();
      }
      return status;
    }

    /**
     * The stream, held until {@link #release}. Opens it when it is not open, which takes one of the
     * {@link #maxOpenFiles} places: a free one, or that of the stream idle longest, which is closed
     * first, or else the first one a read returns.
     */
    private FSDataInputStream acquire(long fileLength) throws IOException {
      FSDataInputStream evicted = null;
      synchronized (streams) {
        while (true) {
          if (closed) {
            throw new IOException("The range reader of this scan is closed: cannot read " + path);
          }
          if (in != null) {
            readers++;
            lastUse = uses.incrementAndGet();
            return in;
          }
          if (opening) {
            // Another read is opening this file.
            awaitStream();
            continue;
          }
          if (openStreams < maxOpenFiles) {
            openStreams++;
            break;
          }
          OpenFile idlest = idlestStream();
          if (idlest != null) {
            // Its place passes to this file.
            evicted = idlest.in;
            idlest.in = null;
            break;
          }
          awaitStream();
        }
        opening = true;
      }
      FSDataInputStream opened = null;
      boolean kept = false;
      try {
        if (evicted != null) {
          evicted.close();
        }
        opened = open(fileLength);
      } finally {
        synchronized (streams) {
          opening = false;
          if (opened != null && !closed) {
            in = opened;
            readers++;
            lastUse = uses.incrementAndGet();
            kept = true;
          } else {
            openStreams--;
          }
          streams.notifyAll();
        }
      }
      if (!kept) {
        // The reader closed while the file was being opened.
        opened.close();
        throw new IOException("The range reader of this scan is closed: cannot read " + path);
      }
      return opened;
    }

    private FSDataInputStream open(long fileLength) throws IOException {
      FileSystem fs = path.getFileSystem(conf);
      // The read policy is a hint that a file system ignores when it does not know it: a Parquet
      // read seeks between column chunks.
      FutureDataInputStreamBuilder builder =
          fs.openFile(path)
              .opt("fs.option.openfile.read.policy", "parquet, columnar, vector, random");
      // The status, or failing that the length, saves an object store an existence check.
      FileStatus known = status;
      if (known != null) {
        builder = builder.withFileStatus(known);
      } else if (fileLength >= 0) {
        builder = builder.opt("fs.option.openfile.length", Long.toString(fileLength));
      }
      FSDataInputStream opened = FutureIO.awaitFuture(builder.build());
      readsIntoByteBuffer = opened.hasCapability(StreamCapabilities.PREADBYTEBUFFER);
      FILES_OPENED.increment();
      return opened;
    }

    private void release() {
      synchronized (streams) {
        readers--;
        streams.notifyAll();
      }
    }

    void read(long fileLength, long offset, ByteBuffer target) throws IOException {
      FSDataInputStream stream = acquire(fileLength);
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
  }
}
