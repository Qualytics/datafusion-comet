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
import java.net.URI;
import java.nio.ByteBuffer;
import java.security.PrivilegedExceptionAction;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.functional.FutureIO;

/**
 * Reads byte ranges of one native scan's files through Hadoop's FileSystem API.
 *
 * <p>Belongs to one scan of one task. Native code calls {@link #read} from its own threads, which
 * carry neither the task's user nor its class loader, so both are captured at construction and
 * every read runs with them and with the scan's own configuration.
 */
public final class JvmRangeReader implements Closeable {

  private static final int CHUNK_BYTES = 8 * 1024 * 1024;

  private final Configuration conf;
  private final UserGroupInformation user;
  private final ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
  private final Map<String, FSDataInputStream> streams = new HashMap<>();
  private boolean closed;

  /** Call on the task's thread. */
  public JvmRangeReader(Configuration conf) throws IOException {
    this.conf = conf;
    this.user = UserGroupInformation.getCurrentUser();
  }

  /** Fills {@code target} from {@code offset} of the file at {@code uri}. Called natively. */
  public void read(String uri, long fileLength, long offset, ByteBuffer target) throws Exception {
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    thread.setContextClassLoader(classLoader);
    try {
      user.doAs(
          (PrivilegedExceptionAction<Void>)
              () -> {
                FSDataInputStream in = stream(uri, fileLength);
                byte[] chunk = new byte[Math.min(target.remaining(), CHUNK_BYTES)];
                long position = offset;
                while (target.hasRemaining()) {
                  int length = Math.min(target.remaining(), chunk.length);
                  // A positioned read, so reads of one stream may overlap.
                  in.readFully(position, chunk, 0, length);
                  target.put(chunk, 0, length);
                  position += length;
                }
                return null;
              });
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  private synchronized FSDataInputStream stream(String uri, long fileLength) throws Exception {
    if (closed) {
      throw new IOException("The scan reading " + uri + " has ended");
    }
    FSDataInputStream in = streams.get(uri);
    if (in == null) {
      Path path = new Path(new URI(uri));
      in =
          FutureIO.awaitFuture(
              path.getFileSystem(conf)
                  .openFile(path)
                  .opt("fs.option.openfile.read.policy", "parquet, columnar, vector, random")
                  .opt("fs.option.openfile.length", Long.toString(fileLength))
                  .build());
      streams.put(uri, in);
    }
    return in;
  }

  @Override
  public synchronized void close() {
    closed = true;
    streams.values().forEach(IOUtils::closeStream);
    streams.clear();
  }
}
