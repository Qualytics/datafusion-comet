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

package org.apache.comet.hadoop.fs;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * A local-disk-backed FileSystem under its own scheme that records which user opened and read each
 * file, and how many of its streams are open.
 *
 * <p>No native storage client knows the scheme, so a native scan can only read it through Hadoop's
 * FileSystem API. The recordings are static, since FileSystem instances are cached and the tests
 * run in local mode.
 */
public class ReadTrackingFileSystem extends RawLocalFileSystem {

  public static final String SCHEME = "comet-tracking";

  public static final String PREFIX = SCHEME + "://store";

  /** One open or positioned read: the file, and the short name of the user that ran it. */
  public static final class Access {
    public final String path;
    public final String user;

    Access(String path, String user) {
      this.path = path;
      this.user = user;
    }
  }

  /** Every open of a file through this FileSystem, in order. */
  public static final List<Access> opens = new CopyOnWriteArrayList<>();

  /** Every positioned read of a file through this FileSystem, in order. */
  public static final List<Access> reads = new CopyOnWriteArrayList<>();

  /** The streams opened and not yet closed. */
  public static final AtomicInteger openStreams = new AtomicInteger();

  /** The most streams that were open at once since the last reset. */
  public static final AtomicInteger maxOpenStreams = new AtomicInteger();

  public static void reset() {
    opens.clear();
    reads.clear();
    openStreams.set(0);
    maxOpenStreams.set(0);
  }

  public ReadTrackingFileSystem() {
    // Avoid `URI scheme is not "file"` error on
    // RawLocalFileSystem$DeprecatedRawLocalFileStatus.getOwner
    RawLocalFileSystem.useStatIfAvailable();
  }

  @Override
  public String getScheme() {
    return SCHEME;
  }

  @Override
  public URI getUri() {
    return URI.create(PREFIX);
  }

  private static String currentUser() throws IOException {
    return UserGroupInformation.getCurrentUser().getShortUserName();
  }

  @Override
  public FSDataInputStream open(Path f, int bufferSize) throws IOException {
    String path = f.toUri().getPath();
    opens.add(new Access(path, currentUser()));
    maxOpenStreams.accumulateAndGet(openStreams.incrementAndGet(), Math::max);
    return new FSDataInputStream(super.open(f, bufferSize)) {
      private boolean closed;

      @Override
      public void readFully(long position, byte[] buffer, int offset, int length)
          throws IOException {
        reads.add(new Access(path, currentUser()));
        super.readFully(position, buffer, offset, length);
      }

      @Override
      public synchronized void close() throws IOException {
        if (!closed) {
          closed = true;
          openStreams.decrementAndGet();
        }
        super.close();
      }
    };
  }
}
