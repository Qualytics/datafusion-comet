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
 * Local files under a scheme that no native storage client knows. Records the user and the
 * configured token each file is opened with.
 */
public class ReadTrackingFileSystem extends RawLocalFileSystem {

  public static final String SCHEME = "comet-tracking";
  public static final String PREFIX = SCHEME + "://store";
  public static final String TOKEN = "fs.comet-tracking.token";

  /** "path|user|token" of every open, in order. */
  public static final List<String> opens = new CopyOnWriteArrayList<>();

  public static final AtomicInteger openStreams = new AtomicInteger();

  public ReadTrackingFileSystem() {
    // Avoid `URI scheme is not "file"` in DeprecatedRawLocalFileStatus.getOwner.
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

  @Override
  public FSDataInputStream open(Path f, int bufferSize) throws IOException {
    String user = UserGroupInformation.getCurrentUser().getShortUserName();
    opens.add(f.toUri().getPath() + "|" + user + "|" + getConf().get(TOKEN));
    openStreams.incrementAndGet();
    return new FSDataInputStream(super.open(f, bufferSize)) {
      @Override
      public void close() throws IOException {
        openStreams.decrementAndGet();
        super.close();
      }
    };
  }
}
