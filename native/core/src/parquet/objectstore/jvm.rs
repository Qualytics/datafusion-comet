// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//! An object store that reads one scan's files through Hadoop's `FileSystem` API in the JVM.

use std::collections::HashMap;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::error::DataFusionError;
use datafusion_comet_jni_bridge::JavaRangeReader;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};

/// Bound to one scan of one task by its reader, which carries that task's user and that scan's
/// configuration. It must never enter the process-wide store cache.
pub(crate) struct JvmObjectStore {
    pub(crate) reader: Arc<JavaRangeReader>,
    /// The URI Spark wrote and the length of each file the scan lists.
    pub(crate) files: HashMap<Path, (String, u64)>,
}

impl JvmObjectStore {
    fn read_only<T>(operation: &str) -> Result<T> {
        Err(Error::NotImplemented {
            operation: operation.to_string(),
            implementer: "JvmObjectStore".to_string(),
        })
    }
}

fn generic(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic {
        store: "JVM",
        source: source.into(),
    }
}

impl Debug for JvmObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("JvmObjectStore")
    }
}

impl Display for JvmObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("JvmObjectStore")
    }
}

#[async_trait]
impl ObjectStore for JvmObjectStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let (uri, length) = self
            .files
            .get(location)
            .cloned()
            .ok_or_else(|| generic(format!("{location} is not a file of this scan")))?;
        let range = match &options.range {
            Some(range) => range.as_range(length).map_err(generic)?,
            None => 0..length,
        };
        let mut buffer = vec![
            0u8;
            if options.head {
                0
            } else {
                (range.end - range.start) as usize
            }
        ];
        let (reader, start) = (Arc::clone(&self.reader), range.start);
        // The read blocks inside the JVM, so it runs off the async workers.
        let bytes = tokio::task::spawn_blocking(move || {
            reader.read(&uri, length, start, &mut buffer)?;
            Ok(Bytes::from(buffer))
        })
        .await?
        .map_err(|error| match error {
            DataFusionError::ObjectStore(error) => *error,
            error => generic(error),
        })?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta: ObjectMeta {
                location: location.clone(),
                last_modified: Default::default(),
                size: length,
                e_tag: None,
                version: None,
            },
            range,
            attributes: Attributes::default(),
            extensions: Default::default(),
        })
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Self::read_only("put_opts")
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Self::read_only("put_multipart_opts")
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Self::read_only("delete_stream") }).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Self::read_only("list") }).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Self::read_only("list_with_delimiter")
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Self::read_only("copy_opts")
    }
}
