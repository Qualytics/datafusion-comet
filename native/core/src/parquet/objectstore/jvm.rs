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

//! An object store that reads through the JVM.
//!
//! The schemes listed in `fs.comet.jvm.schemes` are read by a JVM
//! `org.apache.comet.objectstore.JvmRangeReader`, which fetches byte ranges through Hadoop's
//! `FileSystem` API, while the native Parquet reader decodes them. The file system's own client
//! then supplies everything it does for a JVM read: credentials, delegation tokens, encryption
//! zones and custom `FileSystem` implementations.

use std::collections::HashMap;
use std::fmt::{self, Debug, Display, Formatter};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_comet_jni_bridge::{FileStatus, RangeReader};
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{coalesce_ranges, OBJECT_STORE_COALESCE_DEFAULT};
use object_store::{
    Attributes, CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};
use url::Url;

use crate::execution::operators::ExecutionError;
use crate::parquet::objectstore::url_redaction::{authority_without_password, display_authority};
use crate::parquet::parquet_support::scheme_in_list;

const STORE: &str = "JVM";

/// The Hadoop configuration key that lists the schemes read through the JVM.
pub(crate) const COMET_JVM_SCHEMES_KEY: &str = "fs.comet.jvm.schemes";

/// True if the scheme of `url`, as the scan wrote it, is listed in `fs.comet.jvm.schemes`. Unset
/// or empty lists nothing.
pub(crate) fn is_jvm_scheme(url: &Url, object_store_configs: &HashMap<String, String>) -> bool {
    object_store_configs
        .get(COMET_JVM_SCHEMES_KEY)
        .is_some_and(|schemes| scheme_in_list(schemes, url.scheme()))
}

/// Reads the files of one scan of one task through a [`RangeReader`].
///
/// A store is bound to its reader, and the reader carries one scan's configuration and one
/// task's identity and is closed when that task ends. A store is therefore never shared: it stays
/// out of the process-wide store cache, and [`Self::registration_url`] is unique to the instance,
/// so another scan or task attempt that reads the same authority gets its own store.
pub(crate) struct JvmObjectStore {
    /// `scheme://authority` of the files, as the scan wrote them: Hadoop reads the whole
    /// authority, user info included (the container of `wasbs://container@account/`).
    base: Url,
    /// `base` without a password, for messages.
    display: String,
    registration_url: ObjectStoreUrl,
    reader: Arc<dyn RangeReader>,
    /// The files the scan lists, with the URI and the length it has for each. Such a file is
    /// read under the URI Spark wrote, without asking the file system for its status.
    files: HashMap<Path, ScanFile>,
    /// The status of every other file, asked for once.
    statuses: Mutex<HashMap<Path, FileStatus>>,
}

/// A file as the scan lists it.
#[derive(Debug, Clone)]
pub(crate) struct ScanFile {
    /// The file's URI exactly as Spark wrote it, which is what Spark's own reader opens.
    pub(crate) uri: String,
    /// The file's length in bytes.
    pub(crate) length: u64,
}

/// The authority of `url` as the scan wrote it, user info included.
pub(crate) fn jvm_authority(url: &Url) -> &str {
    &url[url::Position::BeforeUsername..url::Position::AfterPort]
}

impl JvmObjectStore {
    /// A store for the files under the scheme and authority of `url`, read through `reader`.
    /// `files` holds the files the scan lists, by the location DataFusion asks for them under.
    pub(crate) fn try_new(
        url: &Url,
        reader: Arc<dyn RangeReader>,
        files: HashMap<Path, ScanFile>,
    ) -> std::result::Result<Self, ExecutionError> {
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(0);
        let instance = NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed);
        // DataFusion keys stores by scheme and authority only, so the instance goes in the
        // scheme. `+comet-` marks the suffix that the encryption lookup strips to recover the
        // physical URI. The registration URL is logged, so it carries no password; the instance
        // number alone keeps it unique.
        let registration_url = ObjectStoreUrl::parse(format!(
            "{}+comet-{instance:016x}-jvm://{}",
            url.scheme(),
            authority_without_password(url)
        ))?;
        let base = Url::parse(&format!("{}://{}", url.scheme(), jvm_authority(url)))
            .map_err(|e| ExecutionError::GeneralError(e.to_string()))?;
        Ok(Self {
            base,
            display: display_authority(url),
            registration_url,
            reader,
            files,
            statuses: Mutex::new(HashMap::new()),
        })
    }

    /// The URL this store is registered under in a `RuntimeEnv`, unique to this instance.
    pub(crate) fn registration_url(&self) -> &ObjectStoreUrl {
        &self.registration_url
    }

    /// The URI of `location` that the JVM reader opens: the one Spark wrote for a file the scan
    /// lists, and otherwise the location under this store's scheme and authority, with each
    /// segment percent-encoded.
    fn uri(&self, location: &Path) -> String {
        if let Some(file) = self.files.get(location) {
            return file.uri.clone();
        }
        let mut uri = self.base.clone();
        match uri.path_segments_mut() {
            Ok(mut segments) => {
                segments.extend(location.parts().map(|part| part.as_ref().to_string()));
            }
            // Only a URL without an authority has no segments, and a store always has one.
            Err(()) => return format!("{}/{}", self.base, location.as_ref()),
        }
        uri.into()
    }

    /// The length of `location`: the one the scan lists, or else the one the file system reports.
    async fn length(&self, location: &Path) -> Result<u64> {
        match self.files.get(location) {
            Some(file) => Ok(file.length),
            None => Ok(self.status(location).await?.length),
        }
    }

    async fn status(&self, location: &Path) -> Result<FileStatus> {
        let cached = self
            .statuses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(location)
            .copied();
        if let Some(status) = cached {
            return Ok(status);
        }
        let reader = Arc::clone(&self.reader);
        let uri = self.uri(location);
        let status = tokio::task::spawn_blocking(move || reader.status(&uri))
            .await?
            .map_err(read_error)?;
        self.statuses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(location.clone(), status);
        Ok(status)
    }

    async fn read(
        &self,
        location: &Path,
        file_length: Option<u64>,
        range: Range<u64>,
    ) -> Result<Bytes> {
        let length = usize::try_from(range.end - range.start).map_err(|e| Error::Generic {
            store: STORE,
            source: Box::new(e),
        })?;
        let reader = Arc::clone(&self.reader);
        let uri = self.uri(location);
        // The read blocks on I/O inside the JVM, so it runs off the async workers.
        tokio::task::spawn_blocking(move || {
            let mut buffer = vec![0u8; length];
            reader.read(&uri, file_length, range.start, &mut buffer)?;
            Ok(Bytes::from(buffer))
        })
        .await?
        .map_err(read_error)
    }

    fn not_implemented<T>(operation: &str) -> Result<T> {
        Err(Error::NotImplemented {
            operation: operation.to_string(),
            implementer: "JvmObjectStore".to_string(),
        })
    }
}

fn read_error(error: datafusion::error::DataFusionError) -> Error {
    match error {
        // The reader reports a missing file as the object store's own error.
        datafusion::error::DataFusionError::ObjectStore(error) => *error,
        error => Error::Generic {
            store: STORE,
            source: Box::new(error),
        },
    }
}

impl Debug for JvmObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("JvmObjectStore")
            .field("store", &self.display)
            .finish_non_exhaustive()
    }
}

impl Display for JvmObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "JvmObjectStore({})", self.display)
    }
}

#[async_trait]
impl ObjectStore for JvmObjectStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> Result<PutResult> {
        Self::not_implemented("put_opts")
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Self::not_implemented("put_multipart_opts")
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_modified_since.is_some()
            || options.if_unmodified_since.is_some()
            || options.version.is_some()
        {
            return Self::not_implemented("get_opts with a precondition or version");
        }
        // A file whose length the scan supplied costs no status call: neither here nor when the
        // JVM opens it. Its modification time is then unknown and reported as the epoch; the
        // Parquet reader takes a file's metadata from the scan, not from this result.
        let known_length = self.files.get(location).map(|file| file.length);
        let (length, last_modified) = match known_length {
            Some(length) => (length, DateTime::<Utc>::default()),
            None => {
                let status = self.status(location).await?;
                let modified = DateTime::<Utc>::from_timestamp_millis(status.modification_time_ms)
                    .unwrap_or_default();
                (status.length, modified)
            }
        };
        let meta = ObjectMeta {
            location: location.clone(),
            last_modified,
            size: length,
            e_tag: None,
            version: None,
        };
        let range = match &options.range {
            Some(range) => range.as_range(length).map_err(|e| Error::Generic {
                store: STORE,
                source: Box::new(e),
            })?,
            None => 0..length,
        };
        let bytes = if options.head || range.is_empty() {
            Bytes::new()
        } else {
            self.read(location, Some(length), range.clone()).await?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Attributes::default(),
            extensions: Default::default(),
        })
    }

    /// Fetches `ranges` as the default does, coalescing neighbours into one read each, after
    /// checking them against the file's length. A read past the end is clamped, and slicing a
    /// clamped read for a range that lies beyond it would panic.
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let length = self.length(location).await?;
        if let Some(range) = ranges
            .iter()
            .find(|range| range.start > range.end || range.end > length)
        {
            return Err(Error::Generic {
                store: STORE,
                source: format!(
                    "Range {}..{} is outside of {location}, which is {length} bytes long",
                    range.start, range.end
                )
                .into(),
            });
        }
        coalesce_ranges(
            ranges,
            |range| self.read(location, Some(length), range),
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(
        &self,
        _locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Self::not_implemented("delete_stream") }).boxed()
    }

    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Self::not_implemented("list") }).boxed()
    }

    async fn list_with_delimiter(&self, _prefix: Option<&Path>) -> Result<ListResult> {
        Self::not_implemented("list_with_delimiter")
    }

    async fn copy_opts(&self, _from: &Path, _to: &Path, _options: CopyOptions) -> Result<()> {
        Self::not_implemented("copy_opts")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::{DataFusionError, Result as DataFusionResult};
    use object_store::{GetRange, ObjectStoreExt};
    use std::sync::atomic::AtomicUsize;

    /// Serves files held in memory, by URI, and counts the calls it gets.
    #[derive(Default)]
    struct MemoryReader {
        files: HashMap<String, Vec<u8>>,
        status_calls: AtomicUsize,
        read_calls: AtomicUsize,
    }

    impl RangeReader for MemoryReader {
        fn status(&self, path: &str) -> DataFusionResult<FileStatus> {
            self.status_calls.fetch_add(1, Ordering::SeqCst);
            let file = self.files.get(path).ok_or_else(|| missing(path))?;
            Ok(FileStatus {
                length: file.len() as u64,
                modification_time_ms: 1_700_000_000_000,
            })
        }

        fn read(
            &self,
            path: &str,
            file_length: Option<u64>,
            offset: u64,
            buffer: &mut [u8],
        ) -> DataFusionResult<()> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            assert!(
                file_length.is_some(),
                "a read always knows the file's length"
            );
            let file = self.files.get(path).ok_or_else(|| missing(path))?;
            let start = offset as usize;
            buffer.copy_from_slice(&file[start..start + buffer.len()]);
            Ok(())
        }
    }

    /// What the JVM reader returns for a `FileNotFoundException`.
    fn missing(path: &str) -> DataFusionError {
        DataFusionError::ObjectStore(Box::new(Error::NotFound {
            path: path.to_string(),
            source: format!("no file {path}").into(),
        }))
    }

    fn store(url: &str, files: &[(&str, &[u8])]) -> (JvmObjectStore, Arc<MemoryReader>) {
        let reader = Arc::new(MemoryReader {
            files: files
                .iter()
                .map(|(path, bytes)| (path.to_string(), bytes.to_vec()))
                .collect(),
            ..Default::default()
        });
        let store = JvmObjectStore::try_new(
            &Url::parse(url).unwrap(),
            Arc::clone(&reader) as Arc<dyn RangeReader>,
            HashMap::new(),
        )
        .unwrap();
        (store, reader)
    }

    #[tokio::test]
    async fn reads_ranges_through_the_reader_with_the_uri_as_written() {
        let (store, reader) = store(
            "gs://bucket/ignored",
            &[("gs://bucket/dir%20a/part=1/f.parquet", b"0123456789")],
        );
        let location = Path::from_url_path("/dir%20a/part=1/f.parquet").unwrap();

        assert_eq!(
            store.get_range(&location, 2..5).await.unwrap().as_ref(),
            b"234"
        );
        let ranges = store.get_ranges(&location, &[0..2, 8..10]).await.unwrap();
        assert_eq!(ranges[0].as_ref(), b"01");
        assert_eq!(ranges[1].as_ref(), b"89");
        let suffix = GetOptions::new().with_range(Some(GetRange::Suffix(3)));
        let tail = store.get_opts(&location, suffix).await.unwrap();
        assert_eq!(tail.range, 7..10);
        assert_eq!(tail.bytes().await.unwrap().as_ref(), b"789");
        assert_eq!(
            store.get(&location).await.unwrap().bytes().await.unwrap(),
            Bytes::from_static(b"0123456789")
        );

        let meta = store.head(&location).await.unwrap();
        assert_eq!(meta.size, 10);
        assert_eq!(meta.last_modified.timestamp_millis(), 1_700_000_000_000);
        // The status is asked for once per file; a head reads no bytes.
        assert_eq!(reader.status_calls.load(Ordering::SeqCst), 1);
        assert!(reader.read_calls.load(Ordering::SeqCst) >= 3);
    }

    /// Hadoop reads the whole authority, so the reader gets it as written, for every scheme.
    /// Only the names this store is shown and registered under leave the password out.
    #[tokio::test]
    async fn keeps_the_user_info_of_every_scheme() {
        for (scan_url, file) in [
            (
                "abfss://container:secret@account.dfs.core.windows.net/x",
                "abfss://container:secret@account.dfs.core.windows.net/t/f.parquet",
            ),
            (
                "wasbs://container@account.blob.core.windows.net/x",
                "wasbs://container@account.blob.core.windows.net/t/f.parquet",
            ),
        ] {
            let (store, _) = store(scan_url, &[(file, b"abc")]);
            let location = Path::from("t/f.parquet");
            assert_eq!(
                store.get_range(&location, 0..3).await.unwrap().as_ref(),
                b"abc",
                "{scan_url}"
            );
            assert!(!store.to_string().contains("secret"));
            assert!(!store.registration_url().as_str().contains("secret"));
        }

        // Two containers of one account are two stores: a file of one is not found in the other.
        let (other, _) = store(
            "wasbs://other@account.blob.core.windows.net/x",
            &[(
                "wasbs://container@account.blob.core.windows.net/t/f.parquet",
                b"abc",
            )],
        );
        let error = other
            .get_range(&Path::from("t/f.parquet"), 0..3)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("wasbs://other@account.blob.core.windows.net/t/f.parquet"),
            "{error}"
        );
    }

    /// A file the scan lists is opened under the URI Spark wrote for it, whatever its encoding.
    #[tokio::test]
    async fn a_listed_file_is_read_under_the_uri_the_scan_wrote() {
        let written = "gs://user%40corp@bucket/t/a%20b/%5Bx%5D.parquet";
        let url = Url::parse(written).unwrap();
        let location = Path::from_url_path(url.path()).unwrap();
        let reader = Arc::new(MemoryReader {
            files: HashMap::from([(written.to_string(), b"abc".to_vec())]),
            ..Default::default()
        });
        let store = JvmObjectStore::try_new(
            &url,
            Arc::clone(&reader) as Arc<dyn RangeReader>,
            HashMap::from([(
                location.clone(),
                ScanFile {
                    uri: written.to_string(),
                    length: 3,
                },
            )]),
        )
        .unwrap();
        assert_eq!(
            store.get_range(&location, 0..3).await.unwrap().as_ref(),
            b"abc"
        );
    }

    /// A range the file does not hold is an error, also when it is fetched with one it does.
    #[tokio::test]
    #[allow(clippy::single_range_in_vec_init)]
    async fn ranges_outside_the_file_fail_without_a_read() {
        let (store, reader) = store("gs://bucket/x", &[("gs://bucket/f.parquet", b"0123456789")]);
        let location = Path::from("f.parquet");
        for ranges in [vec![8..10, 12..14], vec![0..2, 9..11], vec![20..30]] {
            let error = store.get_ranges(&location, &ranges).await.unwrap_err();
            assert!(error.to_string().contains("is outside of"), "{error}");
        }
        assert_eq!(reader.read_calls.load(Ordering::SeqCst), 0);
        let whole = store.get_ranges(&location, &[0..2, 8..10]).await.unwrap();
        assert_eq!(whole[1].as_ref(), b"89");
    }

    /// The scan lists its files with their lengths, so reading one asks for no status.
    #[tokio::test]
    async fn a_file_of_known_length_is_read_without_a_status_call() {
        let file = "gs://bucket/t/f.parquet";
        let reader = Arc::new(MemoryReader {
            files: HashMap::from([(file.to_string(), b"0123456789".to_vec())]),
            ..Default::default()
        });
        let location = Path::from("t/f.parquet");
        let store = JvmObjectStore::try_new(
            &Url::parse(file).unwrap(),
            Arc::clone(&reader) as Arc<dyn RangeReader>,
            HashMap::from([(
                location.clone(),
                ScanFile {
                    uri: file.to_string(),
                    length: 10,
                },
            )]),
        )
        .unwrap();

        assert_eq!(
            store.get_range(&location, 2..5).await.unwrap().as_ref(),
            b"234"
        );
        let suffix = GetOptions::new().with_range(Some(GetRange::Suffix(3)));
        let tail = store.get_opts(&location, suffix).await.unwrap();
        assert_eq!(tail.meta.size, 10);
        assert_eq!(tail.bytes().await.unwrap().as_ref(), b"789");
        assert_eq!(reader.status_calls.load(Ordering::SeqCst), 0);
        assert_eq!(reader.read_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn stores_of_one_authority_register_under_different_urls() {
        let (first, _) = store("hdfs://namenode:8020/a", &[]);
        let (second, _) = store("hdfs://namenode:8020/a", &[]);
        assert_ne!(
            first.registration_url().as_str(),
            second.registration_url().as_str()
        );
        let url: &Url = first.registration_url().as_ref();
        assert!(url.scheme().starts_with("hdfs+comet-"));
        assert!(url.scheme().ends_with("-jvm"));
        assert_eq!(url.host_str(), Some("namenode"));
        assert_eq!(url.port(), Some(8020));
    }

    /// Two scans of one authority, each with its own reader: neither is served from the
    /// process-wide cache, each is registered under its own URL, and a store built after another
    /// was dropped does not get the dropped one's reader.
    #[tokio::test]
    async fn every_scan_gets_its_own_store_and_reader() {
        use crate::parquet::parquet_support::{object_store_cache, prepare_scan_object_store};
        use datafusion::execution::runtime_env::RuntimeEnv;

        let options = HashMap::from([(COMET_JVM_SCHEMES_KEY.to_string(), "hdfs".to_string())]);
        let file = "hdfs://jvm-isolation:8020/t/f.parquet";
        let runtime_env = Arc::new(RuntimeEnv::default());
        let reader = |bytes: &'static [u8]| -> Arc<dyn RangeReader> {
            Arc::new(MemoryReader {
                files: HashMap::from([(file.to_string(), bytes.to_vec())]),
                ..Default::default()
            })
        };
        let read = |reader: Arc<dyn RangeReader>| {
            let runtime_env = Arc::clone(&runtime_env);
            let options = options.clone();
            async move {
                let (url, path, _) = prepare_scan_object_store(
                    Arc::clone(&runtime_env),
                    file.to_string(),
                    &options,
                    Some(&reader),
                    &[],
                )
                .unwrap();
                let store = runtime_env.object_store(&url).unwrap();
                let bytes = store.get_range(&path, 0..5).await.unwrap();
                (url, bytes)
            }
        };

        let (first, second) = tokio::join!(read(reader(b"first")), read(reader(b"other")));
        assert_ne!(first.0.as_str(), second.0.as_str());
        assert_eq!(first.1.as_ref(), b"first");
        assert_eq!(second.1.as_ref(), b"other");

        // A later attempt reads through its own reader, not one an earlier attempt registered.
        let (retry_url, retry) = read(reader(b"retry")).await;
        assert_eq!(retry.as_ref(), b"retry");
        assert_ne!(retry_url.as_str(), first.0.as_str());

        let cached = object_store_cache()
            .read()
            .unwrap()
            .keys()
            .any(|(key, _, _)| key.contains("jvm-isolation"));
        assert!(!cached, "a JVM store must not enter the process-wide cache");
    }

    #[test]
    fn a_listed_scheme_needs_a_reader_and_an_unlisted_one_ignores_it() {
        use crate::parquet::parquet_support::{jvm_scan_url, prepare_scan_object_store};
        use datafusion::execution::runtime_env::RuntimeEnv;

        let options =
            HashMap::from([(COMET_JVM_SCHEMES_KEY.to_string(), " GS ,abfss".to_string())]);
        let error = prepare_scan_object_store(
            Arc::new(RuntimeEnv::default()),
            "gs://bucket/t/f.parquet".to_string(),
            &options,
            None,
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("fs.comet.jvm.schemes"), "{error}");

        assert!(jvm_scan_url("gs://bucket/f", &options).unwrap().is_some());
        assert!(jvm_scan_url("file:///tmp/f", &options).unwrap().is_none());
        assert!(jvm_scan_url("gs://bucket/f", &HashMap::new())
            .unwrap()
            .is_none());

        // An unlisted scheme resolves as it does without the list.
        let (url, _, _) = prepare_scan_object_store(
            Arc::new(RuntimeEnv::default()),
            "file:///tmp/f.parquet".to_string(),
            &options,
            None,
            &[],
        )
        .unwrap();
        assert_eq!(url.as_str(), "file:///");
    }

    #[tokio::test]
    async fn fails_reads_the_reader_fails_and_everything_that_is_not_a_read() {
        let (store, _) = store("gs://bucket/x", &[]);
        let location = Path::from("missing.parquet");
        // A missing file is the object store's NotFound, which Spark reports as a missing file.
        let error = store.get_range(&location, 0..1).await.unwrap_err();
        assert!(
            matches!(&error, Error::NotFound { path, .. } if path == "gs://bucket/missing.parquet"),
            "{error}"
        );

        let put = store.put(&location, PutPayload::from_static(b"x")).await;
        assert!(matches!(put, Err(Error::NotImplemented { .. })));
        let listed = store.list(None).next().await.unwrap();
        assert!(matches!(listed, Err(Error::NotImplemented { .. })));
        let conditional = GetOptions::new().with_if_match(Some("etag"));
        assert!(matches!(
            store.get_opts(&location, conditional).await,
            Err(Error::NotImplemented { .. })
        ));
    }
}
