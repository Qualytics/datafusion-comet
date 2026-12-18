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

use std::fmt::{self, Debug, Formatter};

use crate::bindings::objects::{Global, JLongArray, JMethodID, JObject, JValue};
use crate::bindings::signature::{Primitive, ReturnType};
use crate::bindings::Env;
use crate::{check_exception, errors::CometError, JVMClasses};
use datafusion::common::{DataFusionError, Result};

/// The length and modification time of a file, as its file system reports them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStatus {
    /// Length in bytes.
    pub length: u64,
    /// Modification time in milliseconds since the Unix epoch.
    pub modification_time_ms: i64,
}

/// Reads byte ranges of the files of one scan.
///
/// A reader belongs to one scan of one task: it carries that scan's configuration and that task's
/// identity, and its owner closes it when the task ends. Calls block on I/O and may overlap, so
/// callers run them off the async workers.
pub trait RangeReader: Send + Sync {
    /// The status of the file at `path`, a complete URI as the scan was given it.
    fn status(&self, path: &str) -> Result<FileStatus>;

    /// Fills `buffer` with the bytes of the file at `path` that start at `offset`. Fails when the
    /// file ends before `buffer` is full. `file_length` is the length of the file when the caller
    /// already knows it, which lets the reader open the file without asking for its status.
    fn read(
        &self,
        path: &str,
        file_length: Option<u64>,
        offset: u64,
        buffer: &mut [u8],
    ) -> Result<()>;
}

impl Debug for dyn RangeReader {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("RangeReader").finish_non_exhaustive()
    }
}

/// The error of a failed upcall for `path`. A Java `FileNotFoundException` becomes the object
/// store's `NotFound`, which is reported to Spark as a missing file; every other exception keeps
/// its throwable.
fn upcall_error(path: &str, exception: CometError) -> DataFusionError {
    match &exception {
        CometError::JavaException { class, .. } if class == "java.io.FileNotFoundException" => {
            DataFusionError::ObjectStore(Box::new(datafusion::object_store::Error::NotFound {
                path: path.to_string(),
                source: Box::new(exception),
            }))
        }
        _ => exception.into(),
    }
}

/// Reads through a JVM `org.apache.comet.objectstore.JvmRangeReader` from any native thread.
///
/// A read hands the JVM a direct `ByteBuffer` over the caller's buffer, so the bytes land in
/// native memory without passing through a Java array. The global reference keeps the Java
/// object and its class alive for as long as the cached method IDs are used.
pub struct JavaRangeReader {
    reader: Global<JObject<'static>>,
    status_method: JMethodID,
    read_method: JMethodID,
}

impl JavaRangeReader {
    /// The most bytes one upcall reads: a `ByteBuffer` cannot hold more than `i32::MAX`.
    const MAX_READ_SIZE: usize = 1 << 30;

    /// Captures `reader` while running on an attached JVM thread.
    pub fn try_new(env: &mut Env<'_>, reader: &JObject<'_>) -> Result<Self> {
        if reader.is_null() {
            return Err(DataFusionError::Execution(
                "The range reader of a native scan must not be null".to_string(),
            ));
        }
        let class = env.get_object_class(reader).map_err(CometError::from)?;
        let status_method = env
            .get_method_id(
                &class,
                crate::bindings::jni_str!("status"),
                crate::bindings::jni_sig!("(Ljava/lang/String;)[J"),
            )
            .map_err(CometError::from)?;
        let read_method = env
            .get_method_id(
                &class,
                crate::bindings::jni_str!("read"),
                crate::bindings::jni_sig!("(Ljava/lang/String;JJLjava/nio/ByteBuffer;)V"),
            )
            .map_err(CometError::from)?;
        Ok(Self {
            reader: env.new_global_ref(reader).map_err(CometError::from)?,
            status_method,
            read_method,
        })
    }
}

impl RangeReader for JavaRangeReader {
    fn status(&self, path: &str) -> Result<FileStatus> {
        let path_str = path;
        JVMClasses::with_env(|env| {
            let path = env.new_string(path).map_err(CometError::from)?;
            // SAFETY: `status_method` was resolved against the reader's class with this exact
            // argument list and return type. The global reference keeps that class alive.
            let result = unsafe {
                env.call_method_unchecked(
                    self.reader.as_obj(),
                    self.status_method,
                    ReturnType::Array,
                    &[JValue::Object(&path).as_jni()],
                )
            };
            // Inspect the pending exception before consuming the JNI result, so that its
            // throwable survives the DataFusion error boundary.
            if let Some(exception) = check_exception(env)? {
                return Err(upcall_error(path_str, exception));
            }
            let array = result
                .and_then(|value| value.l())
                .map_err(CometError::from)?;
            // SAFETY: the method returns a `long[]`.
            let array = unsafe { JLongArray::from_raw(env, array.into_raw()) };
            let mut values = [0i64; 2];
            array
                .get_region(env, 0, &mut values)
                .map_err(CometError::from)?;
            let length = u64::try_from(values[0]).map_err(|_| {
                DataFusionError::Execution(format!(
                    "The range reader reported a negative file length ({})",
                    values[0]
                ))
            })?;
            Ok(FileStatus {
                length,
                modification_time_ms: values[1],
            })
        })
    }

    fn read(
        &self,
        path: &str,
        file_length: Option<u64>,
        offset: u64,
        buffer: &mut [u8],
    ) -> Result<()> {
        // The JVM side takes a negative length as unknown.
        let file_length = file_length
            .and_then(|length| i64::try_from(length).ok())
            .unwrap_or(-1);
        let mut offset = i64::try_from(offset).map_err(|_| {
            DataFusionError::Execution(format!("Read offset {offset} exceeds the JVM's range"))
        })?;
        let path_str = path;
        for chunk in buffer.chunks_mut(Self::MAX_READ_SIZE) {
            JVMClasses::with_env(|env| {
                let path = env.new_string(path).map_err(CometError::from)?;
                // SAFETY: `chunk` outlives the call, and the JVM side does not keep the buffer
                // after `read` returns. The local reference is freed with this frame.
                let target = unsafe { env.new_direct_byte_buffer(chunk.as_mut_ptr(), chunk.len()) }
                    .map_err(CometError::from)?;
                // SAFETY: `read_method` was resolved against the reader's class with this exact
                // argument list and void return type.
                let result = unsafe {
                    env.call_method_unchecked(
                        self.reader.as_obj(),
                        self.read_method,
                        ReturnType::Primitive(Primitive::Void),
                        &[
                            JValue::Object(&path).as_jni(),
                            JValue::Long(file_length).as_jni(),
                            JValue::Long(offset).as_jni(),
                            JValue::Object(&target).as_jni(),
                        ],
                    )
                };
                if let Some(exception) = check_exception(env)? {
                    return Err(upcall_error(path_str, exception));
                }
                result.map_err(CometError::from)?;
                Ok(())
            })?;
            // Lossless: a chunk is at most MAX_READ_SIZE bytes.
            offset += chunk.len() as i64;
        }
        Ok(())
    }
}
