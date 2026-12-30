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
use crate::{check_exception, errors::CometError, JVMClasses};
use datafusion::common::{DataFusionError, Result};
use jni::objects::{Global, JMethodID, JObject, JValue};
use jni::signature::{Primitive, ReturnType};
use jni::Env;

/// Reads byte ranges of one scan's files through a JVM
/// `org.apache.comet.objectstore.JvmRangeReader`, from any native thread.
pub struct JavaRangeReader {
    reader: Global<JObject<'static>>,
    read_method: JMethodID,
}

impl JavaRangeReader {
    /// A `ByteBuffer` cannot hold more than `i32::MAX` bytes.
    const MAX_READ_SIZE: usize = 1 << 30;

    pub fn try_new(env: &mut Env<'_>, reader: &JObject<'_>) -> Result<Self> {
        let class = env.get_object_class(reader).map_err(CometError::from)?;
        let read_method = env
            .get_method_id(
                &class,
                jni::jni_str!("read"),
                jni::jni_sig!("(Ljava/lang/String;JJLjava/nio/ByteBuffer;)V"),
            )
            .map_err(CometError::from)?;
        Ok(Self {
            reader: env.new_global_ref(reader).map_err(CometError::from)?,
            read_method,
        })
    }

    /// Fills `buffer` from `offset` of the file at `uri`. Blocks on I/O.
    pub fn read(&self, uri: &str, file_length: u64, offset: u64, buffer: &mut [u8]) -> Result<()> {
        let mut offset = offset as i64;
        for chunk in buffer.chunks_mut(Self::MAX_READ_SIZE) {
            JVMClasses::with_env(|env| -> Result<()> {
                let path = env.new_string(uri).map_err(CometError::from)?;
                // SAFETY: `chunk` outlives the call, and the JVM side does not keep the buffer.
                let target = unsafe { env.new_direct_byte_buffer(chunk.as_mut_ptr(), chunk.len()) }
                    .map_err(CometError::from)?;
                // SAFETY: `read_method` was resolved against the reader's class, which the global
                // reference keeps alive, with this argument list and return type.
                let result = unsafe {
                    env.call_method_unchecked(
                        self.reader.as_obj(),
                        self.read_method,
                        ReturnType::Primitive(Primitive::Void),
                        &[
                            JValue::Object(&path).as_jni(),
                            JValue::Long(file_length as i64).as_jni(),
                            JValue::Long(offset).as_jni(),
                            JValue::Object(&target).as_jni(),
                        ],
                    )
                };
                match check_exception(env)? {
                    // Spark reports a missing file by the object store's own error.
                    Some(CometError::JavaException {
                        class,
                        msg,
                        throwable,
                    }) if class == "java.io.FileNotFoundException" => {
                        let source = CometError::JavaException {
                            class,
                            msg,
                            throwable,
                        };
                        Err(DataFusionError::ObjectStore(Box::new(
                            datafusion::object_store::Error::NotFound {
                                path: uri.to_string(),
                                source: Box::new(source),
                            },
                        )))
                    }
                    Some(exception) => Err(exception.into()),
                    None => result.map(|_| ()).map_err(|e| CometError::from(e).into()),
                }
            })?;
            offset += chunk.len() as i64;
        }
        Ok(())
    }
}
