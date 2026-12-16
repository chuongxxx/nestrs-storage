//! The framework-neutral Local/S3 file-storage contract for Nest-style modules.
use crate::{Disk, StorageError};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use object_store::path::Path;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use std::{io, path::Path as FilePath, pin::Pin};
use tokio::io::AsyncRead;
use tokio_util::io::StreamReader;

pub type StorageBody = Pin<Box<dyn AsyncRead + Send>>;

pub struct StorageDownload {
    pub body: StorageBody,
    pub content_length: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageAcl {
    Private,
    PublicRead,
}

pub struct StorageUploadInput {
    pub body: UploadBody,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub cache_control: Option<String>,
    pub acl: Option<StorageAcl>,
}

impl StorageUploadInput {
    pub fn buffer(bytes: impl Into<Bytes>) -> Self {
        Self {
            body: UploadBody::Buffer(bytes.into()),
            content_type: None,
            content_length: None,
            cache_control: None,
            acl: None,
        }
    }

    pub fn stream(body: StorageBody) -> Self {
        Self {
            body: UploadBody::Stream(body),
            ..Self::buffer(Bytes::new())
        }
    }
}

pub enum UploadBody {
    Buffer(Bytes),
    Stream(StorageBody),
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StorageSignedUrlOptions {
    pub expires_in_seconds: Option<u64>,
    pub content_type: Option<String>,
    pub content_disposition: Option<String>,
    pub filename: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageObjectInfo {
    pub content_length: u64,
    pub content_type: Option<String>,
    pub etag: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
}

#[derive(Clone)]
pub struct FileStorageService {
    backend: Backend,
    public_base_url: String,
}

#[derive(Clone)]
enum Backend {
    Local(Disk),
    #[cfg(feature = "aws-sdk")]
    S3 {
        client: aws_sdk_s3::Client,
        bucket: String,
    },
}

impl FileStorageService {
    /// Local disk storage. Only advertise this base if a separate static mount serves it.
    pub fn local(
        root: impl AsRef<FilePath>,
        public_base_url: impl Into<String>,
    ) -> Result<Self, StorageError> {
        std::fs::create_dir_all(root.as_ref())?;
        Ok(Self {
            backend: Backend::Local(Disk::local(root)?),
            public_base_url: public_base_url.into(),
        })
    }

    /// Use an already configured AWS SDK client (credentials, region and endpoint).
    ///
    /// The public URL base may be a CDN or the bucket's public endpoint; it is
    /// deliberately separate from the private API endpoint and does not grant access.
    #[cfg(feature = "aws-sdk")]
    pub fn s3(
        client: aws_sdk_s3::Client,
        bucket: impl Into<String>,
        public_base_url: impl Into<String>,
    ) -> Result<Self, StorageError> {
        let bucket = bucket.into();
        let public_base_url = public_base_url.into();
        if bucket.trim().is_empty() || public_base_url.trim().is_empty() {
            return Err(StorageError::Disk);
        }
        Ok(Self {
            backend: Backend::S3 { client, bucket },
            public_base_url,
        })
    }

    pub fn is_cloud(&self) -> bool {
        match &self.backend {
            Backend::Local(_) => false,
            #[cfg(feature = "aws-sdk")]
            Backend::S3 { .. } => true,
        }
    }

    pub async fn upload(&self, key: &str, input: StorageUploadInput) -> Result<(), StorageError> {
        let key = validated_key(key)?;
        match &self.backend {
            Backend::Local(disk) => match input.body {
                UploadBody::Buffer(bytes) => {
                    check_length(input.content_length, bytes.len() as u64)?;
                    disk.put(key, bytes).await?;
                }
                UploadBody::Stream(mut body) => {
                    use tokio::io::AsyncReadExt;
                    let mut first = vec![0; 64 * 1024];
                    let size = body.read(&mut first).await?;
                    if size == 0 {
                        check_length(input.content_length, 0)?;
                        disk.put(key, Bytes::new()).await?;
                        return Ok(());
                    }
                    let mut writer = disk.begin_upload(key).await?;
                    let result = async {
                        let mut total = size as u64;
                        writer.write(&first[..size]);
                        loop {
                            writer.wait_for_capacity(2).await?;
                            let size = body.read(&mut first).await?;
                            if size == 0 {
                                break;
                            }
                            total = total.checked_add(size as u64).ok_or(StorageError::Length)?;
                            if input.content_length.is_some_and(|length| total > length) {
                                return Err(StorageError::Length);
                            }
                            writer.write(&first[..size]);
                        }
                        check_length(input.content_length, total)
                    }
                    .await;
                    if let Err(error) = result {
                        writer.abort().await?;
                        return Err(error);
                    }
                    writer.finish().await?;
                }
            },
            #[cfg(feature = "aws-sdk")]
            Backend::S3 { client, bucket } => {
                use aws_sdk_s3::{primitives::ByteStream, types::ObjectCannedAcl};
                // The SDK retries file-backed bodies without collecting a stream into RAM.
                // A private temporary file is deleted on success or error.
                let mut temporary = None;
                let (body, length) = match input.body {
                    UploadBody::Buffer(bytes) => {
                        let length = bytes.len() as u64;
                        (ByteStream::from(bytes), length)
                    }
                    UploadBody::Stream(stream) => {
                        let temp = tempfile::NamedTempFile::new()?;
                        let input_file = temp.reopen()?;
                        let mut target = tokio::fs::File::from_std(input_file);
                        let length =
                            copy_with_length(stream, &mut target, input.content_length).await?;
                        use tokio::io::AsyncWriteExt;
                        target.flush().await?;
                        drop(target);
                        let body = ByteStream::from_path(temp.path()).await.map_err(s3_error)?;
                        temporary = Some(temp);
                        (body, length)
                    }
                };
                check_length(input.content_length, length)?;
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .set_acl(input.acl.map(|value| match value {
                        StorageAcl::Private => ObjectCannedAcl::Private,
                        StorageAcl::PublicRead => ObjectCannedAcl::PublicRead,
                    }))
                    .set_content_type(input.content_type)
                    .set_cache_control(input.cache_control)
                    .content_length(i64::try_from(length).map_err(|_| StorageError::Length)?)
                    .body(body)
                    .send()
                    .await
                    .map_err(s3_error)?;
                drop(temporary);
            }
        }
        Ok(())
    }

    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        let key = validated_key(key)?;
        match &self.backend {
            Backend::Local(disk) => match disk.delete(key).await {
                Err(StorageError::Backend(object_store::Error::NotFound { .. })) => Ok(()),
                result => result,
            },
            #[cfg(feature = "aws-sdk")]
            Backend::S3 { client, bucket } => {
                client
                    .delete_object()
                    .bucket(bucket)
                    .key(key)
                    .send()
                    .await
                    .map_err(s3_error)?;
                Ok(())
            }
        }
    }

    pub async fn exists(&self, key: &str) -> Result<bool, StorageError> {
        Ok(self.head(key).await?.is_some())
    }

    pub async fn head(&self, key: &str) -> Result<Option<StorageObjectInfo>, StorageError> {
        let key = validated_key(key)?;
        match &self.backend {
            Backend::Local(disk) => match disk.head(key).await {
                Ok(meta) => Ok(Some(StorageObjectInfo {
                    content_length: meta.size,
                    content_type: None,
                    etag: None,
                    last_modified: Some(meta.last_modified),
                })),
                Err(StorageError::Backend(object_store::Error::NotFound { .. })) => Ok(None),
                Err(error) => Err(error),
            },
            #[cfg(feature = "aws-sdk")]
            Backend::S3 { client, bucket } => {
                match client.head_object().bucket(bucket).key(key).send().await {
                    Ok(meta) => Ok(Some(StorageObjectInfo {
                        content_length: u64::try_from(meta.content_length().unwrap_or_default())
                            .map_err(|_| StorageError::Length)?,
                        content_type: meta.content_type().map(str::to_owned),
                        etag: meta.e_tag().map(str::to_owned),
                        last_modified: meta.last_modified().and_then(|value| {
                            DateTime::from_timestamp(value.secs(), value.subsec_nanos())
                        }),
                    })),
                    Err(error)
                        if error
                            .raw_response()
                            .is_some_and(|response| response.status().as_u16() == 404) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(s3_error(error)),
                }
            }
        }
    }

    pub async fn get_stream(&self, key: &str) -> Result<StorageBody, StorageError> {
        Ok(self.open(key).await?.body)
    }

    /// Open an object and obtain its response length from the same backend request.
    pub async fn open(&self, key: &str) -> Result<StorageDownload, StorageError> {
        let key = validated_key(key)?;
        match &self.backend {
            Backend::Local(disk) => {
                let result = disk.get(key).await?;
                let content_length = result.meta.size;
                let stream = result.into_stream().map_err(io::Error::other);
                Ok(StorageDownload {
                    body: Box::pin(StreamReader::new(stream)),
                    content_length: Some(content_length),
                })
            }
            #[cfg(feature = "aws-sdk")]
            Backend::S3 { client, bucket } => {
                let output = client
                    .get_object()
                    .bucket(bucket)
                    .key(key)
                    .send()
                    .await
                    .map_err(s3_error)?;
                let content_length = output
                    .content_length()
                    .and_then(|len| u64::try_from(len).ok());
                Ok(StorageDownload {
                    body: Box::pin(output.body.into_async_read()),
                    content_length,
                })
            }
        }
    }

    pub fn get_public_url(&self, key: &str) -> Result<String, StorageError> {
        let key = validated_key(key)?;
        let encoded = key
            .split('/')
            .map(|part| utf8_percent_encode(part, URL_SEGMENT).to_string())
            .collect::<Vec<_>>()
            .join("/");
        Ok(format!(
            "{}/{encoded}",
            self.public_base_url.trim_end_matches('/')
        ))
    }

    pub async fn get_signed_url(
        &self,
        key: &str,
        _options: StorageSignedUrlOptions,
    ) -> Result<Option<String>, StorageError> {
        let _key = validated_key(key)?;
        match &self.backend {
            Backend::Local(_) => Ok(None),
            #[cfg(feature = "aws-sdk")]
            Backend::S3 { client, bucket } => {
                use aws_sdk_s3::presigning::PresigningConfig;
                use std::time::Duration;
                let config = PresigningConfig::expires_in(Duration::from_secs(
                    _options.expires_in_seconds.unwrap_or(300),
                ))
                .map_err(s3_error)?;
                let signed = client
                    .get_object()
                    .bucket(bucket)
                    .key(_key)
                    .set_response_content_type(_options.content_type)
                    .set_response_content_disposition(
                        _options
                            .content_disposition
                            .or_else(|| _options.filename.as_deref().map(attachment)),
                    )
                    .presigned(config)
                    .await
                    .map_err(s3_error)?;
                Ok(Some(signed.uri().to_owned()))
            }
        }
    }
}

const URL_SEGMENT: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

fn validated_key(key: &str) -> Result<&str, StorageError> {
    if key.contains('\\')
        || key
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(StorageError::Path);
    }
    Path::parse(key).map_err(|_| StorageError::Path)?;
    Ok(key)
}

fn check_length(declared: Option<u64>, actual: u64) -> Result<(), StorageError> {
    if declared.is_some_and(|length| length != actual) {
        return Err(StorageError::Length);
    }
    Ok(())
}

#[cfg(feature = "aws-sdk")]
async fn copy_with_length(
    mut source: StorageBody,
    target: &mut tokio::fs::File,
    length: Option<u64>,
) -> Result<u64, StorageError> {
    use tokio::io::AsyncReadExt;
    let copied = match length.and_then(|value| value.checked_add(1)) {
        Some(maximum) => tokio::io::copy(&mut source.take(maximum), target).await?,
        None => tokio::io::copy(&mut source, target).await?,
    };
    check_length(length, copied)?;
    Ok(copied)
}

#[cfg(feature = "aws-sdk")]
fn attachment(name: &str) -> String {
    let ascii: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "_.-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!(
        "attachment; filename=\"{ascii}\"; filename*=UTF-8''{}",
        utf8_percent_encode(name, URL_SEGMENT)
    )
}

#[cfg(feature = "aws-sdk")]
fn s3_error(error: impl std::error::Error + Send + Sync + 'static) -> StorageError {
    StorageError::S3(Box::new(error))
}
