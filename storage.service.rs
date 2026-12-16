use bytes::Bytes;
use object_store::{
    ObjectStore, aws::AmazonS3Builder, local::LocalFileSystem, memory::InMemory, path::Path,
    signer::Signer,
};
use std::{collections::BTreeMap, ops::Range, path::Path as FilePath, sync::Arc, time::Duration};

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("invalid, unknown or duplicate disk")]
    Disk,
    #[error("invalid object path")]
    Path,
    #[error("this disk cannot sign object URLs")]
    Signer,
    #[error("declared content length does not match the body")]
    Length,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[cfg(feature = "aws-sdk")]
    #[error("S3 request failed")]
    S3(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    Backend(#[from] object_store::Error),
}

#[derive(Clone)]
pub struct Disk {
    store: Arc<dyn ObjectStore>,
    signer: Option<Arc<dyn Signer>>,
}

impl Disk {
    pub fn with_store(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            signer: None,
        }
    }

    pub fn memory() -> Self {
        Self::with_store(Arc::new(InMemory::new()))
    }

    pub fn local(path: impl AsRef<FilePath>) -> Result<Self, StorageError> {
        Ok(Self::with_store(Arc::new(
            LocalFileSystem::new_with_prefix(path)?,
        )))
    }

    pub fn s3(builder: AmazonS3Builder) -> Result<Self, StorageError> {
        let store = Arc::new(builder.build()?);
        Ok(Self {
            store: store.clone(),
            signer: Some(store),
        })
    }

    pub async fn put(
        &self,
        key: &str,
        value: Bytes,
    ) -> Result<object_store::PutResult, StorageError> {
        Ok(self.store.put(&key_path(key)?, value.into()).await?)
    }

    pub async fn head(&self, key: &str) -> Result<object_store::ObjectMeta, StorageError> {
        Ok(self.store.head(&key_path(key)?).await?)
    }

    /// The returned body supports chunked reads and may also be collected by the caller.
    pub async fn get(&self, key: &str) -> Result<object_store::GetResult, StorageError> {
        Ok(self.store.get(&key_path(key)?).await?)
    }

    pub async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes, StorageError> {
        Ok(self.store.get_range(&key_path(key)?, range).await?)
    }

    /// Stream parts through the object store's multipart writer.
    pub async fn begin_upload(
        &self,
        key: &str,
    ) -> Result<object_store::WriteMultipart, StorageError> {
        Ok(object_store::WriteMultipart::new(
            self.store.put_multipart(&key_path(key)?).await?,
        ))
    }

    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        Ok(self.store.delete(&key_path(key)?).await?)
    }

    pub async fn signed_get(&self, key: &str, duration: Duration) -> Result<String, StorageError> {
        let signer = self.signer.as_ref().ok_or(StorageError::Signer)?;
        Ok(signer
            .signed_url(
                "GET".parse().expect("GET method"),
                &key_path(key)?,
                duration,
            )
            .await?
            .to_string())
    }
}

fn key_path(path: &str) -> Result<Path, StorageError> {
    if path.is_empty() || path.starts_with('/') || path.ends_with('/') {
        return Err(StorageError::Path);
    }
    Path::parse(path).map_err(|_| StorageError::Path)
}

pub struct Storage {
    disks: BTreeMap<String, Disk>,
    default: String,
}

impl Storage {
    pub fn new(
        default: impl Into<String>,
        disks: impl IntoIterator<Item = (String, Disk)>,
    ) -> Result<Self, StorageError> {
        let default = default.into();
        let mut registry = BTreeMap::new();
        for (name, disk) in disks {
            if name.is_empty() || registry.insert(name, disk).is_some() {
                return Err(StorageError::Disk);
            }
        }
        if !registry.contains_key(&default) {
            return Err(StorageError::Disk);
        }
        Ok(Self {
            disks: registry,
            default,
        })
    }

    pub fn disk(&self, name: Option<&str>) -> Result<&Disk, StorageError> {
        self.disks
            .get(name.unwrap_or(&self.default))
            .ok_or(StorageError::Disk)
    }
}
