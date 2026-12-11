#[path = "storage.module.rs"]
mod storage_module;
#[path = "storage.service.rs"]
mod storage_service;
pub use object_store;
pub use storage_module::StorageModule;
pub use storage_service::{Disk, Storage, StorageError};
