use crate::{FileStorageService, Storage};
use nest_core::{
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
};
use std::sync::Arc;

#[derive(Default)]
pub struct StorageModule;

impl StorageModule {
    /// Register the template-compatible file service without replacing the named-disk API.
    pub fn for_file_service(storage: FileStorageService) -> ModuleDefinition {
        let mut module = ModuleMetadata::new::<Self>("StorageModule");
        let token = InjectionToken::of::<FileStorageService>();
        module.providers.push(NativeProvider::value(
            token.clone(),
            "FileStorageService",
            Arc::new(storage),
        ));
        module.exports.push(token);
        ModuleDefinition::dynamic_module(module)
    }

    pub fn for_root(storage: Storage) -> ModuleDefinition {
        let mut module = ModuleMetadata::new::<Self>("StorageModule");
        let token = InjectionToken::of::<Storage>();
        module.providers.push(NativeProvider::value(
            token.clone(),
            "Storage",
            Arc::new(storage),
        ));
        module.exports.push(token);
        ModuleDefinition::dynamic_module(module)
    }
}
