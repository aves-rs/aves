//! Generic typed-section configuration persistence.

mod actor;
mod domain;
mod handle;
mod messages;
mod types;

pub use domain::{BootDirectories, ConfigDomain, ConfigRegistrationSudoService};
pub use messages::{
    ConfigBroadcast, ConfigRequest, ConfigRequestPayload, ConfigResponse, GetConfigSectionInput, RegisterSectionInput,
    SaveConfigSectionInput, SealRegistrationInput, config_operation_descriptors_with_root_error,
    config_specta_operations, dispatch_get_config_section, dispatch_save_config_section,
};
pub use types::{ConfigError, SectionRegistration};
