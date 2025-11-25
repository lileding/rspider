// Actix-based modules
pub mod messages;
pub mod saver;
pub mod crawler;
pub mod extractor;
pub mod linker;
pub mod selector;

// Shared modules
pub mod config;
pub mod error;
pub mod linkdb;
pub mod pagedb;

// Re-exports
pub use config::Config;
pub use error::{Error, Result};
pub use linkdb::LinkDb;
pub use pagedb::PageDb;