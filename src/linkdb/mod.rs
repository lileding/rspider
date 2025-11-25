use crate::error::Result;
use crate::saver::Link;
use async_trait::async_trait;
use std::sync::Arc;

mod sqlite;

#[async_trait]
pub trait LinkDb: Send + Sync {
    async fn save_link(&self, link: &Link) -> Result<()>;
    async fn save_links(&self, links: Vec<Link>) -> Result<()>;
    async fn get_all_links(&self) -> Result<Vec<String>>;
    async fn get_all_links_with_info(&self) -> Result<Vec<Link>>;
    async fn get_uncrawled_links(&self, cooldown_seconds: u64) -> Result<Vec<String>>;
    async fn exists(&self, url: &str) -> Result<bool>;
    async fn get_statistics(&self) -> Result<(usize, usize)>;
}

pub fn new(backend: &str, path: &str) -> Result<Arc<dyn LinkDb>> {
    match backend {
        "sqlite" => Ok(Arc::new(sqlite::SqliteLinkDb::new(path)?)),
        _ => Err(crate::error::Error::Config(format!(
            "Unknown storage backend: {}", backend
        ))),
    }
}
