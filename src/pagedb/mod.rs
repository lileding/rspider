use crate::error::Result;
use crate::messages::{PageView, PageStruct, PageContent};
use async_trait::async_trait;
use std::sync::Arc;

mod sqlite;

#[async_trait]
pub trait PageDb: Send + Sync {
    async fn save_page_view(&self, page_view: &PageView) -> Result<()>;
    async fn update_page_fields(&self, page_struct: &PageStruct) -> Result<()>;
    async fn get_page_content(&self, url: &str) -> Result<Option<PageContent>>;
    async fn list_all_urls(&self) -> Result<Vec<String>>;
    async fn list_all_pages_with_info(&self) -> Result<Vec<(String, u16, i64, Option<i64>)>>;
    async fn list_successful_urls(&self) -> Result<Vec<String>>;
    async fn list_pages_needing_extraction(&self, limit: usize) -> Result<Vec<String>>;
    async fn get_statistics(&self) -> Result<(usize, usize)>;
    async fn list_pages_matching_regex(&self, regex_pattern: &str) -> Result<Vec<String>>;
}

pub fn new(backend: &str, path: &str) -> Result<Arc<dyn PageDb>> {
    match backend {
        "sqlite" => Ok(Arc::new(sqlite::SqlitePageDb::new(path)?)),
        _ => Err(crate::error::Error::Config(format!(
            "Unknown storage backend: {}", backend
        ))),
    }
}
