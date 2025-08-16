use crate::error::Result;
use crate::messages::{PageView, PageStruct, PageContent};
use rusqlite::{Connection, params};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tracing::debug;

pub struct PageDb {
    conn: Arc<Mutex<Connection>>,
}

impl PageDb {
    pub fn new(path: &str) -> Result<Self> {
        let db_path = format!("{}/pages.db", path);
        let conn = Connection::open(&db_path)?;
        
        // Enable WAL mode for concurrent reads
        conn.pragma_update(None, "journal_mode", "WAL")?;
        
        // Create pages table (content is nullable)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS pages (
                url_hash TEXT PRIMARY KEY,
                url TEXT NOT NULL UNIQUE,
                http_code INTEGER NOT NULL,
                content TEXT,
                last_crawled INTEGER NOT NULL,
                last_updated INTEGER
            )",
            [],
        )?;
        
        // Create fields table
        conn.execute(
            "CREATE TABLE IF NOT EXISTS fields (
                url TEXT NOT NULL,
                key TEXT NOT NULL,
                value TEXT NOT NULL,
                PRIMARY KEY (url, key),
                FOREIGN KEY (url) REFERENCES pages(url) ON DELETE CASCADE
            )",
            [],
        )?;
        
        // Create indexes
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_url ON pages(url)",
            [],
        )?;
        
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_fields_url ON fields(url)",
            [],
        )?;
        
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn url_to_key(url: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(url.as_bytes());
        hex::encode(hasher.finalize())
    }

    pub async fn save_page_view(&self, page_view: &PageView) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let key = Self::url_to_key(&page_view.url);
        
        conn.execute(
            "INSERT INTO pages (url_hash, url, http_code, content, last_crawled, last_updated)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(url_hash) DO UPDATE SET
                http_code = excluded.http_code,
                content = excluded.content,
                last_crawled = excluded.last_crawled",
            params![key, page_view.url, page_view.http_code, &page_view.content, page_view.last_crawled, page_view.last_updated],
        )?;
        
        debug!("Saved page view: {}", page_view.url);
        Ok(())
    }
    
    pub async fn update_page_fields(&self, page_struct: &PageStruct) -> Result<()> {
        let now = chrono::Utc::now().timestamp();

        let conn = self.conn.lock().unwrap();
        let tx = conn.unchecked_transaction()?;
       
        tx.execute(
            "UPDATE pages SET last_updated = ?1 WHERE url = ?2",
            params![now, page_struct.url])?;

        // Insert or update fields (upsert)
        for (key, value) in &page_struct.fields {
            tx.execute(
                "INSERT INTO fields (url, key, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(url, key) DO UPDATE SET value = excluded.value",
                params![&page_struct.url, key, value],
            )?;
        }
        
        tx.commit()?;
        debug!("Updated fields for: {}", page_struct.url);
        Ok(())
    }
    

    pub async fn get_page_content(&self, url: &str) -> Result<Option<PageContent>> {
        let conn = self.conn.lock().unwrap();
        let key = Self::url_to_key(url);
        
        // Get page data
        let page_result = conn.query_row(
            "SELECT url, http_code, content, last_crawled, last_updated 
             FROM pages WHERE url_hash = ?1",
            params![key],
            |row| {
                Ok(PageContent {
                    url: row.get(0)?,
                    http_code: row.get(1)?,
                    content: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                    last_crawled: row.get(3)?,
                    last_updated: row.get(4)?,
                    fields: HashMap::new(),
                })
            },
        );
        
        let mut page_content = match page_result {
            Ok(p) => p,
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        
        // Get fields
        let mut stmt = conn.prepare("SELECT key, value FROM fields WHERE url = ?1")?;
        let fields = stmt.query_map(params![url], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        
        for field in fields {
            let (key, value) = field?;
            page_content.fields.insert(key, value);
        }
        
        Ok(Some(page_content))
    }

    pub async fn list_all_urls(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url FROM pages")?;
        
        let urls = stmt.query_map([], |row| {
            row.get(0)
        })?
        .collect::<std::result::Result<Vec<String>, _>>()?;
        
        Ok(urls)
    }
    
    pub async fn list_all_pages_with_info(&self) -> Result<Vec<(String, u16, i64, Option<i64>)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url, http_code, last_crawled, last_updated FROM pages WHERE http_code >= 200 AND http_code < 400 ORDER BY last_crawled DESC")?;
        
        let pages = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u16>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<i64>>(3)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, rusqlite::Error>>()?;
        
        Ok(pages)
    }
    
    pub async fn list_successful_urls(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url FROM pages WHERE http_code >= 200 AND http_code < 400")?;
        
        let urls = stmt.query_map([], |row| {
            row.get(0)
        })?
        .collect::<std::result::Result<Vec<String>, _>>()?;
        
        Ok(urls)
    }
    
    pub async fn list_pages_needing_extraction(&self, limit: usize) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        // Select successful pages where extraction hasn't been done yet or is outdated
        // (last_updated is NULL or <= last_crawled means fields haven't been extracted from latest content)
        let mut stmt = conn.prepare(
            "SELECT url FROM pages 
             WHERE http_code >= 200 AND http_code < 400 
             AND content IS NOT NULL 
             AND (last_updated IS NULL OR last_updated <= last_crawled)
             LIMIT ?1"
        )?;
        
        let urls = stmt.query_map([limit], |row| {
            row.get(0)
        })?
        .collect::<std::result::Result<Vec<String>, _>>()?;
        
        Ok(urls)
    }

    pub async fn get_statistics(&self) -> Result<(usize, usize)> {
        let conn = self.conn.lock().unwrap();
        
        // Total pages (successful crawls)
        let total_pages: usize = conn.query_row(
            "SELECT COUNT(*) FROM pages WHERE http_code >= 200 AND http_code < 400",
            [],
            |row| row.get(0),
        )?;
        
        // Extracted pages (have last_updated timestamp > last_crawled)
        let extracted_pages: usize = conn.query_row(
            "SELECT COUNT(*) FROM pages WHERE http_code >= 200 AND http_code < 400 AND last_updated IS NOT NULL AND last_updated > last_crawled",
            [],
            |row| row.get(0),
        )?;
        
        Ok((total_pages, extracted_pages))
    }

    pub async fn list_pages_matching_regex(&self, regex_pattern: &str) -> Result<Vec<String>> {
        use regex::Regex;
        
        // Compile the regex pattern
        let re = Regex::new(regex_pattern)
            .map_err(|e| crate::error::Error::Parse(format!("Invalid regex pattern: {}", e)))?;
        
        let conn = self.conn.lock().unwrap();
        // Get all successful pages and filter by regex in Rust
        let mut stmt = conn.prepare(
            "SELECT url FROM pages 
             WHERE http_code >= 200 AND http_code < 400"
        )?;
        
        let urls = stmt.query_map([], |row| {
            row.get::<_, String>(0)
        })?
        .filter_map(|result| {
            result.ok().filter(|url| re.is_match(url))
        })
        .collect::<Vec<String>>();
        
        Ok(urls)
    }
}
