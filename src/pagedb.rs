use crate::error::Result;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tracing::debug;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageData {
    pub url: String,
    pub http_code: u16,  // HTTP status code
    pub content: String,
    pub last_crawled: i64,  // Unix timestamp
    pub last_updated: Option<i64>,  // Unix timestamp when content was updated
    pub fields: HashMap<String, Vec<String>>,
    pub links: Vec<String>,  // Extracted links from the page
}

pub struct PageDb {
    conn: Arc<Mutex<Connection>>,
}

impl PageDb {
    pub fn new(path: &str) -> Result<Self> {
        let db_path = format!("{}/pages.db", path);
        let conn = Connection::open(&db_path)?;
        
        // Enable WAL mode for concurrent reads
        conn.pragma_update(None, "journal_mode", "WAL")?;
        
        // Create table if not exists
        conn.execute(
            "CREATE TABLE IF NOT EXISTS pages (
                url_hash TEXT PRIMARY KEY,
                url TEXT NOT NULL UNIQUE,
                http_code INTEGER NOT NULL,
                content TEXT NOT NULL,
                last_crawled INTEGER NOT NULL,
                last_updated INTEGER,
                fields TEXT NOT NULL
            )",
            [],
        )?;
        
        // Create index on URL for faster lookups
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_url ON pages(url)",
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

    pub async fn save_or_update_page(&self, page_data: &PageData) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let key = Self::url_to_key(&page_data.url);
        let fields_json = serde_json::to_string(&page_data.fields)?;
        
        // Check if page exists
        let exists: bool = conn.query_row(
            "SELECT COUNT(*) FROM pages WHERE url_hash = ?1",
            params![&key],
            |row| Ok(row.get::<_, i32>(0)? > 0),
        )?;
        
        if exists {
            // Get existing fields and merge
            let existing_fields_json: String = conn.query_row(
                "SELECT fields FROM pages WHERE url_hash = ?1",
                params![&key],
                |row| row.get(0),
            )?;
            
            let mut existing_fields: HashMap<String, Vec<String>> = 
                serde_json::from_str(&existing_fields_json)?;
            
            // Merge fields
            for (k, v) in &page_data.fields {
                existing_fields.insert(k.clone(), v.clone());
            }
            
            let merged_fields_json = serde_json::to_string(&existing_fields)?;
            
            // Update existing page
            conn.execute(
                "UPDATE pages SET 
                    http_code = ?1,
                    content = ?2, 
                    last_crawled = ?3, 
                    last_updated = ?4,
                    fields = ?5
                 WHERE url_hash = ?6",
                params![page_data.http_code, page_data.content, page_data.last_crawled, page_data.last_updated, merged_fields_json, key],
            )?;
        } else {
            // Insert new page
            conn.execute(
                "INSERT INTO pages (url_hash, url, http_code, content, last_crawled, last_updated, fields)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![key, page_data.url, page_data.http_code, page_data.content, page_data.last_crawled, page_data.last_updated, fields_json],
            )?;
        }
        
        debug!("Saved page: {}", page_data.url);
        Ok(())
    }
    

    pub async fn get_page(&self, url: &str) -> Result<Option<PageData>> {
        let conn = self.conn.lock().unwrap();
        let key = Self::url_to_key(url);
        
        let result = conn.query_row(
            "SELECT url, http_code, content, last_crawled, last_updated, fields 
             FROM pages WHERE url_hash = ?1",
            params![key],
            |row| {
                let fields_json: String = row.get(5)?;
                let fields: HashMap<String, Vec<String>> = 
                    serde_json::from_str(&fields_json).unwrap_or_default();
                
                Ok(PageData {
                    url: row.get(0)?,
                    http_code: row.get(1)?,
                    content: row.get(2)?,
                    last_crawled: row.get(3)?,
                    last_updated: row.get(4)?,
                    fields,
                    links: Vec::new(),  // Links are not stored in DB, only used during processing
                })
            },
        );
        
        match result {
            Ok(page_data) => Ok(Some(page_data)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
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
