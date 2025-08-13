use crate::error::Result;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tracing::info;

#[derive(Debug, Serialize, Deserialize)]
pub struct PageData {
    pub url: String,
    pub content: String,
    pub last_crawled: i64,  // Unix timestamp
    pub last_updated: Option<i64>,  // Unix timestamp when content was updated
    pub fields: HashMap<String, Vec<String>>,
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

    pub async fn save_or_update_page(&self, url: &str, last_crawled: i64, last_updated: Option<i64>, content: &str, fields: HashMap<String, Vec<String>>) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let key = Self::url_to_key(url);
        let fields_json = serde_json::to_string(&fields)?;
        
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
            for (k, v) in fields {
                existing_fields.insert(k, v);
            }
            
            let merged_fields_json = serde_json::to_string(&existing_fields)?;
            
            // Update existing page
            conn.execute(
                "UPDATE pages SET 
                    content = ?1, 
                    last_crawled = ?2, 
                    last_updated = ?3,
                    fields = ?4
                 WHERE url_hash = ?5",
                params![content, last_crawled, last_updated, merged_fields_json, key],
            )?;
        } else {
            // Insert new page
            conn.execute(
                "INSERT INTO pages (url_hash, url, content, last_crawled, last_updated, fields)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![key, url, content, last_crawled, last_updated, fields_json],
            )?;
        }
        
        info!("Saved/updated page: {}", url);
        Ok(())
    }
    

    pub async fn get_page(&self, url: &str) -> Result<Option<PageData>> {
        let conn = self.conn.lock().unwrap();
        let key = Self::url_to_key(url);
        
        let result = conn.query_row(
            "SELECT url, content, last_crawled, last_updated, fields 
             FROM pages WHERE url_hash = ?1",
            params![key],
            |row| {
                let fields_json: String = row.get(4)?;
                let fields: HashMap<String, Vec<String>> = 
                    serde_json::from_str(&fields_json).unwrap_or_default();
                
                Ok(PageData {
                    url: row.get(0)?,
                    content: row.get(1)?,
                    last_crawled: row.get(2)?,
                    last_updated: row.get(3)?,
                    fields,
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
    
    pub async fn list_all_pages_with_info(&self) -> Result<Vec<(String, i64, Option<i64>)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url, last_crawled, last_updated FROM pages ORDER BY last_crawled DESC")?;
        
        let pages = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<i64>>(2)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, rusqlite::Error>>()?;
        
        Ok(pages)
    }
}