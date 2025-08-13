use crate::error::Result;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tracing::debug;

#[derive(Debug, Serialize, Deserialize)]
pub struct LinkInfo {
    pub url: String,
    pub discovered_at: i64,  // Unix timestamp
    pub last_crawled: Option<i64>,  // Unix timestamp when last crawled
}

pub struct LinkDb {
    conn: Arc<Mutex<Connection>>,
}

impl LinkDb {
    pub fn new(path: &str) -> Result<Self> {
        let db_path = format!("{}/links.db", path);
        let conn = Connection::open(&db_path)?;
        
        // Enable WAL mode for concurrent reads
        conn.pragma_update(None, "journal_mode", "WAL")?;
        
        // Create table if not exists
        conn.execute(
            "CREATE TABLE IF NOT EXISTS links (
                url TEXT PRIMARY KEY,
                discovered_at INTEGER NOT NULL,
                last_crawled INTEGER
            )",
            [],
        )?;
        
        // Create index for efficient uncrawled link selection
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_last_crawled ON links(last_crawled)",
            [],
        )?;
        
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub async fn save_link(&self, link: &crate::actor::Link) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        
        // Use INSERT OR REPLACE but preserve discovered_at if it already exists
        conn.execute(
            "INSERT INTO links (url, discovered_at, last_crawled) 
             VALUES (?1, ?2, ?3)
             ON CONFLICT(url) DO UPDATE SET
                last_crawled = excluded.last_crawled",
            params![link.url, link.discovered_at, link.last_crawled],
        )?;
        
        debug!("Saved link: {}", link.url);
        Ok(())
    }

    pub async fn save_links(&self, links: Vec<crate::actor::Link>) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let tx = conn.unchecked_transaction()?;
        
        for link in links {
            tx.execute(
                "INSERT INTO links (url, discovered_at, last_crawled) 
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(url) DO UPDATE SET
                    last_crawled = excluded.last_crawled",
                params![link.url, link.discovered_at, link.last_crawled],
            )?;
        }
        
        tx.commit()?;
        Ok(())
    }

    pub async fn get_all_links(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url FROM links")?;
        
        let links = stmt.query_map([], |row| {
            row.get(0)
        })?
        .collect::<std::result::Result<Vec<String>, _>>()?;
        
        Ok(links)
    }
    
    pub async fn get_all_links_with_info(&self) -> Result<Vec<LinkInfo>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url, discovered_at, last_crawled FROM links ORDER BY discovered_at DESC")?;
        
        let links = stmt.query_map([], |row| {
            Ok(LinkInfo {
                url: row.get(0)?,
                discovered_at: row.get(1)?,
                last_crawled: row.get(2)?,
            })
        })?
        .collect::<std::result::Result<Vec<LinkInfo>, rusqlite::Error>>()?;
        
        Ok(links)
    }
    
    pub async fn get_uncrawled_links(&self, cooldown_seconds: u64) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let now = chrono::Utc::now().timestamp();
        let cooldown = cooldown_seconds as i64;
        
        let mut stmt = conn.prepare(
            "SELECT url FROM links 
             WHERE last_crawled IS NULL 
                OR (? - last_crawled) > ?"
        )?;
        
        let links = stmt.query_map(params![now, cooldown], |row| {
            row.get(0)
        })?
        .collect::<std::result::Result<Vec<String>, _>>()?;
        
        Ok(links)
    }

    pub async fn exists(&self, url: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let count: i32 = conn.query_row(
            "SELECT COUNT(*) FROM links WHERE url = ?1",
            params![url],
            |row| row.get(0),
        )?;
        Ok(count > 0)
    }
}