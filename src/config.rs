use crate::error::{Error, Result};
use crate::extractor::{ExtractorPattern, CssRule};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::fs;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub seed_urls: Vec<String>,
    pub user_agent: String,
    #[serde(default = "default_save_path")]
    pub save_path: String,
    #[serde(default = "default_log_path")]
    pub log_path: String,
    #[serde(default = "default_pid_path")]
    pub pid_path: String,
    #[serde(default = "default_interval")]
    pub link_select_interval: u64,
    #[serde(default = "default_crawl_interval")]
    pub link_crawl_interval: u64,  // Seconds before re-crawling a URL
    #[serde(default = "default_batch_size")]
    pub link_batch_size: usize,  // Number of links to send to crawler at once
    #[serde(default = "default_interval")]
    pub page_select_interval: u64,  // How often to select pages for extraction (seconds)
    #[serde(default = "default_batch_size")]
    pub page_batch_size: usize,  // Number of pages to send to extractor at once
    #[serde(default)]
    pub storage: StorageConfig,
    pub link: LinkConfig,
    pub extractor: ExtractorConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    #[serde(default = "default_storage_backend")]
    pub backend: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            backend: default_storage_backend(),
        }
    }
}

fn default_storage_backend() -> String {
    "sqlite".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkConfig {
    #[serde(default)]
    pub allow: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractorConfig {
    pub patterns: Vec<PatternConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternConfig {
    pub url_pattern: String,
    pub rules: Vec<CssRule>,
}

fn default_interval() -> u64 {
    60
}

fn default_crawl_interval() -> u64 {
    3600  // Default to 1 hour (3600 seconds) cooldown
}

fn default_batch_size() -> usize {
    50  // Default to 50 links per batch
}

fn default_save_path() -> String {
    "var/lib/rspider".to_string()
}

fn default_log_path() -> String {
    "var/log/rspider.log".to_string()
}

fn default_pid_path() -> String {
    "run/rspider.pid".to_string()
}

impl Config {
    pub fn from_file(path: &str) -> Result<Self> {
        let content = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.seed_urls.is_empty() {
            return Err(Error::Config("No seed URLs provided".to_string()));
        }

        for pattern_config in &self.extractor.patterns {
            Regex::new(&pattern_config.url_pattern)
                .map_err(|e| Error::Config(format!("Invalid URL pattern: {}", e)))?;
        }

        Ok(())
    }

    pub fn to_extractor_patterns(&self) -> Result<Vec<ExtractorPattern>> {
        let mut patterns = Vec::new();
        
        for pattern_config in &self.extractor.patterns {
            let url_pattern = Regex::new(&pattern_config.url_pattern)
                .map_err(|e| Error::Parse(e.to_string()))?;
            
            patterns.push(ExtractorPattern {
                url_pattern,
                rules: pattern_config.rules.clone(),
            });
        }
        
        Ok(patterns)
    }
}