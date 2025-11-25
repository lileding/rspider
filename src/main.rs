use actix::prelude::*;
use clap::{Parser, Subcommand};
use rspider::{Config, Result};
use rspider::linkdb;
use rspider::pagedb;
use rspider::messages::InjectLink;
use rspider::crawler::Crawler;
use rspider::extractor::Extractor;
use rspider::linker::Linker;
use rspider::saver::Saver;
use rspider::selector::Selector;
use serde_json;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process;
use tracing::{debug, info, error};
use tracing_subscriber::fmt;
use tracing_subscriber::prelude::*;
use tracing_subscriber::EnvFilter;

const VERSION: &str = concat!(
    "v",
    env!("CARGO_PKG_VERSION_MAJOR"),
    ".",
    env!("CARGO_PKG_VERSION_MINOR"),
    ".",
    env!("CARGO_PKG_VERSION_PATCH"),
    "-",
    env!("RSPIDER_GIT_REV")
);

#[derive(Parser)]
#[command(name = "rspider")]
#[command(about = "A simple async web spider")]
#[command(version = VERSION)]
struct Cli {
    #[arg(short = 'r', long, default_value = "/")]
    root: String,

    #[arg(short = 'c', long, default_value = "etc/rspider.toml")]
    config: String,

    #[arg(short = 'l', long, default_value = "var/log/rspider.log")]
    log: String,

    #[arg(short = 'p', long, default_value = "run/rspider.pid")]
    pid: String,

    #[arg(short = 's', long, default_value = "var/lib/rspider")]
    save: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Run,
    Stop,
    Links,
    Pages,
    View { url: String },
    Stat,
    Extract { url_pattern: String },
    Dump { url_pattern: String },
}

fn resolve_path(root: &Path, relative: &str) -> PathBuf {
    if relative.starts_with('/') {
        PathBuf::from(relative)
    } else {
        root.join(relative)
    }
}

fn setup_logging(log_path: &str, root: &Path) -> Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("INFO"));
    
    if log_path == "-" {
        tracing_subscriber::registry()
            .with(fmt::layer().with_writer(std::io::stderr))
            .with(filter)
            .init();
    } else {
        let log_file = resolve_path(root, log_path);
        if let Some(parent) = log_file.parent() {
            fs::create_dir_all(parent)?;
        }
        
        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_file)?;
            
        tracing_subscriber::registry()
            .with(fmt::layer().with_writer(file))
            .with(filter)
            .init();
    }
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    
    let root = Path::new(&cli.root);
    
    setup_logging(&cli.log, root)?;
    
    let config_path = resolve_path(root, &cli.config);
    let pid_path = resolve_path(root, &cli.pid);
    let save_path = resolve_path(root, &cli.save);
    let log_path = resolve_path(root, &cli.log);

    // Use Actix runtime
    let system = System::new();
    
    let result = system.block_on(async move {
        match cli.command {
            Commands::Run => run_spider(config_path, pid_path, save_path, log_path).await,
            Commands::Stop => stop_spider(pid_path).await,
            Commands::Links => list_links(config_path, save_path).await,
            Commands::Pages => list_pages(config_path, save_path).await,
            Commands::View { url } => view_page(config_path, save_path, url).await,
            Commands::Stat => show_statistics(config_path, save_path).await,
            Commands::Extract { url_pattern } => extract_pages(config_path, save_path, url_pattern).await,
            Commands::Dump { url_pattern } => dump_pages(config_path, save_path, url_pattern).await,
        }
    });
    
    result
}

async fn run_spider(config_path: PathBuf, pidfile: PathBuf, save_path: PathBuf, log_path: PathBuf) -> Result<()> {
    info!("Loading config from: {:?}", config_path);
    let mut config = Config::from_file(config_path.to_str().unwrap())?;
    
    // Override config paths with CLI arguments if provided
    config.save_path = save_path.to_str().unwrap().to_string();
    config.pid_path = pidfile.to_str().unwrap().to_string();
    config.log_path = log_path.to_str().unwrap().to_string();
    
    debug!("Writing PID file: {:?}", pidfile);
    write_pidfile(&pidfile)?;
    
    debug!("Creating save directory: {:?}", save_path);
    fs::create_dir_all(&save_path)?;
    
    info!("Starting actors...");
    
    // Create Saver actor
    let saver = match Saver::new(config.clone()) {
        Ok(s) => s.start(),
        Err(e) => {
            error!("Failed to create Saver: {}", e);
            return Err(e);
        }
    };
    
    // Create Crawler actor
    let crawler = match Crawler::new(config.clone(), saver.clone()) {
        Ok(c) => c.start(),
        Err(e) => {
            error!("Failed to create Crawler: {}", e);
            return Err(e);
        }
    };
    
    // Create Extractor actor
    let extractor = match Extractor::new(config.clone(), saver.clone()) {
        Ok(e) => e.start(),
        Err(e) => {
            error!("Failed to create Extractor: {}", e);
            return Err(e);
        }
    };
    
    // Create Selector actor
    let _selector = match Selector::new(config.clone(), extractor.clone()) {
        Ok(s) => s.start(),
        Err(e) => {
            error!("Failed to create Selector: {}", e);
            return Err(e);
        }
    };
    
    // Create Linker actor
    let _linker = match Linker::new(config.clone(), crawler.clone()) {
        Ok(l) => l.start(),
        Err(e) => {
            error!("Failed to create Linker: {}", e);
            return Err(e);
        }
    };
    
    // Send seed URLs to Saver for injection
    info!("Injecting {} seed URLs", config.seed_urls.len());
    for url in config.seed_urls.iter() {
        if let Err(e) = saver.send(InjectLink(url.clone())).await {
            error!("Failed to inject seed URL {}: {}", url, e);
        }
    }
    
    info!("All actors initialized and running. Press Ctrl+C to stop.");
    
    // Wait for SIGINT (Ctrl+C) or SIGTERM
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Received SIGINT (Ctrl+C), stopping Spider");
        }
        _ = wait_for_sigterm() => {
            info!("Received SIGTERM, stopping Spider");
        }
    }
    
    // Stop the actor system
    System::current().stop();
    
    remove_pidfile(&pidfile)?;
    Ok(())
}

#[cfg(unix)]
async fn wait_for_sigterm() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate()).expect("Failed to register SIGTERM handler");
    sigterm.recv().await;
}

#[cfg(not(unix))]
async fn wait_for_sigterm() {
    std::future::pending::<()>().await;
}

async fn stop_spider(pidfile: PathBuf) -> Result<()> {
    let pid_str = fs::read_to_string(&pidfile)?;
    let pid: u32 = pid_str.trim().parse()
        .map_err(|e| rspider::Error::Parse(format!("Invalid PID: {}", e)))?;
    
    #[cfg(unix)]
    {
        use nix::sys::signal::{self, Signal};
        use nix::unistd::Pid;
        
        let target_pid = Pid::from_raw(pid as i32);
        match signal::kill(target_pid, Signal::SIGTERM) {
            Ok(_) => info!("Sent SIGTERM to process {}", pid),
            Err(e) => {
                error!("Failed to send signal: {}", e);
                return Err(rspider::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to send signal: {}", e)
                )));
            }
        }
    }
    
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
        use windows_sys::Win32::System::Threading::{OpenProcess, TerminateProcess, PROCESS_TERMINATE};
        
        unsafe {
            let handle = OpenProcess(PROCESS_TERMINATE, 0, pid);
            if handle == 0 {
                error!("Failed to open process {}", pid);
                return Err(rspider::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to open process {}", pid)
                )));
            }
            
            let result = TerminateProcess(handle, 1);
            CloseHandle(handle);
            
            if result == 0 {
                error!("Failed to terminate process {}", pid);
                return Err(rspider::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to terminate process {}", pid)
                )));
            }
            
            info!("Terminated process {}", pid);
        }
    }
    
    Ok(())
}

async fn list_links(_config_path: PathBuf, save_path: PathBuf) -> Result<()> {
    let link_db = linkdb::new("sqlite", save_path.to_str().unwrap())?;
    
    let links = link_db.get_all_links_with_info().await?;
    println!("Found {} links in database", links.len());
    println!();
    
    for link in links {
        let discovered = chrono::DateTime::from_timestamp(link.discovered_at, 0)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S");
        
        let last_crawled = match link.last_crawled {
            Some(ts) => chrono::DateTime::from_timestamp(ts, 0)
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
            None => "Never".to_string(),
        };
        
        println!("{} | Discovered: {} | Last Crawled: {}", 
            link.url, discovered, last_crawled);
    }
    
    Ok(())
}

async fn list_pages(_config_path: PathBuf, save_path: PathBuf) -> Result<()> {
    let page_db = pagedb::new("sqlite", save_path.to_str().unwrap())?;
    
    let pages = page_db.list_all_pages_with_info().await?;
    println!("Found {} pages in database", pages.len());
    println!();
    
    for (url, http_code, last_crawled, last_updated) in pages {
        let crawled = chrono::DateTime::from_timestamp(last_crawled, 0)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S");
        
        let updated = match last_updated {
            Some(ts) => chrono::DateTime::from_timestamp(ts, 0)
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
            None => "Never".to_string(),
        };
        
        println!("{} | HTTP {} | Last Crawled: {} | Last Updated: {}", 
            url, http_code, crawled, updated);
    }
    
    Ok(())
}

async fn view_page(_config_path: PathBuf, save_path: PathBuf, url: String) -> Result<()> {
    let page_db = pagedb::new("sqlite", save_path.to_str().unwrap())?;
    
    match page_db.get_page_content(&url).await? {
        Some(page_content) => {
            println!("URL: {}", page_content.url);
            println!("HTTP Code: {}", page_content.http_code);
            println!("Last crawled: {}", chrono::DateTime::from_timestamp(page_content.last_crawled, 0).unwrap());
            if let Some(updated) = page_content.last_updated {
                println!("Last updated: {}", chrono::DateTime::from_timestamp(updated, 0).unwrap());
            }
            println!();
            
            // Print fields
            for (name, value) in page_content.fields {
                println!("{}: {}", name, value);
            }
            println!();
            
            // Print content
            println!("Content:");
            println!("{}", page_content.content);
        }
        None => {
            eprintln!("Page not found: {}", url);
        }
    }
    
    Ok(())
}

fn write_pidfile(pidfile: &Path) -> Result<()> {
    if let Some(parent) = pidfile.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = fs::File::create(pidfile)?;
    write!(file, "{}", process::id())?;
    Ok(())
}

fn remove_pidfile(pidfile: &Path) -> Result<()> {
    fs::remove_file(pidfile).ok();
    Ok(())
}

async fn show_statistics(_config_path: PathBuf, save_path: PathBuf) -> Result<()> {
    let link_db = linkdb::new("sqlite", save_path.to_str().unwrap())?;
    let page_db = pagedb::new("sqlite", save_path.to_str().unwrap())?;
    
    let (total_links, crawled_links) = link_db.get_statistics().await?;
    let (total_pages, extracted_pages) = page_db.get_statistics().await?;
    
    let uncrawled_links = total_links - crawled_links;
    let unextracted_pages = total_pages - extracted_pages;
    
    println!("=== Spider Statistics ===");
    println!();
    println!("Links:");
    println!("  Total discovered:  {:>6}", total_links);
    println!("  Crawled:          {:>6}", crawled_links);
    println!("  Pending crawl:    {:>6}", uncrawled_links);
    println!();
    println!("Pages:");
    println!("  Total crawled:    {:>6}", total_pages);
    println!("  Extracted:        {:>6}", extracted_pages);
    println!("  Pending extract:  {:>6}", unextracted_pages);
    println!();
    
    if total_links > 0 {
        let crawl_percentage = (crawled_links as f64 / total_links as f64) * 100.0;
        println!("Crawl progress:     {:>5.1}%", crawl_percentage);
    }
    
    if total_pages > 0 {
        let extract_percentage = (extracted_pages as f64 / total_pages as f64) * 100.0;
        println!("Extract progress:   {:>5.1}%", extract_percentage);
    }
    
    Ok(())
}

async fn dump_pages(_config_path: PathBuf, save_path: PathBuf, url_pattern: String) -> Result<()> {
    let page_db = pagedb::new("sqlite", save_path.to_str().unwrap())?;
    
    // Find all pages matching the pattern
    let matching_urls = page_db.list_pages_matching_regex(&url_pattern).await?;
    
    if matching_urls.is_empty() {
        eprintln!("No pages found matching pattern: {}", url_pattern);
        return Ok(());
    }
    
    eprintln!("Dumping {} pages matching pattern: {}", matching_urls.len(), url_pattern);
    
    // Output as newline-delimited JSON (NDJSON) - one JSON object per line
    // This is much more efficient for large datasets and can be streamed
    for url in matching_urls {
        if let Ok(Some(page_content)) = page_db.get_page_content(&url).await {
            // Create a JSON object for this page
            let page_json = serde_json::json!({
                "url": page_content.url,
                "http_code": page_content.http_code,
                "last_crawled": page_content.last_crawled,
                "last_updated": page_content.last_updated,
                "fields": page_content.fields,
                // Optionally include content (might be large)
                // "content": page_content.content,
            });
            
            // Output one JSON object per line (NDJSON format)
            if let Ok(json_line) = serde_json::to_string(&page_json) {
                println!("{}", json_line);
            }
        }
    }
    
    Ok(())
}

async fn extract_pages(config_path: PathBuf, save_path: PathBuf, url_pattern: String) -> Result<()> {
    use rspider::messages::SelectPagesMatching;
    
    info!("Loading config from: {:?}", config_path);
    let mut config = Config::from_file(config_path.to_str().unwrap())?;
    
    // Override save_path with CLI argument
    config.save_path = save_path.to_str().unwrap().to_string();
    
    info!("Starting extraction for pages matching: {}", url_pattern);
    
    // Create Saver actor
    let saver = match Saver::new(config.clone()) {
        Ok(s) => s.start(),
        Err(e) => {
            error!("Failed to create Saver: {}", e);
            return Err(e);
        }
    };
    
    // Create Extractor actor
    let extractor = match Extractor::new(config.clone(), saver.clone()) {
        Ok(e) => e.start(),
        Err(e) => {
            error!("Failed to create Extractor: {}", e);
            return Err(e);
        }
    };
    
    // Create Selector actor
    let selector = match Selector::new(config.clone(), extractor.clone()) {
        Ok(s) => s.start(),
        Err(e) => {
            error!("Failed to create Selector: {}", e);
            return Err(e);
        }
    };
    
    // Send the pattern to selector to process matching pages
    if let Err(e) = selector.send(SelectPagesMatching(url_pattern.clone())).await {
        error!("Failed to send SelectPagesMatching to selector: {}", e);
        return Err(e.into());
    }
    
    info!("Sent SelectPagesMatching message to selector");
    
    // Wait for Ctrl+C like run_spider does
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Received SIGINT (Ctrl+C), stopping extraction");
        }
        _ = wait_for_sigterm() => {
            info!("Received SIGTERM, stopping extraction");
        }
    }
    
    // Stop the actor system
    System::current().stop();
    
    Ok(())
}
