# RSpider

A high-performance, async web crawler built in Rust using the Actix actor framework.

## Features

- **Actix Actor Framework**: Robust actor system with built-in supervision and fault tolerance
- **Async/Await**: Built on Tokio for efficient I/O operations
- **Smart Crawling**: Configurable crawl intervals and batch processing
- **Data Extraction**: Extract structured data using CSS selectors
- **SQLite Storage**: Persistent storage with concurrent read access using WAL mode
- **URL Filtering**: Regex-based allow/deny rules for link filtering
- **Graceful Shutdown**: Proper cleanup on SIGINT/SIGTERM
- **Statistics Dashboard**: Built-in `stat` command to monitor crawling progress

## Installation

### Prerequisites

- Rust 1.70 or higher
- Cargo

### Building from Source

```bash
git clone https://github.com/yourusername/rspider.git
cd rspider
cargo build --release
```

## Quick Start

1. Create a configuration file `config.toml`:

```toml
seed_urls = [
    "https://example.com"
]

user_agent = "RSpider/1.0"

# Storage paths
save_path = "var/lib/rspider"
log_path = "var/log/rspider.log"
pid_path = "run/rspider.pid"

# Crawl settings
link_select_interval = 60      # Check for new links every 60 seconds
link_crawl_interval = 3600     # Re-crawl URLs after 1 hour
link_batch_size = 50           # Process 50 links at a time
page_select_interval = 60      # Check for pages to extract every 60 seconds
page_batch_size = 50           # Process 50 pages at a time

[link]
# Optional: Regex patterns to filter URLs
allow = ["https://example\\.com/.*"]
deny = [".*\\.(jpg|png|gif|pdf)$"]

[[extractor.patterns]]
url_pattern = "https://example\\.com/articles/.*"
[[extractor.patterns.rules]]
name = "title"
xpath = "//h1[@class='article-title']"
[[extractor.patterns.rules]]
name = "content"
xpath = "//div[@class='article-content']"
```

2. Run the crawler:

```bash
# Development mode (logs to stderr, uses /tmp for storage)
./run-dev.sh

# Production mode
cargo run --release -- --config config.toml run

# With custom root directory
cargo run -- --root /custom/path --config config.toml run
```

## Usage

### Commands

```bash
# Start crawling
rspider --config config.toml run

# Stop a running crawler
rspider --pid run/rspider.pid stop

# Show crawling statistics
rspider --config config.toml stat

# List discovered links
rspider --config config.toml links

# List crawled pages
rspider --config config.toml pages

# View a specific page
rspider --config config.toml view "https://example.com/page"
```

### Command Line Options

- `-r, --root <PATH>`: Root directory for relative paths (default: `/`)
- `-c, --config <FILE>`: Configuration file path (default: `etc/rspider.toml`)
- `-l, --log <FILE>`: Log file path (default: `var/log/rspider.log`, use `-` for stderr)
- `-p, --pid <FILE>`: PID file path (default: `run/rspider.pid`)
- `-s, --save <PATH>`: Database storage path (default: `var/lib/rspider`)

## Architecture

RSpider uses the Actix actor framework with the following components:

### Actors

- **Crawler**: Fetches web pages via HTTP/HTTPS
- **Extractor**: Extracts links and structured data from HTML
- **Linker**: Selects uncrawled URLs from the database
- **Saver**: Persists pages and links to SQLite databases
- **Selector**: Selects pages that need data extraction

### Message Flow

```
Linker -----(CrawlUrl)-----> Crawler
                                |
                           (PageData)
                                v
                             Saver <---(PageData + Links)--- Extractor
                                |                                ^
                      (Stores to LinkDb & PageDb)          (PageData)
                                                                |
                                                           Selector
```

### Databases

- **LinkDb**: Stores discovered URLs with crawl timestamps
- **PageDb**: Stores page content, HTTP status, and extracted data

## Configuration

### Link Filtering

Control which links are followed using regex patterns:

```toml
[link]
# Only follow links matching these patterns
allow = [
    "https://example\\.com/.*",
    "https://subdomain\\.example\\.com/.*"
]

# Never follow links matching these patterns
deny = [
    ".*\\.(jpg|png|gif|pdf|zip)$",
    ".*/admin/.*"
]
```

### Data Extraction

Define extraction rules for different URL patterns:

```toml
[[extractor.patterns]]
url_pattern = "https://example\\.com/products/.*"

[[extractor.patterns.rules]]
name = "product_name"
xpath = "//h1[@class='product-title']"

[[extractor.patterns.rules]]
name = "price"
xpath = "//span[@class='price']"

[[extractor.patterns.rules]]
name = "description"
xpath = "//div[@class='product-description']"
```

## Development

### Building

```bash
# Debug build
cargo build

# Release build
cargo build --release

# Run tests
cargo test

# Check code
cargo check

# Format code
cargo fmt

# Run linter
cargo clippy
```

### Logging

Set the `RUST_LOG` environment variable to control log levels:

```bash
# Show all logs
RUST_LOG=debug cargo run -- --config config.toml run

# Show only info and above
RUST_LOG=info cargo run -- --config config.toml run

# Show only errors
RUST_LOG=error cargo run -- --config config.toml run
```

## Performance Tuning

### Batch Sizes

Adjust batch sizes based on your system resources:

```toml
link_batch_size = 100  # More concurrent crawls
page_batch_size = 100  # More concurrent extractions
```

### Intervals

Balance between freshness and resource usage:

```toml
link_select_interval = 30     # Check for links more frequently
link_crawl_interval = 7200    # Longer cooldown between re-crawls
page_select_interval = 30     # Process extractions more frequently
```

### Statistics Monitoring

Monitor your crawler's progress with the built-in statistics command:

```bash
$ rspider stat

=== Spider Statistics ===

Links:
  Total discovered:    1543
  Crawled:             892
  Pending crawl:       651

Pages:
  Total crawled:       892
  Extracted:           745
  Pending extract:     147

Crawl progress:       57.8%
Extract progress:     83.5%
```

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Acknowledgments

- Built with [Actix](https://actix.rs/) actor framework
- Async runtime powered by [Tokio](https://tokio.rs/)
- HTTP client using [reqwest](https://github.com/seanmonstar/reqwest)
- HTML parsing with [scraper](https://github.com/causal-agent/scraper)
- Database operations with [rusqlite](https://github.com/rusqlite/rusqlite)