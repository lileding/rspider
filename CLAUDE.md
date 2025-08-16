# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

RSpider is an async web crawler built in Rust using the Actix actor framework. It crawls websites, extracts structured data using CSS selectors, and stores pages and links in SQLite databases.

## Build and Development Commands

```bash
# Build the project
cargo build

# Run in development mode (logs to stderr, uses /tmp for storage)
./run-dev.sh

# Run with custom config
cargo run -- --root /path/to/root --config config.toml run

# Show spider statistics
cargo run -- stat

# List all discovered links
cargo run -- links

# List all crawled pages
cargo run -- pages

# View a specific page
cargo run -- view "http://example.com"

# Run tests
cargo test

# Check code without building
cargo check

# Format code
cargo fmt

# Run linter
cargo clippy

# Build release version
cargo build --release
```

## Architecture

### Actor System
The codebase uses the Actix actor framework with:
- Built-in message passing and lifecycle management
- Automatic supervision and fault tolerance
- Async message handlers with ResponseFuture (simplified from ResponseActFuture)
- Periodic task scheduling with ctx.run_interval()

Key principles:
- Actors communicate via Actix messages (defined in `messages.rs`)
- Each actor takes `Config` and dependencies (other actor addresses) as constructor arguments
- Database connections are wrapped in Arc for sharing across async blocks
- Actors trigger initial work immediately on startup, then continue periodically
- LinkFilter is created once and reused via Arc to avoid recompiling regex patterns

### Core Actors

1. **Crawler** (`src/crawler.rs`): Fetches web pages, handles all errors gracefully, always marks URLs as crawled (HTTP 0 for content errors, HTTP 999 for network errors)
2. **Extractor** (`src/extractor.rs`): Extracts both links and structured data from HTML (single parse), uses static methods for extraction logic
3. **Linker** (`src/linker.rs`): Periodically selects unvisited URLs from LinkDb, sends them to Crawler with proper backpressure handling
4. **Saver** (`src/saver.rs`): Persists pages and extracted links to databases, handles seed URL injection
5. **Selector** (`src/selector.rs`): Periodically selects pages needing extraction, sends them to Extractor

### Message Types (in `messages.rs`)
- `CrawlUrl(String)`: Single URL to crawl
- `PageData`: Page with content, HTTP status, extracted data and links (includes `is_valid_page()` helper)
- `InjectLink(String)`: Seed URL to inject into the system
- `SelectLinks`: Trigger link selection in Linker
- `SelectPages`: Trigger page selection in Selector
- `SelectPagesMatching(String)`: Select pages matching a regex pattern for extraction
- `Stop`: Stop message for graceful shutdown

### Message Flow
```
Linker -----(CrawlUrl)-----> Crawler
  ^                             |
  |                        (PageData)
  |                             v
(reads LinkDb)               Saver <---(PageData with links)--- Extractor
                              |                                     ^
                    (writes to LinkDb & PageDb)              (PageData)
                                                                    |
                                                               Selector
                                                                    |
                                                           (reads PageDb)
```

- Linker reads uncrawled URLs from LinkDb and sends CrawlUrl messages to Crawler
- Crawler fetches pages and sends PageData messages to Saver
- Selector reads pages needing extraction from PageDb and sends PageData messages to Extractor
- Extractor extracts both structured data and links, sends updated PageData to Saver
- Saver writes pages to PageDb and extracted links to LinkDb
- Seed URLs are injected via InjectLink messages to Saver

### Database Storage
- **LinkDb**: SQLite database storing discovered URLs with timestamps and crawl status
- **PageDb**: SQLite database storing crawled pages with HTTP status, content, and extracted fields
- Both databases use WAL mode for concurrent read access
- PageData includes a `links` field for passing extracted links (not stored in DB)

## Configuration

Configuration is in TOML format with:
- `seed_urls`: Initial URLs to crawl
- `user_agent`: HTTP user agent string
- `save_path`, `log_path`, `pid_path`: Storage paths (CLI can override)
- `link_select_interval`: How often Linker selects URLs (seconds)
- `link_crawl_interval`: Cooldown before re-crawling a URL (seconds)
- `link_batch_size`: Number of links to process at once
- `page_select_interval`: How often Selector selects pages (seconds)
- `page_batch_size`: Number of pages to process at once
- `link`: URL filtering rules (allow/deny regex patterns)
- `extractor.patterns`: Data extraction rules per URL pattern

## Important Implementation Details

- Actors implement the Actix `Actor` trait and message handlers using ResponseFuture for async operations
- Actors trigger initial work in `started()` method, then continue periodically
- `save_link()` updates crawl timestamps intelligently (only if newer), `save_links()` batch inserts with same logic
- Extractor uses static methods for extraction logic and validates pages with `is_valid_page()` before extraction
- Saver handles both PageData messages (from Crawler/Extractor) and InjectLink messages (seed URLs)
- Link struct is defined in `saver.rs` as it's only used for database operations
- LinkFilter validates URLs against allow/deny regex patterns
- **Critical fix**: Crawler always marks URLs as crawled even on failure to prevent infinite retry loops
- **Critical fix**: LinkDb only updates `last_crawled` if the new timestamp is more recent
- Pages are intentionally saved before extraction to support re-extraction strategies
- PageDb merges fields when updating existing pages to preserve previously extracted data

## Testing Focus Areas

When modifying the actor system:
1. Ensure actors remain immutable after creation
2. Verify message flow between actors
3. Check that queue-based batch processing works correctly
4. Test graceful shutdown with Stop messages
5. Verify database persistence and retrieval
6. Ensure single HTML parse in Extractor for both links and data
7. Test seed URL injection through Saver