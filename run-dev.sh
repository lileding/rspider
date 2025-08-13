#!/bin/bash

# Development run script for rspider
# Logs to stderr and uses temporary directories

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Create development directories in /tmp
DEV_ROOT="/tmp/rspider-dev"
echo -e "${YELLOW}Setting up development environment in ${DEV_ROOT}${NC}"

mkdir -p "${DEV_ROOT}/etc"
mkdir -p "${DEV_ROOT}/run"
mkdir -p "${DEV_ROOT}/var/lib/rspider"

# Copy example config if it doesn't exist
if [ ! -f "${DEV_ROOT}/etc/rspider.toml" ]; then
    echo -e "${GREEN}Copying example config to ${DEV_ROOT}/etc/rspider.toml${NC}"
    cp examples/example.toml "${DEV_ROOT}/etc/rspider.toml"
    echo -e "${YELLOW}You can edit the config at: ${DEV_ROOT}/etc/rspider.toml${NC}"
fi

# Build the project
echo -e "${GREEN}Building rspider...${NC}"
cargo build

# Set default log level if not provided
: ${RUST_LOG:=DEBUG}
export RUST_LOG

# Run with development settings
echo -e "${GREEN}Starting rspider in development mode...${NC}"
echo -e "${YELLOW}Logs will be output to stderr (level: ${RUST_LOG})${NC}"
echo -e "${YELLOW}Data will be saved to: ${DEV_ROOT}/var/lib/rspider/${NC}"
echo -e "${YELLOW}PID file: ${DEV_ROOT}/run/rspider.pid${NC}"
echo ""

# Pass all script arguments to the binary, with dev defaults
cargo run -- \
    --root "${DEV_ROOT}" \
    --config "etc/rspider.toml" \
    --log "-" \
    --pid "run/rspider.pid" \
    --save "var/lib/rspider" \
    "$@"
