default:
    @just --list

build:
    cargo build

release:
    cargo build --release

test:
    cargo test

check:
    cargo check --all-targets

lint:
    cargo clippy --all-targets -- -D warnings

fmt:
    cargo fmt

# Run a local standalone node (embedded hub + SQLite in ./.relay-dev.db)
dev-node:
    cargo run -- node --standalone --db ./.relay-dev.db --bind 127.0.0.1:7421

# Run central hub on port 7420
dev-hub:
    cargo run -- hub --db ./.relay-dev.db --bind 127.0.0.1:7420
