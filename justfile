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

# Run a node with its own state in ./.relay-dev
dev-node:
    cargo run -- node --state-dir ./.relay-dev --bind 127.0.0.1:17421
