default:
    @just --list

# Create .env and approve .envrc, after cloning
setup:
    [ -f .env ] || cp .env.example .env
    direnv allow .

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

# Run a hub on 17430 and two nodes on 17431 and 17432, with temporary state
dev-mesh:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build
    relay=${CARGO_TARGET_DIR:-target}/debug/relay
    dir=$(mktemp -d)
    trap 'kill $(jobs -p) 2>/dev/null || true; wait; rm -rf "$dir"' EXIT
    hub=http://127.0.0.1:17430
    export RUST_LOG=${RUST_LOG:-relay=info}
    "$relay" hub --state-dir "$dir/hub" --bind "${hub#http://}" &
    until [ -s "$dir/hub/token" ]; do sleep 0.1; done
    for port in 17431 17432; do
        credential=$("$relay" --url "$hub" --state-dir "$dir/hub" token mint --node --read '.*' --write '.*' | sed -n 's/.*"credential": "\(.*\)".*/\1/p')
        RELAY_NODE_CREDENTIAL=$credential "$relay" node --state-dir "$dir/$port" --bind "127.0.0.1:$port" --hub "$hub" &
        echo "node: relay --url http://127.0.0.1:$port --state-dir $dir/$port join"
    done
    wait

theornet_home := env("THEORNET_HOME", home_directory() / "local/area.apps/prj.theornet/repo.home.prj_theornet")

# Preview theornet/ as theor.net/projects/relay, using a checkout of the website
site:
    just --justfile "{{ theornet_home }}/justfile" dev-project relay "{{ justfile_directory() }}"
