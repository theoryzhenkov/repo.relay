//! The node: one store, served over HTTP to the sessions on this machine.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::{
    config::Config,
    mcp,
    store::{self, Scope, Store, system_clock},
};

pub struct Node {
    listener: TcpListener,
    router: Router,
}

/// Where the node keeps a mesh token for the operator's CLI.
pub fn token_path(state_dir: &Path) -> PathBuf {
    state_dir.join("token")
}

impl Node {
    pub async fn bind(address: SocketAddr, state_dir: &Path, config: Config) -> Result<Self> {
        let listener = TcpListener::bind(address)
            .await
            .with_context(|| format!("cannot listen on {address}"))?;
        std::fs::create_dir_all(state_dir)?;
        archive_v02(state_dir)?;
        let store = Arc::new(Store::open(
            &state_dir.join("relay.db"),
            config,
            system_clock(),
        )?);
        let token = token_path(state_dir);
        if !token.exists() {
            write_private(&token, &store.mint_mesh()?)?;
        }

        let mut router = Router::new()
            .route("/api/token", post(mint))
            .route("/api/log", get(log))
            .route("/api/gc", post(gc))
            .with_state(store.clone())
            .nest_service("/mcp", mcp::service(store)?);
        if listener.local_addr()?.ip().is_loopback() {
            router = router.layer(middleware::from_fn(loopback_only));
        }
        Ok(Self { listener, router })
    }

    pub fn address(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    pub async fn serve(self) -> Result<()> {
        Ok(axum::serve(self.listener, self.router).await?)
    }
}

/// Moves a v0.2 database aside; v0.3 imports nothing from it.
fn archive_v02(state_dir: &Path) -> Result<()> {
    for suffix in ["", "-wal", "-shm"] {
        let old = state_dir.join(format!("hub.db{suffix}"));
        if old.exists() {
            std::fs::rename(&old, state_dir.join(format!("hub-v0.2.db{suffix}")))?;
        }
    }
    Ok(())
}

fn write_private(path: &Path, text: &str) -> Result<()> {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    Ok(file.write_all(text.as_bytes())?)
}

/// Keeps web pages out: a loopback node answers only requests addressed to a
/// loopback host, and only from pages of that same host.
async fn loopback_only(request: Request, next: Next) -> Response {
    if is_local(request.headers()) {
        next.run(request).await
    } else {
        StatusCode::FORBIDDEN.into_response()
    }
}

fn is_local(headers: &HeaderMap) -> bool {
    let text = |name| {
        headers
            .get(name)
            .map(|value| value.to_str().unwrap_or("invalid"))
    };
    let host = text(header::HOST).unwrap_or_default();
    let name = host.rsplit_once(':').map_or(
        host,
        |(name, port)| {
            if port.ends_with(']') { host } else { name }
        },
    );
    let loopback = name == "localhost"
        || name
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    let same_origin = text(header::ORIGIN).is_none_or(|origin| origin == format!("http://{host}"));
    loopback && same_origin
}

fn answer(result: store::Result<serde_json::Value>) -> Response {
    match result {
        Ok(value) => Json(value).into_response(),
        Err(error) => {
            let status = match &error {
                store::Error::Storage(cause) => {
                    tracing::error!(%cause, "storage failure");
                    StatusCode::INTERNAL_SERVER_ERROR
                }
                _ => StatusCode::FORBIDDEN,
            };
            (status, Json(json!({"error": error.to_string()}))).into_response()
        }
    }
}

async fn mint(
    State(store): State<Arc<Store>>,
    headers: HeaderMap,
    Json(scope): Json<Scope>,
) -> Response {
    answer(
        store
            .mint(mcp::bearer(&headers), scope)
            .map(|token| json!({"token": token})),
    )
}

async fn gc(State(store): State<Arc<Store>>, headers: HeaderMap) -> Response {
    answer(store.gc(mcp::bearer(&headers)))
}

#[derive(Deserialize)]
struct LogQuery {
    since: i64,
}

async fn log(
    State(store): State<Arc<Store>>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<LogQuery>,
) -> Response {
    answer(store.log(mcp::bearer(&headers), query.since))
}
