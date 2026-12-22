//! The two servers over a store: a node for the sessions on this machine, and
//! the hub that connects nodes.

use std::{
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path as UrlPath, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::{
    config::Config,
    link::{HttpHub, Link, Upstream},
    mcp,
    store::{self, Scope, Store, system_clock},
};

pub struct Node {
    listener: TcpListener,
    router: Router,
    link: Option<Link<HttpHub>>,
}

/// The hub a node belongs to.
pub struct HubAddress {
    pub url: String,
    pub credential: String,
}

pub struct Hub {
    listener: TcpListener,
    router: Router,
}

/// Where the node keeps a mesh token for the operator's CLI.
pub fn token_path(state_dir: &Path) -> PathBuf {
    state_dir.join("token")
}

impl Node {
    pub async fn bind(
        address: SocketAddr,
        state_dir: &Path,
        config: Config,
        hub: Option<HubAddress>,
    ) -> Result<Self> {
        let max_silence = config.sync.max_silence;
        let (listener, mut store) = open(address, state_dir, config).await?;
        let mut link = None;
        if let Some(HubAddress { url, credential }) = hub {
            let scope = store::credential_scope(&credential)
                .context("the node credential is malformed; mint one with `token mint --node`")?;
            let (upstream, asks) = Upstream::new(scope);
            store = store.behind(upstream);
            link = Some((HttpHub::new(&url, credential, max_silence)?, asks));
        }
        let store = Arc::new(store);
        let link = link.map(|(hub, asks)| Link::new(store.clone(), hub, asks));

        let mut router = operator_routes()
            .with_state(store.clone())
            .nest_service("/mcp", mcp::service(store)?);
        if listener.local_addr()?.ip().is_loopback() {
            router = router.layer(middleware::from_fn(loopback_only));
        }
        Ok(Self {
            listener,
            router,
            link,
        })
    }

    pub fn address(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    pub async fn serve(self) -> Result<()> {
        let serve = axum::serve(self.listener, self.router).into_future();
        match self.link {
            Some(link) => tokio::select! {
                served = serve => Ok(served?),
                () = link.run() => unreachable!("the link runs for ever"),
            },
            None => Ok(serve.await?),
        }
    }
}

impl Hub {
    /// Every route needs a node credential or a token, whatever the address.
    pub async fn bind(address: SocketAddr, state_dir: &Path, config: Config) -> Result<Self> {
        let (listener, store) = open(address, state_dir, config).await?;
        let router = operator_routes()
            .route("/api/node", post(mint_node))
            .route("/api/sync", post(sync))
            .with_state(Arc::new(store));
        Ok(Self { listener, router })
    }

    pub fn address(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    pub async fn serve(self) -> Result<()> {
        Ok(axum::serve(self.listener, self.router).await?)
    }
}

/// Listens first, so that a second server on the address never touches the store.
async fn open(
    address: SocketAddr,
    state_dir: &Path,
    config: Config,
) -> Result<(TcpListener, Store)> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("cannot listen on {address}"))?;
    create_private_dir(state_dir)?;
    make_files_private(state_dir)?;
    archive_v02(state_dir)?;
    let store = Store::open(&state_dir.join("relay.db"), config, system_clock())?;
    let token = token_path(state_dir);
    if !token.exists() {
        write_private(&token, &store.mint_mesh()?)?;
    }
    Ok((listener, store))
}

fn operator_routes() -> Router<Arc<Store>> {
    Router::new()
        .route("/api/token", post(mint).get(tokens))
        .route("/api/token/{id}", delete(revoke))
        .route("/api/log", get(log))
        .route("/api/gc", post(gc))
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

/// Prepares a state directory whose name relay chose. One the operator named
/// keeps its mode if it exists, since it may hold other things.
pub fn claim_state_dir(state_dir: &Path) -> Result<()> {
    create_private_dir(state_dir)?;
    set_mode(state_dir, 0o700)
}

fn create_private_dir(path: &Path) -> Result<()> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .with_context(|| format!("cannot create {}", path.display()))
}

/// Makes the store and the token unreadable to other users. SQLite gives the
/// files it adds next to a database the mode of the database, so an empty one
/// created here keeps them all private from the start.
fn make_files_private(state_dir: &Path) -> Result<()> {
    std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .open(state_dir.join("relay.db"))
        .with_context(|| format!("cannot open the store in {}", state_dir.display()))?;
    let databases = ["relay.db", "hub.db", "hub-v0.2.db"];
    let files = databases.iter().flat_map(|name| {
        ["", "-wal", "-shm", "-journal"].map(|suffix| state_dir.join(format!("{name}{suffix}")))
    });
    for file in files.chain([token_path(state_dir)]) {
        if file.exists() {
            set_mode(&file, 0o600)?;
        }
    }
    Ok(())
}

fn set_mode(path: &Path, mode: u32) -> Result<()> {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .with_context(|| format!("cannot make {} private", path.display()))
}

fn write_private(path: &Path, text: &str) -> Result<()> {
    use std::io::Write;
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
            .map(|minted| json!({"id": minted.id, "token": minted.secret})),
    )
}

async fn mint_node(
    State(store): State<Arc<Store>>,
    headers: HeaderMap,
    Json(scope): Json<Scope>,
) -> Response {
    answer(
        store
            .mint_node(mcp::bearer(&headers), scope)
            .map(|minted| json!({"id": minted.id, "credential": minted.secret})),
    )
}

async fn tokens(State(store): State<Arc<Store>>, headers: HeaderMap) -> Response {
    answer(store.tokens(mcp::bearer(&headers)))
}

async fn revoke(
    State(store): State<Arc<Store>>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Response {
    answer(store.revoke(mcp::bearer(&headers), &id))
}

/// Reads the body only once the node has shown its credential. Its size has no
/// limit of its own, because one entry can be larger than a batch.
async fn sync(State(store): State<Arc<Store>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let credential = mcp::bearer(&parts.headers);
    if let Err(error) = store.authenticate(credential) {
        return answer(Err(error));
    }
    let request = match axum::body::to_bytes(body, usize::MAX).await {
        Ok(body) => serde_json::from_slice(&body),
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let request = match request {
        Ok(request) => request,
        Err(error) => {
            let error = format!("invalid exchange: {error}");
            return (StatusCode::BAD_REQUEST, Json(json!({"error": error}))).into_response();
        }
    };
    let patience = store.config().sync.max_silence / 2;
    let reply = store.answer(credential, request, patience).await;
    answer(reply.map(|reply| json!(reply)))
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
