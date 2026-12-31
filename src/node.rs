//! The two servers over a store: a node for the sessions on this machine, and
//! the hub that connects nodes.

use std::{
    collections::HashMap,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path as UrlPath, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::{
    config::Config,
    guide,
    link::{HttpHub, Link, Upstream},
    mcp,
    store::{self, Scope, Store, system_clock},
    version::{self, RELEASE, RELEASE_HEADER, Version},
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
    store: Arc<Store>,
    version: Version,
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
        if store.config().guide.enabled {
            let named = guide::named(&store.config().guide.file)?;
            // Written even when unused, so that it is current once it is used.
            let own = guide::install(state_dir)?;
            store = store.guided_by(named.unwrap_or(own));
        }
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
            router: router.layer(middleware::map_response(name_release)),
            link,
        })
    }

    /// Lets a test run a node with a sync version of another release.
    #[doc(hidden)]
    pub fn speaking(mut self, version: Version) -> Self {
        if let Some(link) = &mut self.link {
            link.hub_mut().version = version;
        }
        self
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
        Ok(Self {
            listener,
            store: Arc::new(store),
            version: Version::current(),
        })
    }

    /// Lets a test run a hub with a sync version of another release.
    #[doc(hidden)]
    pub fn speaking(mut self, version: Version) -> Self {
        self.version = version;
        self
    }

    pub fn address(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    pub async fn serve(self) -> Result<()> {
        let router = operator_routes()
            .route("/api/node", post(mint_node))
            .with_state(self.store.clone())
            .merge(exchange_routes(self.store, self.version))
            .layer(middleware::map_response(name_release));
        Ok(axum::serve(self.listener, router).await?)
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
    let store = Store::open(&state_dir.join(store::FILE), config, system_clock())?;
    let token = token_path(state_dir);
    if token.exists() {
        // A store of an earlier format may have been here, and clients read the file.
        let secret = std::fs::read_to_string(&token)
            .with_context(|| format!("cannot read {}", token.display()))?;
        store.adopt_mesh(secret.trim())?;
    } else {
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

/// Names the release on every answer, unless the exchange already has.
async fn name_release(mut response: Response) -> Response {
    response
        .headers_mut()
        .entry(RELEASE_HEADER)
        .or_insert(HeaderValue::from_static(RELEASE));
    response
}

/// The hub's side of the exchange with its nodes.
struct Exchange {
    store: Arc<Store>,
    version: Version,
    /// What each refused node credential was last logged with.
    refused: Mutex<HashMap<String, Option<Version>>>,
    /// Whether a v0.3 node with an unknown credential has been logged.
    told_of_unknown: AtomicBool,
}

fn exchange_routes(store: Arc<Store>, version: Version) -> Router {
    let exchange = Arc::new(Exchange {
        store,
        version,
        refused: Mutex::default(),
        told_of_unknown: AtomicBool::new(false),
    });
    let named = middleware::map_response_with_state(exchange.clone(), name_version);
    Router::new()
        .route("/api/exchange", get(greet).post(take_exchange))
        .route_layer(named)
        // Only v0.3 nodes ask here, and are refused.
        .route("/api/sync", post(refuse_old_node))
        .with_state(exchange)
}

async fn name_version(State(exchange): State<Arc<Exchange>>, mut response: Response) -> Response {
    exchange.version.name_in(response.headers_mut());
    response
}

impl Exchange {
    /// Whether a node of this version may exchange entries. Logs a refusal once
    /// per node and version, until the node has been fine again.
    fn admits(&self, node: &str, theirs: Option<&Version>) -> bool {
        let mut refused = self.refused.lock().unwrap_or_else(PoisonError::into_inner);
        if version::can_exchange(theirs, Some(&self.version)) {
            refused.remove(node);
            return true;
        }
        let theirs_now = theirs.cloned();
        if refused.insert(node.to_owned(), theirs_now.clone()) != Some(theirs_now) {
            let line = version::logged_by_hub(Some(node), theirs, &self.version);
            tracing::error!("{line}");
        }
        false
    }

    fn refusal(&self, theirs: Option<&Version>) -> Response {
        refused(version::told_to_node(theirs, Some(&self.version)))
    }
}

fn refused(error: String) -> Response {
    (StatusCode::CONFLICT, Json(json!({"error": error}))).into_response()
}

/// Tells a node the hub's version before it sends anything.
async fn greet(State(exchange): State<Arc<Exchange>>, headers: HeaderMap) -> Response {
    match exchange.store.authenticate(mcp::bearer(&headers)) {
        Ok(node) => {
            if let Some(theirs) = Version::named(&headers) {
                exchange.admits(&node, Some(&theirs));
            }
            let Version { sync, release } = &exchange.version;
            Json(json!({"sync_version": sync, "release": release})).into_response()
        }
        Err(error) => answer(Err(error)),
    }
}

/// The body of a node's request. Its size has no limit of its own, because one
/// entry can be larger than a batch. A refusal reads it too, unparsed, or the
/// node may never get the answer.
async fn body_of(body: axum::body::Body) -> Option<axum::body::Bytes> {
    axum::body::to_bytes(body, usize::MAX).await.ok()
}

/// Reads the body only once the node has shown its credential, and parses it
/// only if the versions are equal.
async fn take_exchange(State(exchange): State<Arc<Exchange>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let credential = mcp::bearer(&parts.headers);
    let node = match exchange.store.authenticate(credential) {
        Ok(node) => node,
        Err(error) => return answer(Err(error)),
    };
    let theirs = Version::named(&parts.headers);
    let admitted = exchange.admits(&node, theirs.as_ref());
    let Some(body) = body_of(body).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !admitted {
        return exchange.refusal(theirs.as_ref());
    }
    let request = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => {
            let error = format!("invalid exchange: {error}");
            return (StatusCode::BAD_REQUEST, Json(json!({"error": error}))).into_response();
        }
    };
    let patience = exchange.store.config().sync.max_silence / 2;
    let reply = exchange.store.answer(credential, request, patience).await;
    answer(reply.map(|reply| json!(reply)))
}

/// A v0.3 node logs the error of an answer that is no success. It gets the
/// version refusal even with a credential the hub does not take, because a hub
/// that moved from v0.3 has a new store and knows none.
async fn refuse_old_node(State(exchange): State<Arc<Exchange>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let known = match exchange.store.node_credential(mcp::bearer(&parts.headers)) {
        Ok(known) => known,
        Err(error) => return answer(Err(error)),
    };
    match &known {
        Some((node, _)) => {
            exchange.admits(node, None);
        }
        None if !exchange.told_of_unknown.swap(true, Ordering::Relaxed) => {
            let line = version::logged_by_hub(None, None, &exchange.version);
            tracing::error!("{line}");
        }
        None => {}
    }
    let mut error = version::told_to_node(None, Some(&exchange.version));
    if matches!(known, Some((_, false))) {
        body_of(body).await;
    } else {
        // Anyone can send this, so only so much of it is read before the answer.
        let most = exchange.store.config().sync.batch_bytes;
        let _ = axum::body::to_bytes(body, most).await;
        error.push_str(", and give it a new credential from the hub");
    }
    refused(error)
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
        .open(state_dir.join(store::FILE))
        .with_context(|| format!("cannot open the store in {}", state_dir.display()))?;
    let files = ["", "-wal", "-shm", "-journal"]
        .map(|suffix| state_dir.join(format!("{}{suffix}", store::FILE)));
    for file in files.into_iter().chain([token_path(state_dir)]) {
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

/// Writes a file whole or not at all.
pub(crate) fn replace_private(path: &Path, text: &str) -> Result<()> {
    let new = path.with_extension("new");
    if new.exists() {
        std::fs::remove_file(&new)?;
    }
    write_private(&new, text)?;
    Ok(std::fs::rename(new, path)?)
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
