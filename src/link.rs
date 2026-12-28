//! A node's connection to its hub: one task that exchanges entries for as long
//! as the node runs, and the requests that wait for it.

use std::{collections::VecDeque, future::Future, sync::Arc, sync::RwLock, time::Duration};

use reqwest::{StatusCode, header::HeaderMap};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::{
    store::{
        Caller, Cas, Entry, Error, HoldSet, HoldSetResult, Reply, Request, Response, Result, Scope,
        Session, StateSet, StateSetResult, Store, Tx, Verdict,
    },
    version::{self, Version},
};

const CATCHING_UP: &str = "this node has reached its hub and is still catching up with it";

/// The store's side of the link.
pub struct Upstream {
    /// What the node credential lets sessions here read and write.
    pub scope: Scope,
    asks: mpsc::UnboundedSender<Ask>,
    /// Why the node is out of step with the hub, if it is.
    trouble: RwLock<Option<String>>,
}

/// What requests wait for.
enum Ask {
    /// The hub has everything written here, and this store everything there.
    Settle(oneshot::Sender<()>),
    Cas(Box<PendingCas>),
}

struct PendingCas {
    cas: Cas,
    /// Whether the hub may have applied it without our hearing so.
    sent: bool,
    answer: oneshot::Sender<Result<Entry>>,
}

/// The waiting requests, for the task that answers them.
pub struct Asks(mpsc::UnboundedReceiver<Ask>);

impl Upstream {
    pub fn new(scope: Scope) -> (Self, Asks) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let upstream = Self {
            scope,
            asks: sender,
            trouble: RwLock::new(Some("this node has not reached its hub yet".into())),
        };
        (upstream, Asks(receiver))
    }

    fn trouble(&self) -> Option<String> {
        let trouble = self.trouble.read();
        trouble
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Whether this changed anything.
    fn set_trouble(&self, trouble: Option<String>) -> bool {
        let mut current = self
            .trouble
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let changed = *current != trouble;
        *current = trouble;
        changed
    }
}

impl Store {
    /// Why the store may lack what its hub has, if it is not its own authority.
    pub(crate) fn incomplete(&self) -> Option<String> {
        self.upstream()?.trouble()
    }

    /// Changes holds. Takes reach the hub before the reply, so of two sessions
    /// taking at once the later one always sees the earlier one's hold.
    pub async fn hold_set(&self, caller: Caller<'_>, args: Result<HoldSet>) -> Response {
        let args = match args {
            Ok(args) => args,
            Err(error) => return self.request(caller, |_, _| Err(error)),
        };
        let reply = |tx: &mut Tx<'_>, me: &Session, (released, broken), why: Option<String>| {
            let taken = tx.taken(me, &args.take, why)?;
            Ok(serde_json::to_value(HoldSetResult {
                taken,
                released,
                broken,
            })?)
        };
        let Some(upstream) = self.upstream().filter(|_| !args.take.is_empty()) else {
            return self.request(caller, |tx, me| {
                let result = tx.hold_set(me, &args)?;
                reply(tx, me, result, None)
            });
        };
        let written = self.begin(caller, |tx, me| tx.hold_set(me, &args));
        let why = match written {
            Ok(_) => upstream.settle().await,
            Err(_) => None,
        };
        self.request(caller, |tx, me| reply(tx, me, written?, why))
    }

    /// Writes state. With `expected_rev` the hub decides, if there is one.
    pub async fn state_set(&self, caller: Caller<'_>, args: Result<StateSet>) -> Response {
        let args = match args {
            Ok(args) => args,
            Err(error) => return self.request(caller, |_, _| Err(error)),
        };
        let (Some(upstream), Some(expected_rev)) = (self.upstream(), args.expected_rev.clone())
        else {
            return self.request(caller, |tx, me| tx.state_set(me, args));
        };
        let decided = match self.begin(caller, |tx, me| {
            let entry = tx.state_draft(me, args)?;
            Ok(Cas {
                may_read: tx.may_read(&me.scope, "state", &entry.key)?,
                entry,
                expected_rev,
            })
        }) {
            Ok(cas) => upstream.compare_and_set(cas).await,
            Err(error) => Err(error),
        };
        self.request(caller, |_, _| {
            let entry = decided?;
            Ok(serde_json::to_value(StateSetResult {
                key: entry.key,
                id: entry.id,
            })?)
        })
    }
}

impl Upstream {
    /// Waits until hub and node have each other's entries. Says why if they
    /// cannot now.
    async fn settle(&self) -> Option<String> {
        if let Some(trouble) = self.trouble() {
            return Some(trouble);
        }
        let (sender, receiver) = oneshot::channel();
        if self.asks.send(Ask::Settle(sender)).is_ok() && receiver.await.is_ok() {
            return None;
        }
        Some(
            self.trouble()
                .unwrap_or_else(|| "this node is stopping".into()),
        )
    }

    async fn compare_and_set(&self, cas: Cas) -> Result<Entry> {
        if let Some(trouble) = self.trouble() {
            return Err(not_decided(&trouble));
        }
        let (answer, receiver) = oneshot::channel();
        let ask = Ask::Cas(Box::new(PendingCas {
            cas,
            sent: false,
            answer,
        }));
        let stopped = || not_decided("this node is stopping");
        self.asks.send(ask).map_err(|_| stopped())?;
        receiver.await.map_err(|_| stopped())?
    }
}

fn not_decided(trouble: &str) -> Error {
    Error::Refused(format!(
        "`expected_rev` needs the hub: {trouble}; nothing was written"
    ))
}

/// How a node reaches its hub. Errors say what went wrong, in words for the
/// operator and for the agents whose results are incomplete because of it.
pub trait Hub: Send + Sync + 'static {
    /// Makes sure the hub can be sent entries. Comes first on every connection.
    fn greet(&self) -> impl Future<Output = std::result::Result<(), String>> + Send;

    fn exchange(
        &self,
        request: &Request,
    ) -> impl Future<Output = std::result::Result<Reply, String>> + Send;
}

pub struct HttpHub {
    client: reqwest::Client,
    url: String,
    credential: String,
    pub(crate) version: Version,
}

/// The hub's answer to one HTTP request.
struct Answer {
    status: StatusCode,
    version: Option<Version>,
    body: Vec<u8>,
}

impl HttpHub {
    /// Gives up on an answer after `max_silence`.
    pub fn new(url: &str, credential: String, max_silence: Duration) -> reqwest::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder().timeout(max_silence).build()?,
            url: format!("{}/api/exchange", url.trim_end_matches('/')),
            credential,
            version: Version::current(),
        })
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> std::result::Result<Answer, String> {
        let unreachable = |_| "the hub cannot be reached".to_owned();
        let mut named = HeaderMap::new();
        self.version.name_in(&mut named);
        let request = request.headers(named).bearer_auth(&self.credential);
        let response = request.send().await.map_err(unreachable)?;
        Ok(Answer {
            status: response.status(),
            version: Version::named(response.headers()),
            body: response.bytes().await.map_err(unreachable)?.into(),
        })
    }

    /// Refuses an answer from a hub whose sync version is not this node's.
    fn require_same(&self, hub: Option<&Version>) -> std::result::Result<(), String> {
        let Some(hub) = hub else {
            return Err("the hub's answer is invalid: it names no sync version".into());
        };
        let node = Some(&self.version);
        match version::can_exchange(node, Some(hub)) {
            true => Ok(()),
            false => Err(version::told_to_node(node, Some(hub))),
        }
    }
}

fn refusal(answer: &Answer) -> String {
    let body: Value = serde_json::from_slice(&answer.body).unwrap_or_default();
    let reason = body["error"].as_str().unwrap_or("no reason given");
    format!("the hub answered {}: {reason}", answer.status)
}

impl Hub for HttpHub {
    async fn greet(&self) -> std::result::Result<(), String> {
        let answer = self.send(self.client.get(&self.url)).await?;
        // v0.3 has no such path. No other failure may be taken for that.
        if matches!(
            answer.status,
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
        ) {
            return Err(version::told_to_node(Some(&self.version), None));
        }
        if !answer.status.is_success() {
            return Err(refusal(&answer));
        }
        self.require_same(answer.version.as_ref())
    }

    async fn exchange(&self, request: &Request) -> std::result::Result<Reply, String> {
        let answer = self.send(self.client.post(&self.url).json(request)).await?;
        // The hub may have changed since it was greeted.
        if answer.status.is_success() || answer.status == StatusCode::CONFLICT {
            self.require_same(answer.version.as_ref())?;
        }
        if !answer.status.is_success() {
            return Err(refusal(&answer));
        }
        serde_json::from_slice(&answer.body)
            .map_err(|error| format!("the hub's answer is invalid: {error}"))
    }
}

pub struct Link<H> {
    store: Arc<Store>,
    hub: H,
    asks: Asks,
    settles: Vec<oneshot::Sender<()>>,
    cas: VecDeque<PendingCas>,
    /// The trouble last logged since the node was in step.
    logged: Option<String>,
}

impl<H: Hub> Link<H> {
    pub fn new(store: Arc<Store>, hub: H, asks: Asks) -> Self {
        Self {
            store,
            hub,
            asks,
            settles: Vec::new(),
            cas: VecDeque::new(),
            logged: None,
        }
    }

    pub(crate) fn hub_mut(&mut self) -> &mut H {
        &mut self.hub
    }

    /// Exchanges entries for ever, pausing longer after each failure in a row.
    pub async fn run(mut self) {
        let longest = self.store.config().node.reconnect_backoff_max;
        let shortest = longest / 64;
        let mut pause = shortest;
        loop {
            let trouble = self.talk(|| pause = shortest).await;
            self.fail(&trouble);
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(longest);
        }
    }

    /// Exchanges entries until something goes wrong, and says what.
    async fn talk(&mut self, mut in_step: impl FnMut()) -> String {
        let store = self.store.clone();
        let mut checked = false;
        let mut settled = false;
        let mut restarted = false;
        if let Err(trouble) = self.hub.greet().await {
            return trouble;
        }
        // Whatever kept the node from its hub no longer does.
        if let Some(upstream) = store.upstream() {
            upstream.set_trouble(Some(CATCHING_UP.into()));
        }
        loop {
            // Listen before looking, so a write in between is not missed.
            let written = store.appended();
            tokio::pin!(written);
            written.as_mut().enable();
            while let Ok(ask) = self.asks.0.try_recv() {
                self.accept(ask);
            }

            let mut request = match store.outgoing() {
                Ok(request) => request,
                Err(error) => return format!("cannot read what to send: {error}"),
            };
            request.check = request.done && !checked;
            if request.done
                && let Some(pending) = self.cas.front_mut()
            {
                pending.sent = true;
                request.cas = Some(pending.cas.clone());
            }
            let waiting = !self.settles.is_empty() || request.cas.is_some();
            let answer = if settled && request.entries.is_empty() && !waiting {
                request.wait_ms = (store.config().sync.max_silence / 2).as_millis() as u64;
                tokio::select! {
                    answer = self.hub.exchange(&request) => answer,
                    () = written => continue,
                    Some(ask) = self.asks.0.recv() => {
                        self.accept(ask);
                        continue;
                    }
                }
            } else {
                self.hub.exchange(&request).await
            };
            let mut reply = match answer {
                Ok(reply) => reply,
                Err(trouble) => return trouble,
            };

            let (restart, later) = (reply.restart, reply.later.take());
            let verdict = reply.cas.clone();
            settled = request.done && !reply.more && !reply.resend && later.is_none();
            checked = checked || request.check;
            match store.absorb(&request, reply) {
                Ok(absorbed) => {
                    settled = settled && !absorbed.reread;
                    for report in absorbed.reports {
                        tracing::error!("{report}");
                    }
                }
                Err(error) => return format!("cannot store what the hub sent: {error}"),
            }
            if restart {
                let trouble = "this node is catching up with a hub that does not know it";
                if restarted {
                    return trouble.into();
                }
                restarted = true;
                if let Some(upstream) = store.upstream() {
                    upstream.set_trouble(Some(trouble.into()));
                }
                continue;
            }
            if let Some(verdict) = verdict
                && let Err(trouble) = self.decide(verdict)
            {
                return trouble;
            }
            if let Some(reason) = later {
                return format!("the hub refuses entries of this node: {reason}");
            }
            if settled {
                restarted = false;
                in_step();
                self.logged = None;
                if let Some(upstream) = store.upstream()
                    && upstream.set_trouble(None)
                {
                    tracing::info!("in step with the hub");
                }
                for settle in self.settles.drain(..) {
                    let _ = settle.send(());
                }
            }
        }
    }

    fn accept(&mut self, ask: Ask) {
        match ask {
            Ask::Settle(sender) => self.settles.push(sender),
            Ask::Cas(pending) => self.cas.push_back(*pending),
        }
    }

    /// Answers the compare-and-set at the front of the queue.
    fn decide(&mut self, verdict: Verdict) -> std::result::Result<(), String> {
        let Some(mut pending) = self.cas.pop_front() else {
            return Ok(());
        };
        let answer = match verdict {
            Verdict::Applied => Ok(pending.cas.entry),
            Verdict::Refused(reason) => Err(Error::Refused(reason)),
            Verdict::Behind => {
                pending.sent = false;
                let stamped = self.store.restamp(&mut pending.cas.entry);
                self.cas.push_front(pending);
                return stamped.map_err(|error| format!("cannot stamp an entry: {error}"));
            }
        };
        let _ = pending.answer.send(answer);
        Ok(())
    }

    /// Lets every waiting request know that the hub is out of reach.
    fn fail(&mut self, trouble: &str) {
        if let Some(upstream) = self.store.upstream() {
            upstream.set_trouble(Some(trouble.to_owned()));
        }
        if self.logged.as_deref() != Some(trouble) {
            tracing::error!("out of step with the hub: {trouble}");
            self.logged = Some(trouble.to_owned());
        }
        while let Ok(ask) = self.asks.0.try_recv() {
            self.accept(ask);
        }
        self.settles.clear();
        for pending in self.cas.drain(..) {
            let error = if pending.sent {
                Error::Refused(format!(
                    "{trouble}; whether `{}` was written is unknown, read it again once reads are complete",
                    pending.cas.entry.key
                ))
            } else {
                not_decided(trouble)
            };
            let _ = pending.answer.send(Err(error));
        }
    }
}
