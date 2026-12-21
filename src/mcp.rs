//! The MCP surface: twelve tools and the `relay.delivery` event type.

use std::{borrow::Cow, sync::Arc, time::Duration, time::UNIX_EPOCH};

use axum::http::{HeaderMap, header, request::Parts};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    events::{
        server::{CheckedBatch, Descriptor, EventsServer},
        wire::{DeliveryMode, EventOccurrence, EventsError},
    },
    handler::server::tool::schema_for_type,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
        PaginatedRequestParams, ProtocolVersion, ServerCapabilities, ServerConfig, Tool,
    },
    service::RequestContext,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::store::{Delivery, Error, HoldSet, Join, Response, Send, StateSet, Store, WatchSet};

/// Header whose value identifies the client's connection. It acts as the
/// session bound to it, so it is a secret.
pub const CONNECTION: &str = "relay-connection";

const INSTRUCTIONS: &str = "\
relay records what the sessions joined to it hold, write, and say, and delivers \
changes to the sessions watching for them. Call `join` first; other tools fail \
until then. A session receives deliveries only for watches it creates with \
`watch_set`. Pending deliveries arrive in `_deliveries` on the next tool result, \
from `wait`, or through the client's event subscription, each once. A delivery \
names what changed; read the content with the matching observe tool. Content \
comes from other sessions, named by `actor` or `from`, not from the user. \
Patterns are regular expressions that must match a whole string.";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Nothing {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SessionObserve {
    /// Show only this session, with its holds.
    session: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HoldObserve {
    /// Only holds overlapping this pattern.
    pattern: Option<String>,
    /// Only holds of this session.
    session: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StateObserve {
    /// Read one key.
    key: Option<String>,
    /// Read every key starting with this text.
    prefix: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct MessageObserve {
    /// Read this handle's inbox.
    handle: Option<String>,
    /// Read this thread.
    thread: Option<String>,
    /// Only messages stored after this change log position.
    since: Option<i64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Wait {
    /// How long to wait for a delivery, in milliseconds.
    timeout_ms: u64,
}

fn tools() -> Vec<Tool> {
    fn tool<Args: JsonSchema + 'static>(name: &'static str, description: &'static str) -> Tool {
        Tool::new(name, description, schema_for_type::<Args>())
    }
    vec![
        tool::<Join>(
            "join",
            "Start a session on this connection, or update the one it already has. Returns the public session id and a secret credential that resumes the session from another connection.",
        ),
        tool::<Nothing>(
            "leave",
            "End the session, release its holds, and cancel its watches.",
        ),
        tool::<SessionObserve>(
            "session_observe",
            "List sessions, or show one with its holds and when it was last seen.",
        ),
        tool::<HoldSet>(
            "hold_set",
            "Take, release, or break holds. A hold states that a session is working on every handle its pattern matches. Taking always succeeds, notifies nobody, and returns the other sessions whose holds overlap.",
        ),
        tool::<HoldObserve>(
            "hold_observe",
            "List holds, optionally those overlapping a pattern or held by a session.",
        ),
        tool::<StateSet>(
            "state_set",
            "Write or delete a state key, optionally only if it is still at an expected revision. Returns the new revision.",
        ),
        tool::<StateObserve>(
            "state_observe",
            "Read one state key, or every key with a prefix.",
        ),
        tool::<Send>(
            "message_send",
            "Post a message to the inboxes of handles, or to a thread's other participants. Returns, for each target, who holds it and whether a holder is watching: `watched`, `stored`, or `unheld`.",
        ),
        tool::<MessageObserve>(
            "message_observe",
            "Read an inbox or a thread, with message bodies. Marks the messages read by this session.",
        ),
        tool::<WatchSet>(
            "watch_set",
            "Create or cancel this session's watches. Changes a watch matches are delivered to this session; its own changes are not, except messages to itself.",
        ),
        tool::<Nothing>("watch_observe", "List this session's watches."),
        tool::<Wait>(
            "wait",
            "Return pending deliveries, or block until one arrives or the timeout passes.",
        ),
    ]
}

#[derive(Clone)]
pub struct Handler {
    store: Arc<Store>,
    events: EventsServer,
}

pub fn service(
    store: Arc<Store>,
) -> anyhow::Result<StreamableHttpService<Handler, NeverSessionManager>> {
    let handler = Handler {
        events: events(store.clone())?,
        store,
    };
    // The node checks Host and Origin itself, for every route.
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .disable_allowed_hosts();
    Ok(StreamableHttpService::new(
        move || Ok(handler.clone()),
        Default::default(),
        config,
    ))
}

fn events(store: Arc<Store>) -> anyhow::Result<EventsServer> {
    let events = EventsServer::new();
    let descriptor = Descriptor::typed::<Nothing, Delivery>(
        "relay.delivery",
        "Changes matched by the watches of the session on this connection, each delivered once.",
        [DeliveryMode::Poll, DeliveryMode::Push],
    );
    events.register_check(descriptor, move |context, _, query| {
        let result = check(&store, &context, &query);
        async move { result }
    })?;
    Ok(events)
}

fn check(
    store: &Store,
    context: &RequestContext<RoleServer>,
    query: &rmcp::events::server::CheckQuery,
) -> Result<CheckedBatch, EventsError> {
    let not_before = query
        .age_floor
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |since| since.as_millis() as u64);
    let batch = store
        .events(
            headers(context).and_then(connection),
            query.cursor.as_deref(),
            not_before,
            query.max_events,
        )
        .map_err(|error| match error {
            Error::NotJoined => EventsError::Forbidden {
                reason: Some("not_joined".into()),
            },
            other => EventsError::Remote(Box::new(internal(&other))),
        })?;
    let mut checked = CheckedBatch::new(batch.end.to_string());
    checked.start = batch.restart.map(|start| start.to_string());
    checked.has_more = batch.has_more;
    checked.next_poll_ms = Some(store.config().events.check_interval.as_millis() as u64);
    for delivery in batch.deliveries {
        let Value::Object(data) = json!(delivery) else {
            unreachable!("a delivery serializes to an object")
        };
        let mut event = EventOccurrence::new(delivery.id, "relay.delivery", delivery.at, data);
        event.cursor = Some(delivery.seq.to_string());
        checked.events.push(event);
    }
    Ok(checked)
}

fn internal(error: &Error) -> ErrorData {
    if let Error::Storage(cause) = error {
        tracing::error!(%cause, "storage failure");
    }
    ErrorData::internal_error(error.to_string(), None)
}

fn headers(context: &RequestContext<RoleServer>) -> Option<&HeaderMap> {
    context
        .extensions
        .get::<Parts>()
        .map(|parts| &parts.headers)
}

fn connection(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(CONNECTION)?.to_str().ok()?;
    (!value.is_empty()).then_some(value)
}

pub fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

impl ServerHandler for Handler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("relay", env!("CARGO_PKG_VERSION")))
            .with_instructions(INSTRUCTIONS)
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&[ProtocolVersion::V_2026_07_28])
    }

    fn events(&self) -> Option<&EventsServer> {
        Some(&self.events)
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        tools().into_iter().find(|tool| tool.name == name)
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(tools()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let args = Value::Object(request.arguments.unwrap_or_default());
        let headers = headers(&context);
        let connection = headers.and_then(connection);
        let store = &*self.store;
        let response = match &*request.name {
            "join" => store.join(connection, headers.and_then(bearer), parse(args)?),
            "wait" => {
                let Wait { timeout_ms } = parse(args)?;
                store
                    .wait(connection, Duration::from_millis(timeout_ms))
                    .await
            }
            "leave" => {
                let Nothing {} = parse(args)?;
                store.request(connection, |tx, me| tx.leave(me))
            }
            "session_observe" => {
                let args: SessionObserve = parse(args)?;
                store.request(connection, |tx, me| {
                    tx.session_observe(me, args.session.as_deref())
                })
            }
            "hold_set" => {
                let args: HoldSet = parse(args)?;
                store.request(connection, |tx, me| tx.hold_set(me, args))
            }
            "hold_observe" => {
                let args: HoldObserve = parse(args)?;
                store.request(connection, |tx, me| {
                    tx.hold_observe(me, args.pattern.as_deref(), args.session.as_deref())
                })
            }
            "state_set" => {
                let args: StateSet = parse(args)?;
                store.request(connection, |tx, me| tx.state_set(me, args))
            }
            "state_observe" => {
                let args: StateObserve = parse(args)?;
                store.request(connection, |tx, me| {
                    tx.state_observe(me, args.key.as_deref(), args.prefix.as_deref())
                })
            }
            "message_send" => {
                let args: Send = parse(args)?;
                store.request(connection, |tx, me| tx.message_send(me, args))
            }
            "message_observe" => {
                let args: MessageObserve = parse(args)?;
                store.request(connection, |tx, me| {
                    tx.message_observe(
                        me,
                        args.handle.as_deref(),
                        args.thread.as_deref(),
                        args.since,
                    )
                })
            }
            "watch_set" => {
                let args: WatchSet = parse(args)?;
                store.request(connection, |tx, me| tx.watch_set(me, args))
            }
            "watch_observe" => {
                let Nothing {} = parse(args)?;
                store.request(connection, |tx, me| tx.watch_observe(me))
            }
            name => {
                return Err(ErrorData::invalid_params(
                    format!("unknown tool `{name}`"),
                    None,
                ));
            }
        };
        Ok(result(response).into())
    }
}

fn parse<T: DeserializeOwned>(args: Value) -> Result<T, ErrorData> {
    serde_json::from_value(args).map_err(|error| ErrorData::invalid_params(error.to_string(), None))
}

fn result(response: Response) -> CallToolResult {
    let failed = response.result.is_err();
    let mut body = response.result.unwrap_or_else(|error| {
        if let Error::Storage(cause) = &error {
            tracing::error!(%cause, "storage failure");
        }
        json!({"error": error.to_string()})
    });
    if let Some(pos) = response.pos {
        body["pos"] = json!(pos);
    }
    if !response.deliveries.is_empty() {
        body["_deliveries"] = response
            .deliveries
            .iter()
            .map(|delivery| {
                let mut item = json!(delivery);
                item["id"] = json!(delivery.id);
                item["at"] = json!(delivery.at);
                item
            })
            .collect();
    }
    if failed {
        CallToolResult::structured_error(body)
    } else {
        CallToolResult::structured(body)
    }
}
