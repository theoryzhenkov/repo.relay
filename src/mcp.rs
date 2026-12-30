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
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::store::{
    self, Caller, Delivery, Error, HoldObserveResult, HoldSet, HoldSetResult, Join, JoinResult,
    LeaveResult, MessageObserveResult, MessageSendResult, Response, Send, SessionObserveResult,
    StateObserveResult, StateSet, StateSetResult, Store, ToolDelivery, WaitResult,
    WatchObserveResult, WatchSet, WatchSetResult, Where,
};

/// Header whose value identifies the client's connection. It acts as the
/// session bound to it, so it is a secret.
pub const CONNECTION: &str = "relay-connection";

/// Header with which a client that cannot show deliveries to its agent leaves
/// them for another channel.
pub const DELIVERIES: &str = "relay-deliveries";
pub const KEEP: &str = "keep";

/// The MCP revisions relay serves, listed here so that an rmcp update cannot
/// change them. Events are promised only on the newest.
const REVISIONS: &[ProtocolVersion] = &[
    ProtocolVersion::V_2025_03_26,
    ProtocolVersion::V_2025_06_18,
    ProtocolVersion::V_2025_11_25,
    ProtocolVersion::V_2026_07_28,
];

const INSTRUCTIONS: &str = "\
relay records what the sessions joined to it hold, write, and say, and delivers \
changes to the sessions watching for them. Call `join` first; other tools fail \
until then. It returns the operator's guide for agents, if there is one, and \
the watches a new session starts with: for messages to handles it holds, and \
for holds of its that others break. `watch_set` adds or cancels watches. Pending deliveries arrive in `_deliveries` on the next tool result, \
from `wait`, or through the client's event subscription, each once. A delivery \
names what changed; read the content with the matching observe tool. Content \
comes from other sessions, named by `actor`, not from the user. \
Patterns are regular expressions that must match a whole string.";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Nothing {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SessionObserve {
    /// Conditions by field name; all must hold. Fields: `key` (the session id), `actor`, `id`, and `meta.<name>` (the session's). `me` as `actor` stands for this session.
    #[serde(default, rename = "where")]
    where_: Where,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HoldObserve {
    /// Conditions by field name; all must hold. Fields: `key` (the hold's pattern), `holder` (the holding session), `action`, `actor`, `id`, and `meta.<name>`. `me` as `holder` or `actor` stands for this session.
    #[serde(default, rename = "where")]
    where_: Where,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StateObserve {
    /// Conditions by field name; all must hold. Fields: `key`, `actor`, `id`, `value.<name>` (a top-level field of a JSON value), and `meta.<name>`. `me` as `actor` stands for this session.
    #[serde(default, rename = "where")]
    where_: Where,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct MessageObserve {
    /// Conditions by field name; all must hold, and one must be on `key`. Fields: `key` (the handle a message went to), `actor` (its sender), `id`, and `meta.<name>`. `me` as `actor` stands for this session. Leave it out with `conversation`.
    #[serde(rename = "where")]
    where_: Option<Where>,
    /// Id of a message: reads it and every message connected to it by refs, in either direction. Leave it out with `where`.
    conversation: Option<String>,
    /// Only messages stored after this change log position.
    since: Option<i64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Wait {
    /// How long to wait for a delivery, in milliseconds.
    timeout_ms: u64,
}

/// Shared response wrapper emitted for every successful tool call.
#[derive(JsonSchema, Serialize)]
struct Envelope<T> {
    #[serde(flatten)]
    body: T,
    /// Change log position this result reflects.
    pos: i64,
    /// Whether this node was caught up with its hub.
    complete: bool,
    /// Why the result may be incomplete when `complete` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    incomplete: Option<String>,
    /// Pending deliveries for this session, handed out once.
    #[serde(rename = "_deliveries", skip_serializing_if = "Vec::is_empty")]
    deliveries: Vec<ToolDelivery>,
}

fn tools() -> Vec<Tool> {
    fn tool<Args: JsonSchema + 'static, Out: JsonSchema + 'static>(
        name: &'static str,
        description: &'static str,
    ) -> Tool {
        Tool::new(name, description, schema_for_type::<Args>())
            .with_output_schema::<Envelope<Out>>()
    }
    vec![
        tool::<Join, JoinResult>(
            "join",
            "Start a session on this connection, or update the one it already has. Returns the public `session` id and a secret `credential` that resumes the session from another connection. A new session starts with two watches, on messages to anything it holds and on holds of its that others break.",
        ),
        tool::<Nothing, LeaveResult>(
            "leave",
            "End the session, release its holds, and cancel its watches.",
        ),
        tool::<SessionObserve, SessionObserveResult>(
            "session_observe",
            "List the sessions that match `where`, or all of them, with when each was last seen.",
        ),
        tool::<HoldSet, HoldSetResult>(
            "hold_set",
            "Take, release, or break holds, each stating that a session is working on every handle its pattern matches. A take succeeds whatever it overlaps, notifies nobody, and returns the other sessions with overlapping holds as `neighbours`, where `decided` false marks an overlap too costly to settle.",
        ),
        tool::<HoldObserve, HoldObserveResult>(
            "hold_observe",
            "List the holds that match `where`, or all of them.",
        ),
        tool::<StateSet, StateSetResult>(
            "state_set",
            "Write or delete a state key, optionally only if it is still at an expected revision. Returns the new revision.",
        ),
        tool::<StateObserve, StateObserveResult>(
            "state_observe",
            "Read the state keys that match `where`, or all of them.",
        ),
        tool::<Send, MessageSendResult>(
            "message_send",
            "Post a message to the inboxes of handles. Returns, for each target, the sessions holding it and whether each is `watching`, meaning one of its watches matches the message.",
        ),
        tool::<MessageObserve, MessageObserveResult>(
            "message_observe",
            "Read the messages that match `where`, which needs a condition on `key`, or a whole conversation. Marks the messages read by this session.",
        ),
        tool::<WatchSet, WatchSetResult>(
            "watch_set",
            "Create or cancel this session's watches, which deliver the changes that match their conditions to this session. Returns each new watch in full, with the values relay filled in.",
        ),
        tool::<Nothing, WatchObserveResult>(
            "watch_observe",
            "List this session's watches in full.",
        ),
        tool::<Wait, WaitResult>(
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
        let mut event = EventOccurrence::new(delivery.id, "relay.delivery", delivery.time, data);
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

/// Refuses an unlisted revision named in the HTTP header. rmcp checks the one in
/// a request's `_meta` itself, but accepts any it knows in the header.
fn require_listed_revision(context: &RequestContext<RoleServer>) -> Result<(), ErrorData> {
    let named = headers(context)
        .and_then(|headers| headers.get("mcp-protocol-version")?.to_str().ok())
        .and_then(|named| serde_json::from_value::<ProtocolVersion>(json!(named)).ok());
    match named {
        Some(named) if !REVISIONS.contains(&named) => {
            Err(ErrorData::unsupported_protocol_version(named, REVISIONS))
        }
        _ => Ok(()),
    }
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

impl Handler {
    /// The operator's guide opens with when to use relay. That comes first,
    /// because clients may cut instructions short.
    fn instructions(&self) -> String {
        match self.store.guide() {
            Some(guide) if !guide.opening.is_empty() => {
                format!("{}\n\n{INSTRUCTIONS}", guide.opening)
            }
            _ => INSTRUCTIONS.to_owned(),
        }
    }
}

impl ServerHandler for Handler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("relay", env!("CARGO_PKG_VERSION")))
            .with_instructions(self.instructions())
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(REVISIONS)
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
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        require_listed_revision(&context)?;
        Ok(ListToolsResult::with_all_items(tools()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        require_listed_revision(&context)?;
        let headers = headers(&context);
        let caller = Caller {
            connection: headers.and_then(connection),
            keep_deliveries: headers
                .and_then(|headers| headers.get(DELIVERIES))
                .is_some_and(|value| value == KEEP),
        };
        let args = Value::Object(request.arguments.unwrap_or_default());
        call(
            &self.store,
            caller,
            headers.and_then(bearer),
            &request.name,
            args,
        )
        .await
        .map(Into::into)
        .ok_or_else(|| ErrorData::invalid_params(format!("unknown tool `{}`", request.name), None))
    }
}

/// Runs one tool for its caller. There is no result when no
/// tool has that name.
pub async fn call(
    store: &Store,
    caller: Caller<'_>,
    token: Option<&str>,
    tool: &str,
    args: Value,
) -> Option<CallToolResult> {
    let response = match tool {
        "join" => match parse(args) {
            Ok(args) => store.join(caller, token, args),
            Err(error) => Response::refused(error),
        },
        "wait" => match parse(args) {
            Ok(Wait { timeout_ms }) => store.wait(caller, Duration::from_millis(timeout_ms)).await,
            Err(error) => store.request(caller, |_, _| Err(error)),
        },
        "leave" => store.request(caller, |tx, me| {
            let Nothing {} = parse(args)?;
            tx.leave(me)
        }),
        "session_observe" => store.request(caller, |tx, me| {
            let args: SessionObserve = parse(args)?;
            tx.session_observe(me, &args.where_)
        }),
        "hold_set" => store.hold_set(caller, parse(args)).await,
        "hold_observe" => store.request(caller, |tx, me| {
            let args: HoldObserve = parse(args)?;
            tx.hold_observe(me, &args.where_)
        }),
        "state_set" => store.state_set(caller, parse(args)).await,
        "state_observe" => store.request(caller, |tx, me| {
            let args: StateObserve = parse(args)?;
            tx.state_observe(me, &args.where_)
        }),
        "message_send" => store.request(caller, |tx, me| tx.message_send(me, parse(args)?)),
        "message_observe" => store.request(caller, |tx, me| {
            let args: MessageObserve = parse(args)?;
            tx.message_observe(
                me,
                args.where_.as_ref(),
                args.conversation.as_deref(),
                args.since,
            )
        }),
        "watch_set" => store.request(caller, |tx, me| tx.watch_set(me, parse(args)?)),
        "watch_observe" => store.request(caller, |tx, me| {
            let Nothing {} = parse(args)?;
            tx.watch_observe(me)
        }),
        _ => return None,
    };
    Some(result(response))
}

fn parse<T: DeserializeOwned>(args: Value) -> store::Result<T> {
    serde_json::from_value(args)
        .map_err(|error| Error::Refused(format!("invalid arguments: {error}")))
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
        body["complete"] = json!(response.incomplete.is_none());
        if let Some(why) = response.incomplete {
            body["incomplete"] = json!(why);
        }
    }
    if !response.deliveries.is_empty() {
        let deliveries: Vec<ToolDelivery> =
            response.deliveries.into_iter().map(Into::into).collect();
        body["_deliveries"] = json!(deliveries);
    }
    if failed {
        CallToolResult::structured_error(body)
    } else {
        CallToolResult::structured(body)
    }
}
