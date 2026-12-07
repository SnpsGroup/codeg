//! Per-conversation AMQP inbox.
//!
//! A conversation can subscribe to an ephemeral RabbitMQ queue. Whatever an
//! external publisher sends there is **never** handed to the agent directly: it
//! is validated, parked as a pending card, and only becomes a prompt after a
//! person approves it in the UI.
//!
//! Trust model (see `docs/inbound-queue.md`):
//!   * the publisher is authenticated by the broker — we require the AMQP
//!     `user-id` property, which RabbitMQ only accepts when it equals the
//!     connection's authenticated user;
//!   * every delivery is untrusted input and goes through [`classify`];
//!   * the queue is `exclusive`, so the broker deletes it when this process
//!     dies, whatever the reason;
//!   * replies go only to the `reply-to` of a message a person approved — the
//!     model names a message id, never a destination.
//!
//! Nothing here is persisted: subscriptions end with the process.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{
    Acker, BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ExchangeKind,
};
use serde::Serialize;

use crate::app_error::AppCommandError;
use crate::web::event_bridge::{emit_event, EventEmitter};

/// Fired whenever a subscription, its pending cards or its sent replies change.
/// The payload only names the conversation; clients re-read via `list`.
pub const INBOUND_QUEUE_CHANGED_EVENT: &str = "inbound-queue://changed";

/// Every broker object codeg owns lives under this prefix, so one permission
/// regex (`^codeg\..*`) covers it and publishers can be denied `configure`.
const NAME_PREFIX: &str = "codeg.";
const ADDRESS_PREFIX: &str = "codeg.s.";
pub const DISCOVERY_EXCHANGE: &str = "codeg.discovery";
const KIND_DISCOVER: &str = "codeg.discover";
const KIND_DISCOVER_REPLY: &str = "codeg.discover.reply";
const KIND_REPLY: &str = "codeg.reply";

pub const MAX_BODY_BYTES: usize = 16 * 1024;
/// Unacked deliveries the broker hands us per subscription — and therefore the
/// most cards one conversation can have pending. The rest waits in the queue.
const PREFETCH: u16 = 20;
const QUEUE_MAX_LENGTH: i32 = 50;
const QUEUE_MESSAGE_TTL_MS: i32 = 60 * 60 * 1000;
/// Approved messages that can still be replied to, and sent replies kept for
/// display, per subscription.
const KEEP_RECENT: usize = 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Every other broker call. lapin has no deadlines of its own: a broker that
/// accepted the connection and then stalls would hold the caller forever.
const BROKER_TIMEOUT: Duration = Duration::from_secs(5);

// ── Pure, broker-independent core ───────────────────────────────────────────

/// The properties of a delivery that matter to us, detached from lapin so the
/// trust boundary is testable without a broker.
#[derive(Debug, Default, Clone, Copy)]
pub struct RawDelivery<'a> {
    pub user_id: Option<&'a str>,
    pub content_type: Option<&'a str>,
    pub kind: Option<&'a str>,
    pub reply_to: Option<&'a str>,
    pub correlation_id: Option<&'a str>,
    pub body: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyTarget {
    pub reply_to: String,
    pub correlation_id: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Classified {
    /// A message for a person to approve or reject.
    Message {
        sender: String,
        text: String,
        /// Hidden characters were removed from the body.
        sanitized: bool,
        reply: Option<ReplyTarget>,
    },
    /// A discovery request; answered automatically, never shown as a card.
    Discover(ReplyTarget),
    Reject(&'static str),
}

/// A `reply-to` we are willing to publish to. Refusing our own namespace keeps
/// a publisher from bouncing text off codeg into another session's inbox, where
/// it would arrive carrying codeg's (trusted-looking) user id.
fn reply_target(raw: &RawDelivery) -> Result<Option<ReplyTarget>, &'static str> {
    let Some(reply_to) = raw.reply_to else {
        return Ok(None);
    };
    if reply_to.is_empty() || reply_to.starts_with(NAME_PREFIX) {
        return Err("reply_to is empty or inside the codeg namespace");
    }
    Ok(Some(ReplyTarget {
        reply_to: reply_to.to_string(),
        correlation_id: raw.correlation_id.map(str::to_string),
    }))
}

/// Characters that could make a card (or the prompt built from it) read
/// differently from what the model receives: control characters other than
/// newline/tab, every format (`Cf`) character — bidi overrides, zero-width
/// characters including ZWJ, soft hyphen — the whole tag block (invisible
/// "ASCII smuggling"), and the line/paragraph separators.
fn is_hidden(c: char) -> bool {
    match c {
        '\n' | '\t' => false,
        // The `Cf` general category, as of Unicode 16.
        '\u{00AD}'
        | '\u{0600}'..='\u{0605}'
        | '\u{061C}'
        | '\u{06DD}'
        | '\u{070F}'
        | '\u{0890}'..='\u{0891}'
        | '\u{08E2}'
        | '\u{180E}'
        | '\u{200B}'..='\u{200F}'
        | '\u{202A}'..='\u{202E}'
        | '\u{2060}'..='\u{206F}'
        | '\u{FEFF}'
        | '\u{FFF9}'..='\u{FFFB}'
        | '\u{110BD}'
        | '\u{110CD}'
        | '\u{13430}'..='\u{1343F}'
        | '\u{1BCA0}'..='\u{1BCA3}'
        | '\u{1D173}'..='\u{1D17A}'
        // Tag block, assigned or not.
        | '\u{E0000}'..='\u{E007F}'
        | '\u{2028}'
        | '\u{2029}' => true,
        c => c.is_control(),
    }
}

/// Drop every [`is_hidden`] character.
pub fn sanitize_text(input: &str) -> String {
    input.chars().filter(|&c| !is_hidden(c)).collect()
}

/// Whether [`sanitize_text`] removes anything a reader should be told about.
/// Carriage returns are not: CRLF line endings are ordinary.
fn hides_text(input: &str) -> bool {
    input.chars().any(|c| c != '\r' && is_hidden(c))
}

/// The trust boundary: decide what one delivery is. Everything that is not
/// plainly acceptable is rejected.
pub fn classify(raw: &RawDelivery) -> Classified {
    // Set by the publisher but verified by the broker against the connection's
    // authenticated user. Without it the sender is anonymous to us.
    let sender: String = sanitize_text(raw.user_id.unwrap_or_default())
        .chars()
        .filter(|c| *c != '\n' && *c != '\t')
        .collect();
    if sender.is_empty() {
        return Classified::Reject("missing user_id");
    }

    if let Some(kind) = raw.kind.filter(|k| k.starts_with(NAME_PREFIX)) {
        if kind != KIND_DISCOVER {
            return Classified::Reject("reserved message type");
        }
        return match reply_target(raw) {
            Ok(Some(target)) => Classified::Discover(target),
            Ok(None) => Classified::Reject("discover without reply_to"),
            Err(reason) => Classified::Reject(reason),
        };
    }

    let mime = raw
        .content_type
        .and_then(|ct| ct.split(';').next())
        .map(|m| m.trim().to_ascii_lowercase());
    if mime.as_deref() != Some("text/plain") {
        return Classified::Reject("content_type is not text/plain");
    }
    if raw.body.len() > MAX_BODY_BYTES {
        return Classified::Reject("body too large");
    }
    let Ok(body) = std::str::from_utf8(raw.body) else {
        return Classified::Reject("body is not UTF-8");
    };
    let text = sanitize_text(body);
    if text.trim().is_empty() {
        return Classified::Reject("empty body");
    }
    match reply_target(raw) {
        Ok(reply) => Classified::Message {
            sender,
            text,
            sanitized: hides_text(body),
            reply,
        },
        Err(reason) => Classified::Reject(reason),
    }
}

/// `amqps://` anywhere; plaintext `amqp://` only to this machine. Credentials
/// are added here, from the secret store — never accepted inside the URL.
pub fn build_broker_uri(url: &str, username: &str, password: &str) -> Result<String, String> {
    let mut parsed = url::Url::parse(url.trim()).map_err(|e| format!("invalid broker URL: {e}"))?;
    let host = parsed
        .host_str()
        .ok_or("broker URL has no host")?
        .trim_matches(|c| c == '[' || c == ']')
        .to_string();
    match parsed.scheme() {
        "amqps" => {}
        "amqp" => {
            let loopback = host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if !loopback {
                return Err("plaintext amqp:// is only allowed for localhost; use amqps://".into());
            }
        }
        other => return Err(format!("unsupported broker URL scheme: {other}")),
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("broker URL must not contain credentials".into());
    }
    if username.is_empty() {
        return Err("broker username is required".into());
    }
    parsed
        .set_username(username)
        .and_then(|_| parsed.set_password(Some(password)))
        .map_err(|_| "broker URL cannot carry credentials".to_string())?;
    Ok(parsed.into())
}

fn new_address() -> String {
    // 128 random bits: the address is not a secret (the broker authenticates
    // publishers) but it should not be enumerable either.
    format!("{ADDRESS_PREFIX}{:032x}", rand::random::<u128>())
}

/// The prompt an approved message becomes. The header tells the agent — and
/// anyone reading the transcript — that this text came from outside.
fn format_prompt(msg: &InboundMessage) -> String {
    let hint = if msg.wants_reply {
        format!(
            ", id={}. The sender asked for a reply: use the reply_external_message tool, and only when asked to",
            msg.id
        )
    } else {
        String::new()
    };
    format!(
        "[External message from \"{}\" via AMQP{hint}]\n\n{}",
        msg.sender, msg.text
    )
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct InboundMessage {
    pub id: String,
    /// Broker-verified user id of the publisher.
    pub sender: String,
    pub text: String,
    pub received_at: DateTime<Utc>,
    pub wants_reply: bool,
    /// Hidden characters were removed from `text`; the card says so.
    pub sanitized: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SentReply {
    pub message_id: String,
    pub recipient: String,
    pub text: String,
    pub sent_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InboundSubscription {
    pub conversation_id: i32,
    pub address: String,
    pub discoverable: bool,
    pub pending: Vec<InboundMessage>,
    pub replies: Vec<SentReply>,
}

/// `conversation_id` is `None` when the settings changed rather than one
/// conversation's inbox.
#[derive(Debug, Clone, Serialize)]
pub struct InboundQueueChange {
    pub conversation_id: Option<i32>,
}

struct Pending {
    msg: InboundMessage,
    reply: Option<ReplyTarget>,
    /// `None` only in tests.
    acker: Option<Acker>,
}

struct Approved {
    message_id: String,
    sender: String,
    target: ReplyTarget,
}

/// What a subscription remembers about its messages. Kept free of broker
/// handles so the approval and reply rules can be tested directly.
#[derive(Default)]
struct Mailbox {
    pending: Vec<Pending>,
    approved: VecDeque<Approved>,
    replies: VecDeque<SentReply>,
}

fn push_capped<T>(queue: &mut VecDeque<T>, item: T) {
    if queue.len() == KEEP_RECENT {
        queue.pop_front();
    }
    queue.push_back(item);
}

impl Mailbox {
    /// Take a pending message out; the first caller wins, a second gets `None`.
    /// Accepting returns the prompt and, when the sender asked for a reply,
    /// makes the message replyable.
    fn resolve(&mut self, message_id: &str, accept: bool) -> Option<(Pending, Option<String>)> {
        let index = self.pending.iter().position(|p| p.msg.id == message_id)?;
        let pending = self.pending.remove(index);
        if !accept {
            return Some((pending, None));
        }
        if let Some(target) = pending.reply.clone() {
            push_capped(
                &mut self.approved,
                Approved {
                    message_id: pending.msg.id.clone(),
                    sender: pending.msg.sender.clone(),
                    target,
                },
            );
        }
        let prompt = format_prompt(&pending.msg);
        Some((pending, Some(prompt)))
    }

    /// Where a reply to `message_id` may go — only for an approved message,
    /// and only once: an approval covers one reply, so the entry is taken out.
    /// Taking it before publishing also keeps two concurrent replies from both
    /// going out.
    fn take_reply_target(&mut self, message_id: &str) -> Option<Approved> {
        let index = self
            .approved
            .iter()
            .position(|a| a.message_id == message_id)?;
        self.approved.remove(index)
    }

    /// Put back an approval whose reply could not be sent, so it can be retried.
    fn restore_reply_target(&mut self, approved: Approved) {
        push_capped(&mut self.approved, approved);
    }
}

// ── Broker side ─────────────────────────────────────────────────────────────

/// What a discoverable session tells whoever asks. Snapshot from subscribe
/// time.
// ponytail: a later rename is not reflected; re-subscribe, or look the title
// up per request if stale titles ever matter.
#[derive(Debug, Clone, Serialize)]
pub struct DiscoveryInfo {
    pub title: Option<String>,
    pub folder: Option<String>,
    pub agent_type: String,
}

struct Subscription {
    address: String,
    discoverable: bool,
    channel: Channel,
    emitter: EventEmitter,
    consumer_task: Option<tokio::task::AbortHandle>,
    mailbox: Mailbox,
}

#[derive(Default)]
struct Inner {
    /// The live connection and the URI (broker and credentials) it was opened
    /// with. Held for the whole of subscribe/unsubscribe, so those never
    /// interleave; every await under it is bounded.
    connection: tokio::sync::Mutex<Option<(String, Connection)>>,
    /// Never held across an await.
    subscriptions: Mutex<HashMap<i32, Subscription>>,
}

#[derive(Clone, Default)]
pub struct InboundQueueManager {
    inner: Arc<Inner>,
}

/// The one manager of this process.
// ponytail: a global rather than an `AppState` field — one broker connection
// per process is the design, and the callers (commands, the MCP listener, the
// conversation delete/close hooks, shutdown) share no state object to hang it
// on. Make it a field if a second instance ever has a reason to exist.
pub fn manager() -> &'static InboundQueueManager {
    static MANAGER: std::sync::OnceLock<InboundQueueManager> = std::sync::OnceLock::new();
    MANAGER.get_or_init(InboundQueueManager::new)
}

/// Whether the feature is switched on in settings. The agent launch path holds
/// a clone (`DelegationInjection::external_reply`) and reads it to decide
/// whether the `reply_external_message` tool is offered.
pub fn enabled_flag() -> Arc<AtomicBool> {
    static ENABLED: std::sync::OnceLock<Arc<AtomicBool>> = std::sync::OnceLock::new();
    ENABLED.get_or_init(Arc::default).clone()
}

pub fn set_enabled(enabled: bool) {
    enabled_flag().store(enabled, std::sync::atomic::Ordering::Relaxed);
}

/// Run one broker call, giving up after `limit`.
async fn bounded<T, E: std::fmt::Display>(
    limit: Duration,
    context: &str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, AppCommandError> {
    match tokio::time::timeout(limit, call).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(err)) => Err(AppCommandError::network(format!("{context}: {err}"))),
        Err(_) => Err(AppCommandError::network(format!(
            "{context}: the broker did not answer within {} s",
            limit.as_secs_f32()
        ))),
    }
}

/// [`bounded`] with the default limit.
async fn broker<T, E: std::fmt::Display>(
    context: &str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, AppCommandError> {
    bounded(BROKER_TIMEOUT, context, call).await
}

async fn connect(uri: &str) -> Result<Connection, AppCommandError> {
    // Auto-recovery re-declares our queues after a dropped connection; an
    // exclusive queue is gone by then, so recovery is what brings it back
    // under the same address.
    let properties = ConnectionProperties::default()
        .enable_auto_recover()
        .with_connection_name("codeg".into());
    bounded(
        CONNECT_TIMEOUT,
        "could not connect to the broker",
        Connection::connect(uri, properties),
    )
    .await
}

/// Open a connection and close it again — the settings page's "test" button.
pub async fn test_connection(uri: &str) -> Result<(), AppCommandError> {
    let connection = connect(uri).await?;
    let _ = broker("close", connection.close(200, "OK".into())).await;
    Ok(())
}

/// Whether the current connection can carry a subscription for `uri`: it must
/// be alive (or recovering) and opened with the same broker and credentials.
fn reusable(current: Option<&(String, Connection)>, uri: &str) -> bool {
    current.is_some_and(|(current_uri, c)| {
        current_uri == uri && (c.status().connected() || c.status().reconnecting())
    })
}

/// Open a channel on `conn` and set up `address` on it: the queue, the
/// discovery binding when `discovery_exchange` is given, and the consumer.
/// On failure nothing is left behind: the channel is closed and the queue
/// deleted, best effort.
async fn open_queue(
    conn: &Connection,
    address: &str,
    discovery_exchange: Option<&str>,
) -> Result<(Channel, lapin::Consumer), AppCommandError> {
    let channel = broker("could not open a channel", conn.create_channel()).await?;
    match declare_and_consume(&channel, address, discovery_exchange).await {
        Ok(consumer) => Ok((channel, consumer)),
        Err(err) => {
            let _ = broker("close", channel.close(200, "OK".into())).await;
            // The failed call may have closed the channel already (a channel
            // error does), so the queue is deleted on a fresh one. Exclusive
            // queues belong to the connection, not the channel.
            if let Ok(cleanup) = broker("open", conn.create_channel()).await {
                let _ = broker(
                    "delete",
                    cleanup.queue_delete(address.into(), QueueDeleteOptions::default()),
                )
                .await;
                let _ = broker("close", cleanup.close(200, "OK".into())).await;
            }
            Err(err)
        }
    }
}

async fn declare_and_consume(
    channel: &Channel,
    address: &str,
    discovery_exchange: Option<&str>,
) -> Result<lapin::Consumer, AppCommandError> {
    broker(
        "could not set prefetch",
        channel.basic_qos(PREFETCH, BasicQosOptions::default()),
    )
    .await?;
    // Replies go out on this channel; confirms are how we learn that the
    // broker took one (lapin re-enables them after a recovery).
    broker(
        "could not enable publisher confirms",
        channel.confirm_select(ConfirmSelectOptions::default()),
    )
    .await?;

    let mut args = FieldTable::default();
    args.insert("x-max-length".into(), AMQPValue::LongInt(QUEUE_MAX_LENGTH));
    args.insert(
        "x-overflow".into(),
        AMQPValue::LongString("reject-publish".into()),
    );
    args.insert(
        "x-message-ttl".into(),
        AMQPValue::LongInt(QUEUE_MESSAGE_TTL_MS),
    );
    broker(
        "could not declare the queue",
        channel.queue_declare(
            address.into(),
            QueueDeclareOptions {
                exclusive: true,
                auto_delete: true,
                ..Default::default()
            },
            args,
        ),
    )
    .await?;
    if let Some(exchange) = discovery_exchange {
        broker(
            "could not declare the discovery exchange",
            channel.exchange_declare(
                exchange.into(),
                ExchangeKind::Fanout,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            ),
        )
        .await?;
        broker(
            "could not bind to the discovery exchange",
            channel.queue_bind(
                address.into(),
                exchange.into(),
                "".into(),
                QueueBindOptions::default(),
                FieldTable::default(),
            ),
        )
        .await?;
    }
    broker(
        "could not start consuming",
        channel.basic_consume(
            address.into(),
            "".into(),
            BasicConsumeOptions {
                exclusive: true,
                ..Default::default()
            },
            FieldTable::default(),
        ),
    )
    .await
}

fn opt_str(value: &Option<lapin::types::ShortString>) -> Option<&str> {
    value.as_ref().map(|s| s.as_str())
}

impl InboundQueueManager {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<i32, Subscription>> {
        self.inner
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn view(conversation_id: i32, sub: &Subscription) -> InboundSubscription {
        InboundSubscription {
            conversation_id,
            address: sub.address.clone(),
            discoverable: sub.discoverable,
            pending: sub.mailbox.pending.iter().map(|p| p.msg.clone()).collect(),
            replies: sub.mailbox.replies.iter().cloned().collect(),
        }
    }

    pub fn list(&self) -> Vec<InboundSubscription> {
        let mut all: Vec<_> = self
            .lock()
            .iter()
            .map(|(id, sub)| Self::view(*id, sub))
            .collect();
        all.sort_by_key(|s| s.conversation_id);
        all
    }

    pub fn is_subscribed(&self, conversation_id: i32) -> bool {
        self.lock().contains_key(&conversation_id)
    }

    /// Create the conversation's queue and start consuming. Idempotent: a
    /// conversation that is already subscribed keeps its address.
    pub async fn subscribe(
        &self,
        broker_uri: &str,
        conversation_id: i32,
        discoverable: bool,
        info: DiscoveryInfo,
        emitter: &EventEmitter,
    ) -> Result<InboundSubscription, AppCommandError> {
        let mut connection = self.inner.connection.lock().await;
        if let Some(sub) = self.lock().get(&conversation_id) {
            return Ok(Self::view(conversation_id, sub));
        }
        if !reusable(connection.as_ref(), broker_uri) {
            // A different broker or user (the settings changed since the
            // connection was opened) gets a connection of its own. What still
            // runs on the old one ends with it.
            if let Some((_, old)) = connection.take() {
                let _ = broker("close", old.close(200, "OK".into())).await;
            }
            *connection = Some((broker_uri.to_string(), connect(broker_uri).await?));
        }
        let (_, conn) = connection.as_ref().expect("connection was just ensured");

        let address = new_address();
        let (channel, consumer) =
            open_queue(conn, &address, discoverable.then_some(DISCOVERY_EXCHANGE)).await?;

        let view = {
            let mut subs = self.lock();
            let sub = subs.entry(conversation_id).or_insert(Subscription {
                address: address.clone(),
                discoverable,
                channel: channel.clone(),
                emitter: emitter.clone(),
                consumer_task: None,
                mailbox: Mailbox::default(),
            });
            let task = tokio::spawn(self.clone().consume(
                conversation_id,
                address,
                channel,
                consumer,
                info,
            ));
            sub.consumer_task = Some(task.abort_handle());
            Self::view(conversation_id, sub)
        };
        self.notify(emitter, conversation_id);
        Ok(view)
    }

    fn notify(&self, emitter: &EventEmitter, conversation_id: i32) {
        emit_event(
            emitter,
            INBOUND_QUEUE_CHANGED_EVENT,
            InboundQueueChange {
                conversation_id: Some(conversation_id),
            },
        );
    }

    async fn consume(
        self,
        conversation_id: i32,
        address: String,
        channel: Channel,
        mut consumer: lapin::Consumer,
        info: DiscoveryInfo,
    ) {
        while let Some(delivery) = consumer.next().await {
            let delivery = match delivery {
                Ok(delivery) => delivery,
                Err(err) => {
                    if channel.wait_for_recovery(err).await.is_err() {
                        break;
                    }
                    continue;
                }
            };
            let props = &delivery.properties;
            let raw = RawDelivery {
                user_id: opt_str(props.user_id()),
                content_type: opt_str(props.content_type()),
                kind: opt_str(props.kind()),
                reply_to: opt_str(props.reply_to()),
                correlation_id: opt_str(props.correlation_id()),
                body: &delivery.data,
            };
            match classify(&raw) {
                Classified::Reject(reason) => {
                    tracing::warn!(conversation_id, reason, "inbound queue: delivery rejected");
                    let _ = broker(
                        "nack",
                        delivery.acker.nack(BasicNackOptions {
                            requeue: false,
                            ..Default::default()
                        }),
                    )
                    .await;
                }
                Classified::Discover(target) => {
                    let _ = broker("ack", delivery.acker.ack(BasicAckOptions::default())).await;
                    let body = serde_json::json!({
                        "address": address,
                        "title": info.title,
                        "folder": info.folder,
                        "agent_type": info.agent_type,
                    })
                    .to_string();
                    let properties = BasicProperties::default()
                        .with_content_type("application/json".into())
                        .with_type(KIND_DISCOVER_REPLY.into());
                    if let Err(err) = publish(&channel, &target, body.as_bytes(), properties).await
                    {
                        tracing::warn!(conversation_id, %err, "inbound queue: discovery reply failed");
                    }
                }
                Classified::Message {
                    sender,
                    text,
                    sanitized,
                    reply,
                } => {
                    let pending = Pending {
                        msg: InboundMessage {
                            id: uuid::Uuid::new_v4().to_string(),
                            sender,
                            text,
                            received_at: Utc::now(),
                            wants_reply: reply.is_some(),
                            sanitized,
                        },
                        reply,
                        acker: Some(delivery.acker),
                    };
                    let emitter = {
                        let mut subs = self.lock();
                        match subs.get_mut(&conversation_id) {
                            Some(sub) if sub.address == address => {
                                sub.mailbox.pending.push(pending);
                                Some(sub.emitter.clone())
                            }
                            // Unsubscribed while this delivery was in flight.
                            _ => None,
                        }
                    };
                    match emitter {
                        Some(emitter) => self.notify(&emitter, conversation_id),
                        None => break,
                    }
                }
            }
        }
        // The channel is gone for good (recovery gave up, or the broker
        // cancelled us): the subscription is over.
        let ended = {
            let mut subs = self.lock();
            match subs.get(&conversation_id) {
                Some(sub) if sub.address == address => subs.remove(&conversation_id),
                _ => None,
            }
        };
        if let Some(sub) = ended {
            self.notify(&sub.emitter, conversation_id);
        }
    }

    /// Approve or reject a pending message. Returns the prompt to send when
    /// approved. The first answer wins; a second one is an error.
    pub async fn resolve(
        &self,
        conversation_id: i32,
        message_id: &str,
        accept: bool,
    ) -> Result<Option<String>, AppCommandError> {
        let (pending, prompt, emitter) = {
            let mut subs = self.lock();
            let sub = subs
                .get_mut(&conversation_id)
                .ok_or_else(|| AppCommandError::not_found("conversation is not subscribed"))?;
            let (pending, prompt) = sub
                .mailbox
                .resolve(message_id, accept)
                .ok_or_else(|| AppCommandError::not_found("message was already handled"))?;
            (pending, prompt, sub.emitter.clone())
        };
        // Approved or rejected, the broker is done with it. A stale acker
        // (connection recovered since) means the queue it came from is gone.
        if let Some(acker) = pending.acker.filter(|a| a.usable()) {
            let _ = broker("ack", acker.ack(BasicAckOptions::default())).await;
        }
        self.notify(&emitter, conversation_id);
        Ok(prompt)
    }

    /// Send the agent's reply to the sender of an approved message.
    pub async fn reply(
        &self,
        conversation_id: i32,
        message_id: &str,
        text: &str,
    ) -> Result<(), AppCommandError> {
        if text.trim().is_empty() {
            return Err(AppCommandError::invalid_input("reply text is empty"));
        }
        if text.len() > MAX_BODY_BYTES {
            return Err(AppCommandError::invalid_input("reply text is too large"));
        }
        let (channel, approved) = {
            let mut subs = self.lock();
            let sub = subs.get_mut(&conversation_id).ok_or_else(|| {
                AppCommandError::not_found("this conversation has no external inbox")
            })?;
            let approved = sub.mailbox.take_reply_target(message_id).ok_or_else(|| {
                AppCommandError::not_found(
                    "no approved external message with that id is awaiting a reply \
                     (each approved message can be answered once)",
                )
            })?;
            (sub.channel.clone(), approved)
        };
        let properties = BasicProperties::default()
            .with_content_type("text/plain".into())
            .with_type(KIND_REPLY.into());
        if let Err(err) = publish(&channel, &approved.target, text.as_bytes(), properties).await {
            tracing::warn!(conversation_id, %err, "inbound queue: reply not delivered");
            if let Some(sub) = self.lock().get_mut(&conversation_id) {
                sub.mailbox.restore_reply_target(approved);
            }
            return Err(AppCommandError::network(format!(
                "could not send the reply: {err}"
            )));
        }

        let emitter = {
            let mut subs = self.lock();
            subs.get_mut(&conversation_id).map(|sub| {
                push_capped(
                    &mut sub.mailbox.replies,
                    SentReply {
                        message_id: message_id.to_string(),
                        recipient: approved.sender,
                        text: text.to_string(),
                        sent_at: Utc::now(),
                    },
                );
                sub.emitter.clone()
            })
        };
        if let Some(emitter) = emitter {
            self.notify(&emitter, conversation_id);
        }
        Ok(())
    }

    /// End a conversation's subscription and delete its queue. A no-op when
    /// the conversation is not subscribed.
    pub async fn unsubscribe(&self, conversation_id: i32) {
        let mut connection = self.inner.connection.lock().await;
        let (sub, none_left) = {
            let mut subs = self.lock();
            let sub = subs.remove(&conversation_id);
            (sub, subs.is_empty())
        };
        if let Some(sub) = sub {
            if let Some(task) = &sub.consumer_task {
                task.abort();
            }
            // Best effort: the queue is exclusive, so the broker deletes it
            // anyway once the connection goes.
            let _ = broker(
                "delete",
                sub.channel
                    .queue_delete(sub.address.as_str().into(), QueueDeleteOptions::default()),
            )
            .await;
            let _ = broker("close", sub.channel.close(200, "OK".into())).await;
            self.notify(&sub.emitter, conversation_id);
        }
        if none_left {
            if let Some((_, conn)) = connection.take() {
                let _ = broker("close", conn.close(200, "OK".into())).await;
            }
        }
    }

    /// [`unsubscribe`](Self::unsubscribe) without waiting for the broker, for
    /// callers that must not stall on it (closing or deleting a conversation).
    /// Returns at once, and spawns nothing, when the conversation is not
    /// subscribed and no subscribe is in flight. Needs a Tokio runtime; without
    /// one it does nothing (the exclusive queue still dies with the process).
    pub fn unsubscribe_in_background(&self, conversation_id: i32) {
        // A busy connection lock may be a subscribe of this very conversation
        // still in flight; the spawned unsubscribe waits for it to finish.
        let busy = self.inner.connection.try_lock().is_err();
        if !busy && !self.is_subscribed(conversation_id) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(
                conversation_id,
                "inbound queue: no runtime to unsubscribe on"
            );
            return;
        };
        #[cfg(test)]
        SCHEDULED.with(|s| s.borrow_mut().push(conversation_id));
        let manager = self.clone();
        runtime.spawn(async move { manager.unsubscribe(conversation_id).await });
    }

    /// Hold the connection lock, as a subscribe talking to a stalled broker
    /// does.
    #[cfg(test)]
    pub(crate) async fn stall_for_test(
        &self,
    ) -> tokio::sync::MutexGuard<'_, Option<(String, Connection)>> {
        self.inner.connection.lock().await
    }

    /// End every subscription — on graceful exit, and when the broker settings
    /// change under live subscriptions.
    pub async fn shutdown(&self) {
        let ids: Vec<i32> = self.lock().keys().copied().collect();
        for id in ids {
            self.unsubscribe(id).await;
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Conversations [`InboundQueueManager::unsubscribe_in_background`]
    /// scheduled an unsubscribe for on this thread.
    static SCHEDULED: std::cell::RefCell<Vec<i32>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
pub(crate) fn take_scheduled_for_test() -> Vec<i32> {
    SCHEDULED.with(|s| std::mem::take(&mut *s.borrow_mut()))
}

/// Publish to `target` and wait until the broker has taken the message: it
/// must be routed to a queue (`mandatory`) and confirmed. A `reply_to` queue
/// that no longer exists is a failure, not a silent drop.
async fn publish(
    channel: &Channel,
    target: &ReplyTarget,
    body: &[u8],
    properties: BasicProperties,
) -> Result<(), String> {
    let properties = match &target.correlation_id {
        Some(id) => properties.with_correlation_id(id.as_str().into()),
        None => properties,
    };
    let confirmation = broker("publish", async {
        channel
            .basic_publish(
                "".into(),
                target.reply_to.as_str().into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                body,
                properties,
            )
            .await?
            .await
    })
    .await
    .map_err(|e| e.message)?;
    check_confirmation(confirmation)
}

/// Only an ack with nothing returned means the message reached a queue.
fn check_confirmation(confirmation: Confirmation) -> Result<(), String> {
    match confirmation {
        Confirmation::Ack(None) => Ok(()),
        Confirmation::Ack(Some(returned)) | Confirmation::Nack(Some(returned)) => Err(format!(
            "the broker could not route it ({} {})",
            returned.reply_code,
            returned.reply_text.as_str()
        )),
        Confirmation::Nack(None) => Err("the broker refused it".into()),
        Confirmation::NotRequested => Err("the broker did not confirm it".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plain<'a>(body: &'a [u8]) -> RawDelivery<'a> {
        RawDelivery {
            user_id: Some("ci-bot"),
            content_type: Some("text/plain"),
            body,
            ..Default::default()
        }
    }

    #[test]
    fn accepts_a_plain_authenticated_message() {
        assert_eq!(
            classify(&RawDelivery {
                content_type: Some("Text/Plain; charset=utf-8"),
                ..plain(b"build failed")
            }),
            Classified::Message {
                sender: "ci-bot".into(),
                text: "build failed".into(),
                sanitized: false,
                reply: None,
            }
        );
    }

    #[test]
    fn rejects_what_the_broker_did_not_authenticate() {
        for user_id in [None, Some(""), Some("\u{202E}")] {
            let raw = RawDelivery {
                user_id,
                ..plain(b"hi")
            };
            assert_eq!(classify(&raw), Classified::Reject("missing user_id"));
        }
    }

    #[test]
    fn rejects_bad_content() {
        let cases: [(RawDelivery, &str); 6] = [
            (
                RawDelivery {
                    content_type: None,
                    ..plain(b"hi")
                },
                "content_type is not text/plain",
            ),
            (
                RawDelivery {
                    content_type: Some("text/html"),
                    ..plain(b"<b>hi</b>")
                },
                "content_type is not text/plain",
            ),
            (plain(&[0xff, 0xfe]), "body is not UTF-8"),
            (plain(b" \n\t"), "empty body"),
            (plain("\u{200B}\u{FEFF}".as_bytes()), "empty body"),
            (
                RawDelivery {
                    kind: Some("codeg.reply"),
                    ..plain(b"hi")
                },
                "reserved message type",
            ),
        ];
        for (raw, reason) in cases {
            assert_eq!(classify(&raw), Classified::Reject(reason));
        }
        let big = vec![b'a'; MAX_BODY_BYTES + 1];
        assert_eq!(classify(&plain(&big)), Classified::Reject("body too large"));
        let fits = vec![b'a'; MAX_BODY_BYTES];
        assert!(matches!(
            classify(&plain(&fits)),
            Classified::Message { .. }
        ));
    }

    #[test]
    fn strips_control_and_bidi_characters() {
        let Classified::Message {
            sender,
            text,
            sanitized,
            ..
        } = classify(&RawDelivery {
            user_id: Some("ali\nce\u{202E}"),
            ..plain("ok\u{202E}evil\u{2066}\x1b[31m\r\nline2\ttab é 👍".as_bytes())
        })
        else {
            panic!("expected a message");
        };
        assert_eq!(sender, "alice");
        assert_eq!(text, "okevil[31m\nline2\ttab é 👍");
        assert!(sanitized);
    }

    /// Text a reader cannot see must not reach the model either.
    #[test]
    fn strips_every_invisible_format_character() {
        // "Hi" followed by tag characters spelling "AB", then a payload
        // hidden behind a soft hyphen, ZWJ, ZWNJ, Mongolian vowel separator,
        // line/paragraph separators and the remaining tag block.
        let smuggled = "Hi\u{E0001}\u{E0041}\u{E0042}\u{E007F}\u{E0000} a\u{00AD}b\u{200D}c\u{200C}d\u{180E}e\u{2028}f\u{2029}g\u{2065}\u{FFF9}\u{110BD}\u{1D173}";
        let Classified::Message {
            text, sanitized, ..
        } = classify(&plain(smuggled.as_bytes()))
        else {
            panic!("expected a message");
        };
        assert_eq!(text, "Hi abcdefg");
        assert!(sanitized);
        assert_eq!(sanitize_text("\u{E0041}\u{00AD}"), "");
        // A body made only of hidden characters is empty.
        assert_eq!(
            classify(&plain("\u{E0041}\u{E0042}\u{2028}".as_bytes())),
            Classified::Reject("empty body")
        );
    }

    #[test]
    fn ordinary_text_is_not_flagged() {
        let Classified::Message {
            text, sanitized, ..
        } = classify(&plain("line1\r\nline2\ttab é 中文 مرحبا 👍".as_bytes()))
        else {
            panic!("expected a message");
        };
        assert_eq!(text, "line1\nline2\ttab é 中文 مرحبا 👍");
        assert!(!sanitized, "CRLF line endings are not hidden text");
    }

    #[test]
    fn only_an_unreturned_ack_counts_as_delivered() {
        assert!(check_confirmation(Confirmation::Ack(None)).is_ok());
        assert!(check_confirmation(Confirmation::Nack(None)).is_err());
        assert!(check_confirmation(Confirmation::NotRequested).is_err());
    }

    #[test]
    fn reply_to_cannot_point_into_the_codeg_namespace() {
        for reply_to in ["codeg.s.0123", "codeg.discovery", ""] {
            let message = RawDelivery {
                reply_to: Some(reply_to),
                ..plain(b"hi")
            };
            assert!(matches!(classify(&message), Classified::Reject(_)));
            let discover = RawDelivery {
                kind: Some(KIND_DISCOVER),
                ..message
            };
            assert!(matches!(classify(&discover), Classified::Reject(_)));
        }
    }

    #[test]
    fn discover_needs_a_reply_to_and_never_becomes_a_message() {
        let discover = RawDelivery {
            kind: Some(KIND_DISCOVER),
            reply_to: Some("amq.rabbitmq.reply-to.abc"),
            correlation_id: Some("42"),
            content_type: None,
            ..plain(b"")
        };
        assert_eq!(
            classify(&discover),
            Classified::Discover(ReplyTarget {
                reply_to: "amq.rabbitmq.reply-to.abc".into(),
                correlation_id: Some("42".into()),
            })
        );
        assert_eq!(
            classify(&RawDelivery {
                reply_to: None,
                ..discover
            }),
            Classified::Reject("discover without reply_to")
        );
    }

    #[test]
    fn broker_uri_requires_tls_off_loopback_and_no_inline_credentials() {
        assert_eq!(
            build_broker_uri("amqps://mq.example.com:5671/prod", "codeg", "p@ss/word").unwrap(),
            "amqps://codeg:p%40ss%2Fword@mq.example.com:5671/prod"
        );
        for local in ["amqp://localhost:5672", "amqp://127.0.0.1", "amqp://[::1]"] {
            assert!(build_broker_uri(local, "codeg", "pw").is_ok(), "{local}");
        }
        for bad in [
            "amqp://mq.example.com",
            "amqp://localhost.evil.com",
            "amqps://user:pw@mq.example.com",
            "https://mq.example.com",
            "not a url",
        ] {
            assert!(build_broker_uri(bad, "codeg", "pw").is_err(), "{bad}");
        }
        assert!(build_broker_uri("amqps://mq.example.com", "", "pw").is_err());
    }

    #[test]
    fn addresses_are_namespaced_and_unique() {
        let (a, b) = (new_address(), new_address());
        assert!(a.starts_with("codeg.s.") && a.len() == "codeg.s.".len() + 32);
        assert_ne!(a, b);
    }

    fn pending(id: &str, reply_to: Option<&str>) -> Pending {
        let reply = reply_to.map(|r| ReplyTarget {
            reply_to: r.into(),
            correlation_id: None,
        });
        Pending {
            msg: InboundMessage {
                id: id.into(),
                sender: "alice".into(),
                text: "hello".into(),
                received_at: Utc::now(),
                wants_reply: reply.is_some(),
                sanitized: false,
            },
            reply,
            acker: None,
        }
    }

    #[test]
    fn only_the_first_resolution_wins() {
        let mut mailbox = Mailbox::default();
        mailbox.pending.push(pending("m1", None));
        let (_, prompt) = mailbox.resolve("m1", true).unwrap();
        assert_eq!(
            prompt.unwrap(),
            "[External message from \"alice\" via AMQP]\n\nhello"
        );
        assert!(mailbox.resolve("m1", true).is_none());
        assert!(mailbox.resolve("unknown", true).is_none());
    }

    #[test]
    fn only_approved_messages_that_asked_can_be_replied_to() {
        let mut mailbox = Mailbox::default();
        mailbox.pending.push(pending("wants", Some("sender.q")));
        mailbox.pending.push(pending("rejected", Some("sender.q")));
        mailbox.pending.push(pending("silent", None));
        mailbox.pending.push(pending("waiting", Some("sender.q")));

        let (_, prompt) = mailbox.resolve("wants", true).unwrap();
        assert!(prompt.unwrap().contains("id=wants"));
        assert!(mailbox.resolve("rejected", false).unwrap().1.is_none());
        mailbox.resolve("silent", true).unwrap();

        // Rejected, never asked for a reply, still pending, unknown.
        for id in ["rejected", "silent", "waiting", "nope"] {
            assert!(mailbox.take_reply_target(id).is_none(), "{id}");
        }
        assert_eq!(
            mailbox.take_reply_target("wants").unwrap().target.reply_to,
            "sender.q"
        );
    }

    #[test]
    fn one_approval_allows_one_reply() {
        let mut mailbox = Mailbox::default();
        mailbox.pending.push(pending("m1", Some("sender.q")));
        mailbox.resolve("m1", true).unwrap();

        let approved = mailbox.take_reply_target("m1").unwrap();
        assert!(mailbox.take_reply_target("m1").is_none(), "already taken");
        // A reply that could not be sent gives the approval back once.
        mailbox.restore_reply_target(approved);
        assert!(mailbox.take_reply_target("m1").is_some());
        assert!(mailbox.take_reply_target("m1").is_none());
    }

    /// The broker side, end to end, against a real RabbitMQ. Not part of the
    /// default run: `CODEG_TEST_AMQP_URL=amqp://guest:guest@localhost:5672
    /// cargo test ... inbound_queue -- --ignored`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a RabbitMQ at CODEG_TEST_AMQP_URL"]
    async fn broker_round_trip() {
        let uri = std::env::var("CODEG_TEST_AMQP_URL").expect("CODEG_TEST_AMQP_URL");
        let manager = InboundQueueManager::new();
        let info = DiscoveryInfo {
            title: Some("demo".into()),
            folder: Some("repo".into()),
            agent_type: "claude_code".into(),
        };
        let sub = manager
            .subscribe(&uri, 7, true, info, &EventEmitter::Noop)
            .await
            .unwrap();
        assert!(sub.address.starts_with(ADDRESS_PREFIX));

        // An independent publisher, with its own reply queue.
        let sender = Connection::connect(&uri, ConnectionProperties::default())
            .await
            .unwrap();
        let user = sender.status().username();
        let ch = sender.create_channel().await.unwrap();
        let reply_queue = ch
            .queue_declare(
                "".into(),
                QueueDeclareOptions {
                    exclusive: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        let reply_to = reply_queue.name().as_str().to_string();
        let mut replies = ch
            .basic_consume(
                reply_to.as_str().into(),
                "".into(),
                BasicConsumeOptions {
                    no_ack: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        let send = |exchange: &'static str, key: String, body: &'static str, p: BasicProperties| {
            let ch = ch.clone();
            async move {
                ch.basic_publish(
                    exchange.into(),
                    key.as_str().into(),
                    BasicPublishOptions::default(),
                    body.as_bytes(),
                    p,
                )
                .await
                .unwrap()
                .await
                .unwrap();
            }
        };
        let text = || BasicProperties::default().with_content_type("text/plain".into());

        // Anonymous (no user_id) is dropped; the authenticated one becomes a card.
        send("", sub.address.clone(), "anonymous", text()).await;
        send(
            "",
            sub.address.clone(),
            "please confirm",
            text()
                .with_user_id(user.as_str().into())
                .with_reply_to(reply_to.as_str().into())
                .with_correlation_id("c-1".into()),
        )
        .await;
        let pending = loop {
            let pending = manager.list()[0].pending.clone();
            if !pending.is_empty() {
                break pending;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert_eq!(pending.len(), 1, "the anonymous message must not be a card");
        assert_eq!(pending[0].sender, user);
        assert_eq!(pending[0].text, "please confirm");

        // No reply before approval; one after, to the sender's queue.
        assert!(manager.reply(7, &pending[0].id, "too early").await.is_err());
        let prompt = manager.resolve(7, &pending[0].id, true).await.unwrap();
        assert!(prompt.unwrap().ends_with("please confirm"));
        assert!(manager.resolve(7, &pending[0].id, true).await.is_err());
        manager.reply(7, &pending[0].id, "confirmed").await.unwrap();
        let reply = replies.next().await.unwrap().unwrap();
        assert_eq!(reply.data, b"confirmed");
        assert_eq!(opt_str(reply.properties.correlation_id()), Some("c-1"));
        assert_eq!(opt_str(reply.properties.kind()), Some(KIND_REPLY));
        assert_eq!(manager.list()[0].replies.len(), 1);
        // One approval, one reply.
        assert!(manager.reply(7, &pending[0].id, "again").await.is_err());

        // A reply_to queue that does not exist: returned, so not "sent".
        send(
            "",
            sub.address.clone(),
            "reply into the void",
            text()
                .with_user_id(user.as_str().into())
                .with_reply_to("codeg-test-no-such-queue".into()),
        )
        .await;
        let lost = loop {
            let pending = manager.list()[0].pending.clone();
            if let Some(msg) = pending.into_iter().next() {
                break msg;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        manager.resolve(7, &lost.id, true).await.unwrap();
        assert!(manager.reply(7, &lost.id, "nobody hears").await.is_err());
        assert_eq!(manager.list()[0].replies.len(), 1);

        // Discovery: answered with the session's address, and no card.
        send(
            DISCOVERY_EXCHANGE,
            String::new(),
            "",
            BasicProperties::default()
                .with_user_id(user.as_str().into())
                .with_type(KIND_DISCOVER.into())
                .with_reply_to(reply_to.as_str().into()),
        )
        .await;
        let found = replies.next().await.unwrap().unwrap();
        let found: serde_json::Value = serde_json::from_slice(&found.data).unwrap();
        assert_eq!(found["address"], sub.address.as_str());
        assert_eq!(found["title"], "demo");
        assert!(manager.list()[0].pending.is_empty());

        // Unsubscribing deletes the queue.
        manager.unsubscribe(7).await;
        assert!(manager.list().is_empty());
        let probe = sender.create_channel().await.unwrap();
        let gone = probe
            .queue_declare(
                sub.address.as_str().into(),
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await;
        assert!(gone.is_err(), "the session queue must be gone");
    }

    /// A broker that never answers costs the caller the limit, not forever.
    #[tokio::test]
    async fn a_broker_call_that_never_answers_gives_up() {
        let started = std::time::Instant::now();
        let err = bounded(
            Duration::from_millis(50),
            "could not declare the queue",
            std::future::pending::<Result<(), lapin::Error>>(),
        )
        .await
        .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(
            err.message.starts_with("could not declare the queue"),
            "{err}"
        );
        assert!(err.message.contains("did not answer"), "{err}");

        let err = bounded(Duration::from_secs(1), "ctx", async {
            Err::<(), _>("refused")
        })
        .await
        .unwrap_err();
        assert_eq!(err.message, "ctx: refused");
    }

    #[test]
    fn no_connection_is_never_reused() {
        assert!(!reusable(None, "amqp://u:p@localhost"));
    }

    /// Closing a conversation must not wait on the broker: an unsubscribed
    /// conversation costs nothing, and a busy manager (a subscribe stuck on a
    /// stalled broker) gets the unsubscribe queued behind it, not awaited.
    #[tokio::test]
    async fn unsubscribing_in_the_background_never_waits_for_the_broker() {
        let manager = InboundQueueManager::new();
        take_scheduled_for_test();
        manager.unsubscribe_in_background(1);
        assert!(take_scheduled_for_test().is_empty(), "nothing to end");

        let stalled = manager.stall_for_test().await;
        manager.unsubscribe_in_background(2);
        assert_eq!(take_scheduled_for_test(), vec![2]);
        drop(stalled);
        // Once the broker side frees up, the queued unsubscribe runs.
        tokio::time::timeout(Duration::from_secs(2), async {
            while manager.inner.connection.try_lock().is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    fn amqp_url() -> String {
        std::env::var("CODEG_TEST_AMQP_URL").expect("CODEG_TEST_AMQP_URL")
    }

    /// A subscribe that fails halfway leaves no queue behind.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a RabbitMQ at CODEG_TEST_AMQP_URL"]
    async fn a_failed_subscribe_deletes_its_queue() {
        let conn = connect(&amqp_url()).await.unwrap();
        let address = new_address();
        // The broker refuses to declare an `amq.` exchange: a channel error
        // after the queue was declared.
        assert!(open_queue(&conn, &address, Some("amq.codeg-test"))
            .await
            .is_err());
        let probe = conn.create_channel().await.unwrap();
        let exists = probe
            .queue_declare(
                address.as_str().into(),
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await;
        assert!(exists.is_err(), "the half-made queue must be gone");
        let _ = conn.close(200, "OK".into()).await;
    }

    /// A subscribe for another broker URI does not ride the old connection.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a RabbitMQ at CODEG_TEST_AMQP_URL"]
    async fn a_new_broker_uri_gets_a_new_connection() {
        let first = amqp_url();
        let second = format!(
            "{}{}heartbeat=30",
            first,
            if first.contains('?') { "&" } else { "?" }
        );
        let manager = InboundQueueManager::new();
        let info = || DiscoveryInfo {
            title: None,
            folder: None,
            agent_type: "codex".into(),
        };
        manager
            .subscribe(&first, 1, false, info(), &EventEmitter::Noop)
            .await
            .unwrap();
        manager
            .subscribe(&second, 2, false, info(), &EventEmitter::Noop)
            .await
            .unwrap();
        let current = manager
            .inner
            .connection
            .lock()
            .await
            .as_ref()
            .map(|(u, _)| u.clone());
        assert_eq!(current.as_deref(), Some(second.as_str()));
        manager.shutdown().await;
    }

    #[test]
    fn replyable_messages_are_bounded() {
        let mut mailbox = Mailbox::default();
        for i in 0..=KEEP_RECENT {
            mailbox.pending.push(pending(&format!("m{i}"), Some("q")));
            mailbox.resolve(&format!("m{i}"), true).unwrap();
        }
        assert_eq!(mailbox.approved.len(), KEEP_RECENT);
        assert!(mailbox.take_reply_target("m0").is_none());
        assert!(mailbox.take_reply_target("m1").is_some());
    }
}
