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
/// differently from what the model receives, and are always removed: control
/// characters other than newline/tab, every format (`Cf`) character except
/// ZWNJ/ZWJ — bidi overrides, zero-width characters, soft hyphen — the whole
/// tag block and the rest of plane 14 (invisible "ASCII smuggling"), the
/// unassigned specials U+FFF0–FFF8, the line/paragraph separators, the
/// variation selectors no text needs, and the fillers that render blank.
/// ZWNJ/ZWJ and U+FE0E/FE0F are kept or removed by [`sanitize_text`], which
/// sees their neighbours.
fn is_hidden(c: char) -> bool {
    match c {
        '\n' | '\t' => false,
        // The `Cf` general category, as of Unicode 16, less U+200C/U+200D.
        '\u{00AD}'
        | '\u{0600}'..='\u{0605}'
        | '\u{061C}'
        | '\u{06DD}'
        | '\u{070F}'
        | '\u{0890}'..='\u{0891}'
        | '\u{08E2}'
        | '\u{180E}'
        | '\u{200B}'
        | '\u{200E}'..='\u{200F}'
        | '\u{202A}'..='\u{202E}'
        | '\u{2060}'..='\u{206F}'
        | '\u{FEFF}'
        | '\u{FFF9}'..='\u{FFFB}'
        | '\u{110BD}'
        | '\u{110CD}'
        | '\u{13430}'..='\u{1343F}'
        | '\u{1BCA0}'..='\u{1BCA3}'
        | '\u{1D173}'..='\u{1D17A}'
        // Tag block, variation selectors supplement and the unassigned rest
        // of that range: all default-ignorable, so all render as nothing.
        | '\u{E0000}'..='\u{E0FFF}'
        // Unassigned, reserved as default-ignorable like U+FFF9–FFFB.
        | '\u{FFF0}'..='\u{FFF8}'
        | '\u{2028}'
        | '\u{2029}'
        // Variation selectors (`Mn`, not `Cf`) other than U+FE0E/FE0F: the
        // standardized-variant ones (one after each letter would carry four
        // hidden bits) and the Mongolian free variation selectors. The
        // supplement is in the plane 14 range above.
        | '\u{FE00}'..='\u{FE0D}'
        | '\u{180B}'..='\u{180D}'
        | '\u{180F}'
        // Combining grapheme joiner, Hangul fillers, Khmer inherent vowels:
        // they render as nothing.
        | '\u{034F}'
        | '\u{115F}'
        | '\u{1160}'
        | '\u{3164}'
        | '\u{FFA0}'
        | '\u{17B4}'
        | '\u{17B5}' => true,
        c => c.is_control(),
    }
}

fn is_joiner(c: char) -> bool {
    matches!(c, '\u{200C}' | '\u{200D}')
}

fn is_selector(c: char) -> bool {
    matches!(c, '\u{FE0E}' | '\u{FE0F}')
}

/// A character a reader sees on its own.
fn is_visible(c: char) -> bool {
    !c.is_whitespace() && !is_hidden(c) && !is_joiner(c) && !is_selector(c)
}

/// Remove what a reader cannot see, and say whether anything worth telling
/// the reader about went (carriage returns do not count: CRLF line endings are
/// ordinary).
///
/// Every [`is_hidden`] character goes. What legitimate text needs is kept,
/// in the one shape it needs it in, so it cannot carry a hidden payload:
///   * one presentation selector U+FE0E/FE0F directly after a visible
///     character (text and emoji presentation); any further selector goes;
///   * one ZWNJ/ZWJ between two visible characters (Persian and Indic words,
///     emoji sequences, where the left one may carry its selector); runs and
///     joiners at either end go.
pub fn sanitize_text(input: &str) -> (String, bool) {
    let mut out = String::with_capacity(input.len());
    let mut removed = false;
    // The previous input character, when it was kept.
    let mut prev: Option<char> = None;
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        let keep = if is_selector(c) {
            prev.is_some_and(is_visible)
        } else if is_joiner(c) {
            prev.is_some_and(|p| is_visible(p) || is_selector(p))
                && chars.peek().is_some_and(|&next| is_visible(next))
        } else {
            !is_hidden(c)
        };
        if keep {
            out.push(c);
            prev = Some(c);
        } else {
            removed |= c != '\r';
            prev = None;
        }
    }
    (out, removed)
}

/// The trust boundary: decide what one delivery is. Everything that is not
/// plainly acceptable is rejected.
pub fn classify(raw: &RawDelivery) -> Classified {
    // Set by the publisher but verified by the broker against the connection's
    // authenticated user. Without it the sender is anonymous to us.
    let sender: String = sanitize_text(raw.user_id.unwrap_or_default())
        .0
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
    let (text, sanitized) = sanitize_text(body);
    if text.trim().is_empty() {
        return Classified::Reject("empty body");
    }
    match reply_target(raw) {
        Ok(reply) => Classified::Message {
            sender,
            text,
            sanitized,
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

/// An approved message that has not reached the agent yet.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct AwaitingMessage {
    #[serde(flatten)]
    pub message: InboundMessage,
    /// Why the last attempt to send it failed, when one did.
    pub last_error: Option<String>,
    /// It is being handed to the agent right now.
    pub sending: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct InboundSubscription {
    pub conversation_id: i32,
    pub address: String,
    pub discoverable: bool,
    pub pending: Vec<InboundMessage>,
    /// Approved, oldest first, waiting for the agent to be free.
    pub awaiting: Vec<AwaitingMessage>,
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
    acker: Option<DeliveryAcker>,
}

/// What tells the broker it is done with a delivery: see [`ack`].
enum DeliveryAcker {
    Broker(Acker),
    /// Counts its acks, so tests can see when one happens.
    #[cfg(test)]
    Counted(Arc<std::sync::atomic::AtomicUsize>),
}

struct Approved {
    message_id: String,
    sender: String,
    target: ReplyTarget,
}

/// An approved message on its way to the agent. The backend owns it until a
/// prompt carrying it has been handed to the agent: only then is the delivery
/// acked and the entry dropped.
struct Delivering {
    msg: InboundMessage,
    prompt: String,
    /// `None` only in tests.
    acker: Option<DeliveryAcker>,
    last_error: Option<String>,
}

/// How [`Mailbox::resolve`] ended.
enum Resolved {
    /// Moved to `awaiting`, unacked.
    Approved,
    /// Dropped; the broker is done with it once this acker is acked.
    Rejected(Option<DeliveryAcker>),
}

/// What a subscription remembers about its messages. Kept free of broker
/// handles so the approval and reply rules can be tested directly.
#[derive(Default)]
struct Mailbox {
    pending: Vec<Pending>,
    /// Approved, oldest first, not yet handed to the agent.
    awaiting: VecDeque<Delivering>,
    /// A delivery is sending the head of `awaiting` and has not settled it
    /// yet: one delivery at a time per conversation, so two triggers (two
    /// tabs, a turn ending while the user approves) never send the same
    /// message, nor two messages out of order.
    delivering: bool,
    /// A trigger came while `delivering`; that delivery looks again before it
    /// lets go, so the trigger is not lost.
    again: bool,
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
    /// Accepting moves it, unacked, to `awaiting` with its prompt, and, when
    /// the sender asked for a reply, makes the message replyable.
    fn resolve(&mut self, message_id: &str, accept: bool) -> Option<Resolved> {
        let index = self.pending.iter().position(|p| p.msg.id == message_id)?;
        let pending = self.pending.remove(index);
        if !accept {
            return Some(Resolved::Rejected(pending.acker));
        }
        if let Some(target) = pending.reply {
            push_capped(
                &mut self.approved,
                Approved {
                    message_id: pending.msg.id.clone(),
                    sender: pending.msg.sender.clone(),
                    target,
                },
            );
        }
        self.awaiting.push_back(Delivering {
            prompt: format_prompt(&pending.msg),
            msg: pending.msg,
            acker: pending.acker,
            last_error: None,
        });
        Some(Resolved::Approved)
    }

    /// Start delivering the oldest approved message: its id and prompt. It
    /// stays at the head of `awaiting`, shown as being sent, until
    /// [`settle`](Self::settle). `None` when there is none, or when another
    /// delivery is under way (which is then told to look again before it lets
    /// go).
    fn claim(&mut self) -> Option<(String, String)> {
        if self.delivering {
            self.again = true;
            return None;
        }
        let head = self.awaiting.front()?;
        self.delivering = true;
        self.again = false;
        Some((head.msg.id.clone(), head.prompt.clone()))
    }

    /// End the delivery [`claim`](Self::claim) began. `Ok`: the message
    /// reached the agent; it is dropped and its acker handed back to be acked.
    /// `Err`: it did not, and stays at the head of the line with the failure,
    /// if any (`None` is a wait for a free or connected agent, which clears an
    /// earlier failure). Returns the acker and whether a trigger came
    /// meanwhile.
    fn settle(
        &mut self,
        message_id: &str,
        outcome: Result<(), Option<String>>,
    ) -> (Option<DeliveryAcker>, bool) {
        let mut acker = None;
        if self.awaiting.front().is_some_and(|d| d.msg.id == message_id) {
            match outcome {
                Ok(()) => acker = self.awaiting.pop_front().and_then(|d| d.acker),
                Err(error) => {
                    if let Some(head) = self.awaiting.front_mut() {
                        head.last_error = error;
                    }
                }
            }
        }
        self.delivering = false;
        (acker, std::mem::take(&mut self.again))
    }

    /// What clients see of `awaiting`.
    fn awaiting_view(&self) -> Vec<AwaitingMessage> {
        self.awaiting
            .iter()
            .enumerate()
            .map(|(index, d)| AwaitingMessage {
                message: d.msg.clone(),
                last_error: d.last_error.clone(),
                sending: self.delivering && index == 0,
            })
            .collect()
    }

    /// Drop an approved message that has not reached the agent. Its reply
    /// permission goes with it: the agent never saw the message. Refused for
    /// one not waiting, and for the one being sent right now.
    fn discard(&mut self, message_id: &str) -> Result<Delivering, &'static str> {
        let index = self
            .awaiting
            .iter()
            .position(|d| d.msg.id == message_id)
            .ok_or("message is no longer waiting to be sent")?;
        if self.delivering && index == 0 {
            return Err("message is already being sent to the agent");
        }
        if let Some(approved) = self
            .approved
            .iter()
            .position(|a| a.message_id == message_id)
        {
            self.approved.remove(approved);
        }
        Ok(self.awaiting.remove(index).expect("index was just found"))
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

    /// Put back an approval whose reply certainly was not sent, so it can be
    /// retried.
    fn restore_reply_target(&mut self, approved: Approved) {
        push_capped(&mut self.approved, approved);
    }
}

/// Why a publish did not end in a confirmed delivery.
#[derive(Debug, PartialEq, Eq)]
enum PublishError {
    /// The broker certainly did not deliver the message.
    NotSent(String),
    /// The message may have been delivered: it may have left codeg, and the
    /// broker's verdict never arrived (timeout, channel or connection error).
    Unknown(String),
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PublishError::NotSent(reason) | PublishError::Unknown(reason) => f.write_str(reason),
        }
    }
}

/// Record how publishing a reply to `approved` ended, in the subscription the
/// approval was taken from. `current` is the conversation's subscription now
/// (address and mailbox); one with another address is a later subscription
/// the approval does not belong to, and is left alone.
///
/// At most once: only a reply that certainly was not sent gets its approval
/// back. When the outcome is unknown the approval stays spent and nothing is
/// recorded as sent. Returns whether what clients see changed.
fn settle_reply(
    current: Option<(&str, &mut Mailbox)>,
    taken_from: &str,
    approved: Approved,
    text: &str,
    outcome: &Result<(), PublishError>,
) -> bool {
    let Some((_, mailbox)) = current.filter(|(address, _)| *address == taken_from) else {
        return false;
    };
    match outcome {
        Ok(()) => {
            push_capped(
                &mut mailbox.replies,
                SentReply {
                    message_id: approved.message_id,
                    recipient: approved.sender,
                    text: text.to_string(),
                    sent_at: Utc::now(),
                },
            );
            true
        }
        Err(PublishError::NotSent(_)) => {
            mailbox.restore_reply_target(approved);
            false
        }
        Err(PublishError::Unknown(_)) => false,
    }
}

/// The error the agent sees for a reply that was not confirmed.
fn reply_failure(err: &PublishError) -> AppCommandError {
    match err {
        PublishError::NotSent(reason) => {
            AppCommandError::network(format!("could not send the reply: {reason}"))
        }
        PublishError::Unknown(reason) => AppCommandError::network(format!(
            "delivery of the reply is unknown ({reason}): it may have reached the sender, \
             so it must not be retried; the approval is used up"
        )),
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
    /// Replies only, with publisher confirms. Kept apart from `channel`, whose
    /// discovery answers would otherwise share its returns and confirms: lapin
    /// pairs a returned message with the next ack in order.
    reply_channel: Channel,
    /// Held across a reply's publish and confirm: one reply in flight at a
    /// time, for the same reason (the broker may ack several at once).
    reply_lock: Arc<tokio::sync::Mutex<()>>,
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
    /// Close counter, and the count at each conversation's latest close: see
    /// [`InboundQueueManager::close_mark`]. Never held across an await.
    // ponytail: one entry per conversation ever closed or deleted in this
    // process; prune entries older than every subscribe in flight if that
    // ever matters.
    closes: Mutex<(u64, HashMap<i32, u64>)>,
    /// Conversations [`InboundQueueManager::unsubscribe`] has finished with.
    #[cfg(test)]
    unsubscribed: Mutex<Vec<i32>>,
    /// Mailboxes (with an address) standing in for subscriptions, which need
    /// a broker: see [`InboundQueueManager::with_mailbox`].
    #[cfg(test)]
    test_mailboxes: Mutex<HashMap<i32, (String, Mailbox)>>,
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
/// discovery binding when `discovery_exchange` is given, and the consumer;
/// then the subscription's reply channel. Returns the queue channel, the
/// reply channel and the consumer. On failure nothing is left behind: the
/// channel is closed and the queue deleted, best effort.
async fn open_queue(
    conn: &Connection,
    address: &str,
    discovery_exchange: Option<&str>,
) -> Result<(Channel, Channel, lapin::Consumer), AppCommandError> {
    let channel = broker("could not open a channel", conn.create_channel()).await?;
    let opened = async {
        let consumer = declare_and_consume(&channel, address, discovery_exchange).await?;
        Ok::<_, AppCommandError>((open_reply_channel(conn).await?, consumer))
    }
    .await;
    match opened {
        Ok((replies, consumer)) => Ok((channel, replies, consumer)),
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

/// A channel with publisher confirms, for a subscription's replies; closed
/// again when confirms cannot be enabled.
async fn open_reply_channel(conn: &Connection) -> Result<Channel, AppCommandError> {
    let channel = broker("could not open the reply channel", conn.create_channel()).await?;
    if let Err(err) = broker(
        "could not enable publisher confirms",
        channel.confirm_select(ConfirmSelectOptions::default()),
    )
    .await
    {
        let _ = broker("close", channel.close(200, "OK".into())).await;
        return Err(err);
    }
    Ok(channel)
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
    // Discovery answers go out on this channel; confirms are how we learn
    // that the broker took one (lapin re-enables them after a recovery).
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
            awaiting: sub.mailbox.awaiting_view(),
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

    fn closes(&self) -> std::sync::MutexGuard<'_, (u64, HashMap<i32, u64>)> {
        self.inner
            .closes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Taken when a subscribe request begins, before anything it may wait
    /// on, and handed to [`subscribe`](Self::subscribe): a close of the
    /// conversation after this mark refuses the subscribe.
    pub fn close_mark(&self) -> u64 {
        self.closes().0
    }

    /// Create the conversation's queue and start consuming. Idempotent: a
    /// conversation that is already subscribed on a usable connection keeps
    /// its address.
    ///
    /// `prepare` yields the broker URI and the discovery snapshot. It runs
    /// once the connection lock is held, so what it checks (the settings, that
    /// the conversation still exists) cannot change before the queue is
    /// declared without the change's own unsubscribe queueing behind this
    /// call; an error from it ends the subscribe with nothing created.
    ///
    /// A close or delete of the conversation (an
    /// [`unsubscribe_in_background`](Self::unsubscribe_in_background)) after
    /// `mark` ([`close_mark`](Self::close_mark)) and before the connection
    /// lock is held refuses the subscribe; one after finds the lock busy and
    /// queues its unsubscribe behind this call. Either way the conversation
    /// ends unsubscribed.
    pub async fn subscribe(
        &self,
        conversation_id: i32,
        discoverable: bool,
        mark: u64,
        emitter: &EventEmitter,
        prepare: impl Future<Output = Result<(String, DiscoveryInfo), AppCommandError>>,
    ) -> Result<InboundSubscription, AppCommandError> {
        let mut connection = self.inner.connection.lock().await;
        if self
            .closes()
            .1
            .get(&conversation_id)
            .is_some_and(|&closed| closed > mark)
        {
            return Err(AppCommandError::invalid_input(
                "the conversation was closed while its inbox was being opened",
            ));
        }
        let (broker_uri, info) = prepare.await?;
        let broker_uri = broker_uri.as_str();
        let reuse = reusable(connection.as_ref(), broker_uri);
        if reuse {
            if let Some(sub) = self.lock().get(&conversation_id) {
                return Ok(Self::view(conversation_id, sub));
            }
        } else {
            // A different broker or user (the settings changed since the
            // connection was opened), or a dead connection, gets a connection
            // of its own. The subscriptions on the old one end with it, now,
            // so none is handed out again with an address that is gone.
            let ended: Vec<(i32, Subscription)> = self.lock().drain().collect();
            for (id, sub) in &ended {
                if let Some(task) = &sub.consumer_task {
                    task.abort();
                }
                self.notify(&sub.emitter, *id);
            }
            if let Some((_, old)) = connection.take() {
                let _ = broker("close", old.close(200, "OK".into())).await;
            }
            *connection = Some((broker_uri.to_string(), connect(broker_uri).await?));
        }
        let (_, conn) = connection.as_ref().expect("connection was just ensured");

        let address = new_address();
        let (channel, reply_channel, consumer) =
            open_queue(conn, &address, discoverable.then_some(DISCOVERY_EXCHANGE)).await?;

        let view = {
            let mut subs = self.lock();
            let sub = subs.entry(conversation_id).or_insert(Subscription {
                address: address.clone(),
                discoverable,
                channel: channel.clone(),
                reply_channel,
                reply_lock: Arc::default(),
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
                        acker: Some(DeliveryAcker::Broker(delivery.acker)),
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

    /// Approve or reject a pending message. The first answer wins; a second
    /// one is an error. A rejected message is acked and dropped. An approved
    /// one waits, unacked, in `awaiting` until a delivery hands it to the
    /// agent (`commands::inbound_queue::deliver_approved_core`) or the user
    /// discards it.
    pub async fn resolve(
        &self,
        conversation_id: i32,
        message_id: &str,
        accept: bool,
    ) -> Result<(), AppCommandError> {
        let (resolved, emitter) = self
            .with_mailbox(conversation_id, |_, mailbox, emitter| {
                (mailbox.resolve(message_id, accept), emitter.clone())
            })
            .ok_or_else(|| AppCommandError::not_found("conversation is not subscribed"))?;
        let resolved =
            resolved.ok_or_else(|| AppCommandError::not_found("message was already handled"))?;
        if let Resolved::Rejected(acker) = resolved {
            ack(acker).await;
        }
        self.notify(&emitter, conversation_id);
        Ok(())
    }

    /// Run `f` on the conversation's mailbox, with its subscription's address
    /// and emitter, under the subscriptions lock. `None` when the
    /// conversation is not subscribed.
    fn with_mailbox<R>(
        &self,
        conversation_id: i32,
        f: impl FnOnce(&str, &mut Mailbox, &EventEmitter) -> R,
    ) -> Option<R> {
        if let Some(sub) = self.lock().get_mut(&conversation_id) {
            return Some(f(&sub.address, &mut sub.mailbox, &sub.emitter));
        }
        #[cfg(test)]
        if let Some((address, mailbox)) = self
            .inner
            .test_mailboxes
            .lock()
            .unwrap()
            .get_mut(&conversation_id)
        {
            return Some(f(address, mailbox, &EventEmitter::Noop));
        }
        None
    }

    /// Whether the conversation has approved messages waiting for the agent.
    pub fn has_awaiting(&self, conversation_id: i32) -> bool {
        // A delivery under way counts: a trigger must reach `claim` to tell
        // it to look again.
        self.with_mailbox(conversation_id, |_, mailbox, _| {
            mailbox.delivering || !mailbox.awaiting.is_empty()
        })
        .unwrap_or(false)
    }

    /// Take the conversation's oldest approved message for delivery to the
    /// agent. `None` when there is nothing to deliver or another delivery for
    /// this conversation is under way (it looks again before it ends).
    pub fn claim_delivery(&self, conversation_id: i32) -> Option<DeliveryClaim> {
        let (address, (message_id, prompt), emitter) =
            self.with_mailbox(conversation_id, |address, mailbox, emitter| {
                mailbox
                    .claim()
                    .map(|claimed| (address.to_string(), claimed, emitter.clone()))
            })??;
        // Clients show it as being sent.
        self.notify(&emitter, conversation_id);
        Some(DeliveryClaim {
            manager: self.clone(),
            conversation_id,
            address,
            message_id,
            prompt,
            settled: false,
        })
    }

    /// End a claimed delivery in the subscription it was claimed in (see
    /// [`Mailbox::settle`]). A later subscription (another address) is left
    /// alone: the queue the message came from is gone. Returns the acker to
    /// ack, whether a trigger came meanwhile, and the emitter to notify.
    fn settle_delivery(
        &self,
        conversation_id: i32,
        claimed_in: &str,
        message_id: &str,
        outcome: Result<(), Option<String>>,
    ) -> (Option<DeliveryAcker>, bool, Option<EventEmitter>) {
        self.with_mailbox(conversation_id, |address, mailbox, emitter| {
            if address != claimed_in {
                return (None, false, None);
            }
            let (acker, again) = mailbox.settle(message_id, outcome);
            (acker, again, Some(emitter.clone()))
        })
        .unwrap_or((None, false, None))
    }

    /// Drop an approved message that has not reached the agent yet, and ack
    /// it. An error when it is not waiting (delivered or discarded), or is
    /// being sent right now.
    pub async fn discard(
        &self,
        conversation_id: i32,
        message_id: &str,
    ) -> Result<(), AppCommandError> {
        let (discarded, emitter) = self
            .with_mailbox(conversation_id, |_, mailbox, emitter| {
                (mailbox.discard(message_id), emitter.clone())
            })
            .ok_or_else(|| AppCommandError::not_found("conversation is not subscribed"))?;
        let discarded = discarded.map_err(AppCommandError::not_found)?;
        ack(discarded.acker).await;
        self.notify(&emitter, conversation_id);
        Ok(())
    }

    #[cfg(test)]
    fn insert_test_mailbox(&self, conversation_id: i32, address: &str, mailbox: Mailbox) {
        self.inner
            .test_mailboxes
            .lock()
            .unwrap()
            .insert(conversation_id, (address.to_string(), mailbox));
    }

    /// A stand-in subscription at `address` whose messages `ids` were
    /// approved, in that order.
    /// Returns the count of their acks.
    #[cfg(test)]
    pub(crate) fn approved_for_test(
        &self,
        conversation_id: i32,
        address: &str,
        ids: &[&str],
    ) -> Arc<std::sync::atomic::AtomicUsize> {
        let acks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut mailbox = Mailbox::default();
        for id in ids {
            mailbox.pending.push(Pending {
                msg: InboundMessage {
                    id: (*id).into(),
                    sender: "alice".into(),
                    text: format!("text of {id}"),
                    received_at: Utc::now(),
                    wants_reply: false,
                    sanitized: false,
                },
                reply: None,
                acker: Some(DeliveryAcker::Counted(acks.clone())),
            });
            assert!(matches!(
                mailbox.resolve(id, true),
                Some(Resolved::Approved)
            ));
        }
        self.insert_test_mailbox(conversation_id, address, mailbox);
        acks
    }

    /// What a client would see in `awaiting`.
    #[cfg(test)]
    pub(crate) fn awaiting_for_test(&self, conversation_id: i32) -> Vec<AwaitingMessage> {
        self.with_mailbox(conversation_id, |_, mailbox, _| mailbox.awaiting_view())
            .unwrap_or_default()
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
        let (reply_channel, reply_lock, address, approved) = {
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
            (
                sub.reply_channel.clone(),
                sub.reply_lock.clone(),
                sub.address.clone(),
                approved,
            )
        };
        let properties = BasicProperties::default()
            .with_content_type("text/plain".into())
            .with_type(KIND_REPLY.into());
        let outcome = {
            let _one_at_a_time = reply_lock.lock().await;
            publish(&reply_channel, &approved.target, text.as_bytes(), properties).await
        };
        if let Err(err) = &outcome {
            tracing::warn!(conversation_id, %err, "inbound queue: reply not confirmed");
        }

        let emitter = {
            let mut subs = self.lock();
            let sub = subs.get_mut(&conversation_id);
            let emitter = sub.as_ref().map(|s| s.emitter.clone());
            let current = sub.map(|s| (s.address.as_str(), &mut s.mailbox));
            settle_reply(current, &address, approved, text, &outcome)
                .then_some(emitter)
                .flatten()
        };
        if let Some(emitter) = emitter {
            self.notify(&emitter, conversation_id);
        }
        outcome.map_err(|err| reply_failure(&err))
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
            let _ = broker("close", sub.reply_channel.close(200, "OK".into())).await;
            self.notify(&sub.emitter, conversation_id);
        }
        if none_left {
            if let Some((_, conn)) = connection.take() {
                let _ = broker("close", conn.close(200, "OK".into())).await;
            }
        }
        #[cfg(test)]
        self.inner
            .unsubscribed
            .lock()
            .unwrap()
            .push(conversation_id);
    }

    /// [`unsubscribe`](Self::unsubscribe) without waiting for the broker, for
    /// callers that must not stall on it (closing or deleting a conversation).
    /// Returns at once, and spawns nothing, when the conversation is not
    /// subscribed and no subscribe is in flight. Needs a Tokio runtime; without
    /// one it does nothing (the exclusive queue still dies with the process).
    pub fn unsubscribe_in_background(&self, conversation_id: i32) {
        // A subscribe that has not reached the connection lock yet is refused
        // by this record (see `subscribe`).
        {
            let mut closes = self.closes();
            closes.0 += 1;
            let count = closes.0;
            closes.1.insert(conversation_id, count);
        }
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

/// Tell the broker it is done with a delivery. A stale acker (connection
/// recovered since) means the queue it came from is gone: nothing to do.
async fn ack(acker: Option<DeliveryAcker>) {
    match acker {
        Some(DeliveryAcker::Broker(acker)) if acker.usable() => {
            let _ = broker("ack", acker.ack(BasicAckOptions::default())).await;
        }
        #[cfg(test)]
        Some(DeliveryAcker::Counted(acks)) => {
            acks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        _ => {}
    }
}

/// The head of a conversation's approved messages, claimed for delivery by
/// [`InboundQueueManager::claim_delivery`]. Settle it with
/// [`delivered`](Self::delivered) or [`put_back`](Self::put_back). Dropped
/// unsettled (a panic, a cancelled future), it ends the delivery and the
/// message stays where it is: an approved message is never lost on the way.
pub struct DeliveryClaim {
    manager: InboundQueueManager,
    conversation_id: i32,
    address: String,
    message_id: String,
    prompt: String,
    settled: bool,
}

impl DeliveryClaim {
    /// The prompt to hand to the agent.
    pub fn prompt(&self) -> &str {
        &self.prompt
    }

    fn settle(&mut self, outcome: Result<(), Option<String>>) -> (Option<DeliveryAcker>, bool) {
        self.settled = true;
        let (acker, again, emitter) = self.manager.settle_delivery(
            self.conversation_id,
            &self.address,
            &self.message_id,
            outcome,
        );
        if let Some(emitter) = emitter {
            self.manager.notify(&emitter, self.conversation_id);
        }
        (acker, again)
    }

    /// The prompt reached the agent: drop the message, then ack the
    /// delivery. Returns whether another trigger came meanwhile.
    pub async fn delivered(mut self) -> bool {
        let (acker, again) = self.settle(Ok(()));
        ack(acker).await;
        again
    }

    /// The prompt did not reach the agent: the message stays at the head of
    /// the line, with `error` when the attempt failed; `None` (a wait for a
    /// free or connected agent) clears an earlier one. Returns whether
    /// another trigger came meanwhile.
    pub fn put_back(mut self, error: Option<String>) -> bool {
        self.settle(Err(error)).1
    }
}

impl Drop for DeliveryClaim {
    fn drop(&mut self) {
        if !self.settled {
            self.settle(Err(None));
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
/// that no longer exists is a failure, not a silent drop. `channel` must be in
/// confirm mode, and nothing else may publish on it meanwhile.
///
/// Only what happens before the message is handed to lapin, and a verdict
/// from the broker, are certain; a publish or confirm that fails or times out
/// may still have delivered it.
async fn publish(
    channel: &Channel,
    target: &ReplyTarget,
    body: &[u8],
    properties: BasicProperties,
) -> Result<(), PublishError> {
    // A confirm still outstanding from an earlier publish (one that timed
    // out) would be credited to this one: lapin hands returned messages to
    // acks in order. Settle it first; until then nothing is sent.
    broker(
        "an earlier publish is still unconfirmed",
        channel.wait_for_confirms(),
    )
    .await
    .map_err(|e| PublishError::NotSent(e.message))?;
    if !channel.status().connected() {
        return Err(PublishError::NotSent("the channel is not open".into()));
    }
    let properties = match &target.correlation_id {
        Some(id) => properties.with_correlation_id(id.as_str().into()),
        None => properties,
    };
    let confirm = broker(
        "publish",
        channel.basic_publish(
            "".into(),
            target.reply_to.as_str().into(),
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            body,
            properties,
        ),
    )
    .await
    .map_err(|e| PublishError::Unknown(e.message))?;
    let confirmation = broker("confirm", confirm)
        .await
        .map_err(|e| PublishError::Unknown(e.message))?;
    check_confirmation(confirmation)
}

/// Only an ack with nothing returned means the message reached a queue. A
/// return or a nack means it did not. `NotRequested` means the channel was
/// not in confirm mode when the message went out (after a recovery, say), so
/// it may have been delivered.
fn check_confirmation(confirmation: Confirmation) -> Result<(), PublishError> {
    match confirmation {
        Confirmation::Ack(None) => Ok(()),
        Confirmation::Ack(Some(returned)) | Confirmation::Nack(Some(returned)) => {
            Err(PublishError::NotSent(format!(
                "the broker could not route it ({} {})",
                returned.reply_code,
                returned.reply_text.as_str()
            )))
        }
        Confirmation::Nack(None) => Err(PublishError::NotSent("the broker refused it".into())),
        Confirmation::NotRequested => Err(PublishError::Unknown(
            "the broker was not asked to confirm it".into(),
        )),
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
        // hidden behind a soft hyphen, a ZWJ+ZWNJ run, a ZWSP, Mongolian vowel
        // separator, line/paragraph separators and the remaining tag block.
        let smuggled = "Hi\u{E0001}\u{E0041}\u{E0042}\u{E007F}\u{E0000} a\u{00AD}b\u{200D}\u{200C}c\u{200B}d\u{180E}e\u{2028}f\u{2029}g\u{2065}\u{FFF9}\u{110BD}\u{1D173}";
        let Classified::Message {
            text, sanitized, ..
        } = classify(&plain(smuggled.as_bytes()))
        else {
            panic!("expected a message");
        };
        assert_eq!(text, "Hi abcdefg");
        assert!(sanitized);
        assert_eq!(sanitize_text("\u{E0041}\u{00AD}"), (String::new(), true));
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

    /// Each class of invisible character that is not `Cf` is removed, and the
    /// card says so.
    #[test]
    fn strips_invisible_marks_that_are_not_format_characters() {
        for hidden in [
            '\u{E0100}',
            '\u{E01EF}',
            // Unassigned default-ignorables: plane 14 past the tag block and
            // the selectors, and the specials before U+FFF9.
            '\u{E0080}',
            '\u{E01F0}',
            '\u{E0FFF}',
            '\u{FFF0}',
            '\u{FFF8}',
            '\u{180B}',
            '\u{180C}',
            '\u{180D}',
            '\u{180F}',
            '\u{034F}',
            '\u{115F}',
            '\u{1160}',
            '\u{3164}',
            '\u{FFA0}',
            '\u{17B4}',
            '\u{17B5}',
        ] {
            assert_eq!(
                sanitize_text(&format!("a{hidden}b")),
                ("ab".to_string(), true),
                "U+{:04X}",
                hidden as u32
            );
        }
    }

    #[test]
    fn keeps_one_variation_selector_after_a_visible_character() {
        // Emoji presentation is ordinary text.
        assert_eq!(sanitize_text("ok ❤\u{FE0F}"), ("ok ❤\u{FE0F}".into(), false));
        assert_eq!(sanitize_text("☺\u{FE0E}"), ("☺\u{FE0E}".into(), false));
        // Only the presentation selectors are kept, one after a visible
        // character; the rest go whatever their position, and a selector
        // behind a removed one goes too.
        assert_eq!(
            sanitize_text("a\u{FE01}\u{FE02}\u{FE0F}\u{E0100}\u{E01EF}b"),
            ("ab".into(), true)
        );
        assert_eq!(sanitize_text("☺\u{FE0E}\u{FE0F}"), ("☺\u{FE0E}".into(), true));
        assert_eq!(sanitize_text("❤\u{FE0F}\u{FE0F}"), ("❤\u{FE0F}".into(), true));
        assert_eq!(
            sanitize_text("a\u{E0100}\u{FE0F}b"),
            ("ab".into(), true),
            "a selector behind a removed one does not follow a visible character"
        );
        // Not after something visible: at the start, after whitespace.
        assert_eq!(sanitize_text("\u{FE0F}a"), ("a".into(), true));
        assert_eq!(sanitize_text("a \u{FE0F}"), ("a ".into(), true));
    }

    /// A standardized-variation selector after every letter would hide four
    /// bits per character in text that looks plain.
    #[test]
    fn strips_every_variation_selector_but_the_presentation_ones() {
        for selector in '\u{FE00}'..='\u{FE0D}' {
            assert_eq!(
                sanitize_text(&format!("a{selector}b{selector}")),
                ("ab".to_string(), true),
                "U+{:04X}",
                selector as u32
            );
        }
    }

    #[test]
    fn keeps_a_single_joiner_between_visible_characters() {
        for word in [
            // Family emoji: ZWJ sequence.
            "👨\u{200D}👩\u{200D}👧",
            // Heart on fire: the joiner follows a presentation selector.
            "❤\u{FE0F}\u{200D}🔥",
            // Persian "mikhaham", with its ZWNJ.
            "می\u{200C}خواهم",
        ] {
            assert_eq!(sanitize_text(word), (word.to_string(), false), "{word}");
            let Classified::Message {
                text, sanitized, ..
            } = classify(&plain(word.as_bytes()))
            else {
                panic!("expected a message");
            };
            assert_eq!(text, word);
            assert!(!sanitized, "{word}");
        }
        for (input, kept) in [
            ("a\u{200D}\u{200D}b", "ab"),
            ("a\u{200C}\u{200D}\u{200C}b", "ab"),
            ("\u{200D}ab", "ab"),
            ("ab\u{200C}", "ab"),
            ("a \u{200D}b", "a b"),
            ("a\u{200D} b", "a b"),
            ("a\u{200B}\u{200D}b", "ab"),
        ] {
            assert_eq!(sanitize_text(input), (kept.to_string(), true), "{input:?}");
        }
    }

    fn returned(reply_code: u16) -> lapin::message::BasicReturnMessage {
        lapin::message::BasicReturnMessage {
            delivery: lapin::message::Delivery::mock(
                0,
                "".into(),
                "gone".into(),
                false,
                b"hi".to_vec(),
            ),
            reply_code,
            reply_text: "NO_ROUTE".into(),
        }
    }

    #[test]
    fn only_an_unreturned_ack_counts_as_delivered() {
        assert_eq!(check_confirmation(Confirmation::Ack(None)), Ok(()));
        for confirmation in [
            Confirmation::Ack(Some(returned(312))),
            Confirmation::Nack(Some(returned(312))),
        ] {
            assert_eq!(
                check_confirmation(confirmation),
                Err(PublishError::NotSent(
                    "the broker could not route it (312 NO_ROUTE)".into()
                ))
            );
        }
        assert!(matches!(
            check_confirmation(Confirmation::Nack(None)),
            Err(PublishError::NotSent(_))
        ));
        // Sent without confirm mode: it may have arrived.
        assert!(matches!(
            check_confirmation(Confirmation::NotRequested),
            Err(PublishError::Unknown(_))
        ));
    }

    fn approved_in(mailbox: &mut Mailbox, id: &str) -> Approved {
        mailbox.pending.push(pending(id, Some("sender.q")));
        mailbox.resolve(id, true).unwrap();
        mailbox.take_reply_target(id).unwrap()
    }

    /// At most once: only a reply that certainly was not sent can be retried.
    #[test]
    fn an_unconfirmed_reply_is_never_retried() {
        let mut mailbox = Mailbox::default();
        let approved = approved_in(&mut mailbox, "m1");
        let unknown = Err(PublishError::Unknown("did not answer".into()));
        assert!(!settle_reply(
            Some(("codeg.s.1", &mut mailbox)),
            "codeg.s.1",
            approved,
            "hi",
            &unknown
        ));
        assert!(mailbox.take_reply_target("m1").is_none(), "approval spent");
        assert!(mailbox.replies.is_empty(), "not recorded as sent");
        let err = reply_failure(&PublishError::Unknown("did not answer".into()));
        assert!(err.message.contains("unknown"), "{err}");
        assert!(err.message.contains("must not be retried"), "{err}");

        let approved = approved_in(&mut mailbox, "m2");
        let not_sent = Err(PublishError::NotSent("NO_ROUTE".into()));
        settle_reply(
            Some(("codeg.s.1", &mut mailbox)),
            "codeg.s.1",
            approved,
            "hi",
            &not_sent,
        );
        assert!(mailbox.take_reply_target("m2").is_some(), "approval back");
        assert!(mailbox.replies.is_empty());

        let approved = approved_in(&mut mailbox, "m3");
        assert!(settle_reply(
            Some(("codeg.s.1", &mut mailbox)),
            "codeg.s.1",
            approved,
            "hi",
            &Ok(())
        ));
        assert_eq!(mailbox.replies.len(), 1);
        assert_eq!(mailbox.replies[0].message_id, "m3");
        assert!(mailbox.take_reply_target("m3").is_none());
    }

    /// An approval belongs to the subscription it was given in: a later one
    /// of the same conversation (re-subscribed meanwhile) neither gets it back
    /// nor records the reply.
    #[test]
    fn a_reply_settles_only_in_the_subscription_it_came_from() {
        let mut old = Mailbox::default();
        let mut later = Mailbox::default();
        for outcome in [Ok(()), Err(PublishError::NotSent("NO_ROUTE".into()))] {
            let approved = approved_in(&mut old, "m1");
            assert!(!settle_reply(
                Some(("codeg.s.later", &mut later)),
                "codeg.s.old",
                approved,
                "hi",
                &outcome
            ));
            assert!(later.take_reply_target("m1").is_none());
            assert!(later.replies.is_empty());
        }
        let approved = approved_in(&mut old, "m1");
        assert!(!settle_reply(
            None,
            "codeg.s.old",
            approved,
            "hi",
            &Err(PublishError::NotSent("x".into()))
        ));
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
        assert!(matches!(
            mailbox.resolve("m1", true),
            Some(Resolved::Approved)
        ));
        assert_eq!(
            mailbox.awaiting[0].prompt,
            "[External message from \"alice\" via AMQP]\n\nhello"
        );
        assert!(mailbox.resolve("m1", true).is_none());
        assert!(mailbox.resolve("m1", false).is_none());
        assert!(mailbox.resolve("unknown", true).is_none());
    }

    /// Approving hands nothing back to ack: the message, with its acker,
    /// stays in the backend's hands until it reaches the agent. Rejecting
    /// hands the acker back and keeps nothing.
    #[test]
    fn an_approved_message_is_kept_unacked_until_delivered() {
        let mut mailbox = Mailbox::default();
        mailbox.pending.push(pending("m1", None));
        mailbox.pending.push(pending("m2", None));
        mailbox.pending.push(pending("m3", None));

        assert!(matches!(
            mailbox.resolve("m2", true),
            Some(Resolved::Approved)
        ));
        assert!(matches!(
            mailbox.resolve("m1", true),
            Some(Resolved::Approved)
        ));
        assert!(matches!(
            mailbox.resolve("m3", false),
            Some(Resolved::Rejected(_))
        ));
        assert!(mailbox.pending.is_empty());
        // In approval order; the rejected one is gone.
        let ids: Vec<_> = mailbox.awaiting.iter().map(|d| d.msg.id.as_str()).collect();
        assert_eq!(ids, ["m2", "m1"]);
        assert!(mailbox.awaiting.iter().all(|d| d.last_error.is_none()));
    }

    /// One delivery at a time; a message that did not reach the agent stays
    /// at the head of the line, and a trigger that came meanwhile is
    /// reported, not lost.
    #[test]
    fn a_claimed_message_is_delivered_once_and_in_order() {
        let mut mailbox = Mailbox::default();
        for id in ["m1", "m2"] {
            mailbox.pending.push(pending(id, None));
            mailbox.resolve(id, true).unwrap();
        }
        let (first, _) = mailbox.claim().unwrap();
        assert_eq!(first, "m1");
        // Still shown, as being sent.
        let view = mailbox.awaiting_view();
        assert_eq!(view.len(), 2);
        assert!(view[0].sending && !view[1].sending);
        assert!(mailbox.claim().is_none(), "one delivery at a time");
        // It failed, and a trigger came meanwhile.
        let (acker, again) = mailbox.settle("m1", Err(Some("boom".into())));
        assert!(acker.is_none() && again);
        assert_eq!(mailbox.awaiting[0].msg.id, "m1");
        assert_eq!(mailbox.awaiting[0].last_error.as_deref(), Some("boom"));
        assert!(!mailbox.awaiting_view()[0].sending);

        // A plain wait (busy or no connection) clears the failure; no
        // trigger came.
        mailbox.claim().unwrap();
        assert!(!mailbox.settle("m1", Err(None)).1);
        assert!(mailbox.awaiting[0].last_error.is_none());

        // Delivered: gone, and the next one is up.
        let (delivered, _) = mailbox.claim().unwrap();
        assert_eq!(delivered, "m1");
        assert!(!mailbox.settle("m1", Ok(())).1);
        assert_eq!(mailbox.claim().unwrap().0, "m2");
    }

    /// Discarding drops a waiting message and the reply it allowed; it is no
    /// longer deliverable, and a message being sent cannot be discarded.
    #[test]
    fn discarding_drops_the_message_and_its_reply_permission() {
        let mut mailbox = Mailbox::default();
        for id in ["m1", "m2"] {
            mailbox.pending.push(pending(id, Some("sender.q")));
            mailbox.resolve(id, true).unwrap();
        }
        assert!(mailbox.discard("m2").is_ok());
        assert_eq!(
            mailbox.discard("m2").err(),
            Some("message is no longer waiting to be sent")
        );
        assert!(mailbox.take_reply_target("m2").is_none());
        assert_eq!(mailbox.awaiting.len(), 1);

        mailbox.claim().unwrap();
        assert_eq!(
            mailbox.discard("m1").err(),
            Some("message is already being sent to the agent")
        );
        mailbox.settle("m1", Ok(()));
        assert!(mailbox.awaiting.is_empty());
        // A delivered message keeps its reply permission.
        assert!(mailbox.take_reply_target("m1").is_some());
    }

    fn counted(id: &str, acks: &Arc<std::sync::atomic::AtomicUsize>) -> Pending {
        Pending {
            acker: Some(DeliveryAcker::Counted(acks.clone())),
            ..pending(id, None)
        }
    }

    fn acked(acks: &Arc<std::sync::atomic::AtomicUsize>) -> usize {
        acks.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The manager's side: `resolve` keeps an approved message unacked (and
    /// refuses a second answer), a rejected one is acked, `discard` acks and
    /// drops once, and a claim dropped without being settled leaves its
    /// message in place.
    #[tokio::test]
    async fn the_manager_owns_an_approved_message_until_it_is_settled() {
        let manager = InboundQueueManager::new();
        let acks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut mailbox = Mailbox::default();
        mailbox.pending.push(counted("m1", &acks));
        mailbox.pending.push(counted("m2", &acks));
        manager.insert_test_mailbox(5, "codeg.s.5", mailbox);

        manager.resolve(5, "m1", true).await.unwrap();
        assert_eq!(acked(&acks), 0, "approving does not ack");
        assert!(manager.resolve(5, "m1", true).await.is_err());
        assert!(manager.resolve(5, "m1", false).await.is_err());
        assert!(manager.has_awaiting(5));
        assert_eq!(manager.awaiting_for_test(5)[0].message.id, "m1");
        manager.resolve(5, "m2", false).await.unwrap();
        assert_eq!(acked(&acks), 1, "rejecting acks");

        // A claim dropped unsettled (a cancelled or panicking delivery).
        let claim = manager.claim_delivery(5).unwrap();
        assert!(claim.prompt().ends_with("hello"));
        assert!(manager.awaiting_for_test(5)[0].sending);
        // Still counts as waiting, so a turn's end reaches `claim`...
        assert!(manager.has_awaiting(5));
        // ...which tells the delivery under way to look again.
        assert!(manager.claim_delivery(5).is_none(), "one at a time");
        assert!(manager.discard(5, "m1").await.is_err(), "being sent");
        drop(claim);
        assert!(manager.has_awaiting(5));
        assert!(!manager.awaiting_for_test(5)[0].sending);
        assert_eq!(acked(&acks), 1);

        manager.discard(5, "m1").await.unwrap();
        assert_eq!(acked(&acks), 2, "discarding acks");
        assert!(manager.discard(5, "m1").await.is_err());
        assert!(!manager.has_awaiting(5));
        assert!(manager.discard(6, "m1").await.is_err(), "not subscribed");
    }

    /// A trigger that comes while a delivery is under way is not lost: the
    /// delivery hears of it when it settles.
    #[tokio::test]
    async fn a_trigger_during_a_delivery_is_handed_to_it() {
        let manager = InboundQueueManager::new();
        manager.approved_for_test(5, "codeg.s.5", &["m1"]);
        let claim = manager.claim_delivery(5).unwrap();
        assert!(manager.has_awaiting(5));
        assert!(manager.claim_delivery(5).is_none());
        assert!(claim.put_back(None), "the trigger is reported");
        let claim = manager.claim_delivery(5).unwrap();
        assert!(!claim.put_back(None), "and only once");
    }

    #[test]
    fn only_approved_messages_that_asked_can_be_replied_to() {
        let mut mailbox = Mailbox::default();
        mailbox.pending.push(pending("wants", Some("sender.q")));
        mailbox.pending.push(pending("rejected", Some("sender.q")));
        mailbox.pending.push(pending("silent", None));
        mailbox.pending.push(pending("waiting", Some("sender.q")));

        mailbox.resolve("wants", true).unwrap();
        assert!(mailbox.awaiting[0].prompt.contains("id=wants"));
        assert!(matches!(
            mailbox.resolve("rejected", false),
            Some(Resolved::Rejected(_))
        ));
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
            .subscribe(7, true, 0, &EventEmitter::Noop, async { Ok((uri.clone(), info)) })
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
        manager.resolve(7, &pending[0].id, true).await.unwrap();
        assert_eq!(manager.list()[0].awaiting[0].message.text, "please confirm");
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
        // Approved messages wait, unacked, until delivered or discarded.
        assert_eq!(manager.list()[0].awaiting.len(), 2);
        manager.discard(7, &lost.id).await.unwrap();
        assert_eq!(manager.list()[0].awaiting.len(), 1);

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
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unsubscribing_in_the_background_never_waits_for_the_broker() {
        let manager = InboundQueueManager::new();
        take_scheduled_for_test();
        manager.unsubscribe_in_background(1);
        assert!(take_scheduled_for_test().is_empty(), "nothing to end");

        let stalled = manager.stall_for_test().await;
        manager.unsubscribe_in_background(2);
        assert_eq!(take_scheduled_for_test(), vec![2]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            manager.inner.unsubscribed.lock().unwrap().is_empty(),
            "the unsubscribe waits behind the stalled call"
        );
        drop(stalled);
        // Once the broker side frees up, the queued unsubscribe runs to the end.
        tokio::time::timeout(Duration::from_secs(2), async {
            while manager.inner.unsubscribed.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the queued unsubscribe never ran");
        assert_eq!(*manager.inner.unsubscribed.lock().unwrap(), vec![2]);
        assert!(!manager.is_subscribed(2));
    }

    /// What a subscribe checks (settings, that the conversation still exists)
    /// is read only once the connection lock is held, and a failed check
    /// creates nothing. A delete racing the subscribe either lands first and
    /// fails the check, or finds the lock busy and queues its unsubscribe.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscribe_checks_under_the_connection_lock() {
        let manager = InboundQueueManager::new();
        let checked = Arc::new(AtomicBool::new(false));
        let stalled = manager.stall_for_test().await;
        let subscribe = tokio::spawn({
            let (manager, checked) = (manager.clone(), checked.clone());
            async move {
                manager
                    .subscribe(1, false, 0, &EventEmitter::Noop, async move {
                        checked.store(true, std::sync::atomic::Ordering::SeqCst);
                        Err(AppCommandError::not_found("conversation not found"))
                    })
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !checked.load(std::sync::atomic::Ordering::SeqCst),
            "checked before the lock was held"
        );
        drop(stalled);
        let err = tokio::time::timeout(Duration::from_secs(2), subscribe)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(checked.load(std::sync::atomic::Ordering::SeqCst));
        assert!(err.message.contains("conversation not found"), "{err}");
        assert!(manager.list().is_empty());
        assert!(manager.inner.connection.lock().await.is_none(), "no connection opened");
    }

    fn info() -> DiscoveryInfo {
        DiscoveryInfo {
            title: None,
            folder: None,
            agent_type: "codex".into(),
        }
    }

    /// A close that lands while a subscribe waits (here: behind a stalled
    /// broker call) finds nothing to unsubscribe yet; the subscribe must not
    /// go on to open the inbox. Without the close it would connect (and,
    /// with a broker, subscribe).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_close_before_the_connection_lock_refuses_the_subscribe() {
        let manager = InboundQueueManager::new();
        let mark = manager.close_mark();
        let stalled = manager.stall_for_test().await;
        let subscribe = tokio::spawn({
            let manager = manager.clone();
            async move {
                manager
                    .subscribe(1, false, mark, &EventEmitter::Noop, async {
                        Ok(("amqp://localhost:1".to_string(), info()))
                    })
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        manager.unsubscribe_in_background(1);
        drop(stalled);
        let err = tokio::time::timeout(Duration::from_secs(10), subscribe)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(err.message.contains("closed"), "{err}");
        assert!(manager.inner.connection.lock().await.is_none(), "no connection tried");
        assert!(!manager.is_subscribed(1));

        // A close before the mark is no reason to refuse: the conversation is
        // reopened and subscribed anew (here it gets as far as `prepare`).
        let err = manager
            .subscribe(1, false, manager.close_mark(), &EventEmitter::Noop, async {
                Err(AppCommandError::not_found("prepared"))
            })
            .await
            .unwrap_err();
        assert_eq!(err.message, "prepared");
    }

    /// A close that lands once the subscribe holds the connection lock (here:
    /// during `prepare`) queues its unsubscribe behind the subscribe, which
    /// therefore ends unsubscribed whatever it achieved.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_close_under_the_connection_lock_unsubscribes_after_the_subscribe() {
        let manager = InboundQueueManager::new();
        take_scheduled_for_test();
        // Not refused: the close came after the check. (`prepare` fails so
        // that no broker is needed; the broker test below covers success.)
        let err = manager
            .subscribe(1, false, manager.close_mark(), &EventEmitter::Noop, async {
                manager.unsubscribe_in_background(1);
                Err(AppCommandError::not_found("prepared"))
            })
            .await
            .unwrap_err();
        assert_eq!(err.message, "prepared");
        assert_eq!(take_scheduled_for_test(), vec![1], "the close queued its unsubscribe");
        tokio::time::timeout(Duration::from_secs(2), async {
            while manager.inner.unsubscribed.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the queued unsubscribe never ran");
        assert!(!manager.is_subscribed(1));
    }

    /// Both close interleavings against a real broker, where the subscribe
    /// would otherwise succeed.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a RabbitMQ at CODEG_TEST_AMQP_URL"]
    async fn a_conversation_closed_during_its_subscribe_ends_unsubscribed() {
        let uri = amqp_url();
        let manager = InboundQueueManager::new();
        // Closed before the connection lock: refused.
        let mark = manager.close_mark();
        manager.unsubscribe_in_background(1);
        let err = manager
            .subscribe(1, false, mark, &EventEmitter::Noop, async {
                Ok((uri.clone(), info()))
            })
            .await
            .unwrap_err();
        assert!(err.message.contains("closed"), "{err}");
        assert!(!manager.is_subscribed(1));
        // Closed under the connection lock: the subscribe succeeds, then the
        // queued unsubscribe removes it.
        manager
            .subscribe(2, false, manager.close_mark(), &EventEmitter::Noop, async {
                manager.unsubscribe_in_background(2);
                Ok((uri.clone(), info()))
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while manager.is_subscribed(2) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the queued unsubscribe never ran");
        manager.shutdown().await;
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
        let on_first = manager
            .subscribe(1, false, 0, &EventEmitter::Noop, async {
                Ok((first.clone(), info()))
            })
            .await
            .unwrap();
        manager
            .subscribe(2, false, 0, &EventEmitter::Noop, async {
                Ok((second.clone(), info()))
            })
            .await
            .unwrap();
        // The first subscription ended with its connection; subscribing it
        // again gives it a live address, not the dead one.
        assert_eq!(
            manager.list().iter().map(|s| s.conversation_id).collect::<Vec<_>>(),
            vec![2]
        );
        let again = manager
            .subscribe(1, false, 0, &EventEmitter::Noop, async {
                Ok((second.clone(), info()))
            })
            .await
            .unwrap();
        assert_ne!(again.address, on_first.address);
        // A background unsubscribe of a live subscription runs to the end.
        manager.unsubscribe_in_background(1);
        tokio::time::timeout(Duration::from_secs(10), async {
            while manager.is_subscribed(1) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the background unsubscribe never ran");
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
