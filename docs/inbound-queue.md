# External inbox (AMQP)

A conversation can subscribe to an ephemeral RabbitMQ queue so that external
systems — a CI job, another agent, a person with a script — can send it
messages. A message never reaches the agent on its own: it shows up as a card
above the composer, and only after you approve it is it sent as a new message
in that conversation.

## Setup

1. **Settings › Message Queue**: broker URL (`amqps://host:5671/vhost`),
   username and password, then enable. Plain `amqp://` is accepted only for
   `localhost`. The password is kept in the OS keyring (desktop) or
   `tokens.json` (server), never in the database. It is only used with the URL
   and username it was saved with: testing another broker or user requires
   typing the password, and saving a new URL or username without one forgets
   the stored password.
2. In a conversation, **⋯ › External inbox › Subscribe**. Copy the address
   (`codeg.s.<32 hex>`) and give it to whoever should send.

The queue lives while the subscription does. It is deleted when you
unsubscribe, when the conversation is deleted, when you mark it completed or
cancelled (status changes codeg makes on its own do not remove it), when the
broker settings are saved, and when codeg exits. It is declared
`exclusive`, so the broker also deletes it if codeg dies. Subscriptions are not
restored on restart.

Deleting or closing a conversation never waits on the broker: the queue is
removed in the background. Each broker call gives up after a few seconds, and
codeg waits at most 2 seconds for the queues on exit; whatever is left then goes
when the connection does. Saving a different broker URL or user makes the next
subscription open a new connection; subscriptions still on the old one end at
that moment. A save waits for a subscribe in progress and then ends it, so no
subscription outlives the settings it was made with. A conversation closed
(marked completed or cancelled by you) or deleted while its subscribe is in
progress keeps no queue: if the subscribe has not yet reached the broker step
it is refused, otherwise the close's unsubscribe runs right after it. A
subscribe started after a close is not refused; the completed and cancelled
statuses are also set on conversations still in use, so the status alone
never blocks an inbox.

## Sending a message

Publish to the **default exchange** with the address as routing key:

| Property | Value |
|---|---|
| `user_id` | **Required.** Your broker username. RabbitMQ rejects the publish if it differs from the connection's user, so this is the verified sender shown on the card. |
| `content_type` | **Required.** `text/plain` |
| body | UTF-8 text, at most 16 KB |
| `reply_to`, `correlation_id` | Optional. See [Replies](#replies). |

Anything else is dropped (dead-lettered if the queue has a DLX, otherwise
discarded) and logged. Control characters (except newline and tab), every
Unicode format character (bidi controls, zero-width characters, soft hyphen,
the tag block U+E0000–E007F), the line/paragraph separators U+2028/U+2029, the
variation selectors U+E0100–E01EF and U+180B–180D/180F, and characters that
render as nothing (U+034F, the Hangul fillers U+115F/1160/3164/FFA0, U+17B4/17B5)
are stripped from the text. What ordinary text needs is kept in the one shape
it needs: a single variation selector U+FE00–FE0F directly after a visible
character (emoji presentation), and a single ZWNJ/ZWJ between two visible
characters (Persian and Indic words, emoji sequences); further selectors and
joiners, and joiners at either end, are stripped. The card says when anything
was removed.

```python
import pika
conn = pika.BlockingConnection(pika.URLParameters("amqps://ci-bot:secret@broker.example.com:5671/vhost"))
conn.channel().basic_publish(
    exchange="",
    routing_key="codeg.s.0123456789abcdef0123456789abcdef",
    body="Build 512 failed on main: test_login is flaky again.",
    properties=pika.BasicProperties(user_id="ci-bot", content_type="text/plain"),
)
```

Each queue holds at most 50 messages for at most an hour; when it is full the
broker refuses further publishes (use publisher confirms to notice). At most 20
messages per conversation are held by codeg (pending or approved and not yet
sent).

## After approval

An approved message is codeg's to deliver, not the tab's. It goes to the agent
right away when the conversation has a live connection with no turn running.
Otherwise it waits above the composer as "Approved, sending when the agent is
ready", and is sent, oldest first, when the agent's current turn ends or when a
tab's connection to the conversation comes up (after an idle disconnect, or a
reload). While it is being handed over the card says so, and it cannot be
discarded. Closing or reloading the tab does not lose it. A send that fails for
another reason (not a busy or missing agent) keeps the message and shows why,
with **Retry**; a turn end or a reconnect also tries again. **Discard** drops a
waiting message; the agent never sees it, and it can no longer be replied to.
A message goes only to a connected agent linked to the conversation, or, when
there is none (before a tab's first prompt, or after the linked agent died), to
the tab that opened the conversation last. While a linked connection is still
coming up, or the agent is running a turn of its own, the message waits.

The broker delivery is acknowledged only once the message has reached the
agent (or was rejected or discarded), so it keeps holding one of the 20 slots
until then. Waiting messages live in codeg's memory, like the queue itself:
they are dropped, unsent, when the subscription ends (unsubscribe, the
conversation closed or deleted, broker settings saved) or codeg exits. The
order between a waiting message and prompts you queued in the composer is not
guaranteed; neither is lost.

## Replies

If a message carries `reply_to`, the card says so. Approving that message also
authorises the agent to answer it **once**: the agent gets a
`reply_external_message` tool that takes the message id and a text. The reply
is published to the default exchange with routing key = your `reply_to`, your
`correlation_id`, `content_type: text/plain` and `type: codeg.reply`, as a
mandatory publish with publisher confirms, on a channel used for nothing else,
one reply at a time. It counts as sent only when the broker routed and
confirmed it. Delivery is at most once:

- When the broker certainly did not take it (the channel was not open, the
  message came back unroutable, or the broker refused it), the tool reports an
  error and the approval stays usable for another attempt.
- When the outcome is unknown (no confirm within a few seconds, or the channel
  or connection failed after the message went out), it may have reached you.
  The tool reports that delivery is unknown and must not be retried; the
  approval is used up and nothing is listed as sent.

A second reply to the same message is refused. An approval only ever comes back
to the subscription it was given in, never to a later one of the same
conversation.

The agent never chooses the destination, can only reply to messages approved
in its own conversation, and only while the subscription is alive. Sent replies
are listed in the External inbox dialog. A `reply_to` starting with `codeg.` is
refused.

The tool is offered to agents launched while the message queue is enabled.

## Discovery

Subscribing with **Discoverable** binds the queue to the fanout exchange
`codeg.discovery`. To find sessions, publish there with `user_id`,
`type: codeg.discover` and a `reply_to`; each discoverable session answers with

```json
{ "address": "codeg.s.…", "title": "…", "folder": "…", "agent_type": "…" }
```

(`type: codeg.discover.reply`, your `correlation_id`). Title and folder are as
of subscription time. Sessions not marked discoverable never answer.

## Broker permissions

Use one broker user per sender, and a separate one for codeg. Recommended
RabbitMQ permissions (`configure` / `write` / `read`):

| User | configure | write | read |
|---|---|---|---|
| codeg | `^codeg\..*` | `^(amq\.default\|codeg\..*)$` | `^codeg\..*` |
| a sender | *(its own reply queue, or empty)* | `^(amq\.default\|codeg\.discovery)$` | *(its own reply queue, or empty)* |

Do not give senders the `impersonator` tag: it lets a user set someone else's
`user_id`. Without `configure` on `codeg.*`, a sender cannot create, delete or
consume a session queue.

Any sender who knows an address can put a card in front of you — that is all it
can do. The decision to pass text to the agent is always yours; read the card
before approving, as you would a message from a stranger.
