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
unsubscribe, when the conversation is deleted or marked completed/cancelled,
when the broker settings are saved, and when codeg exits. It is declared
`exclusive`, so the broker also deletes it if codeg dies. Subscriptions are not
restored on restart.

Deleting or closing a conversation never waits on the broker: the queue is
removed in the background. Each broker call gives up after a few seconds, and
codeg waits at most 2 seconds for the queues on exit; whatever is left then goes
when the connection does. Saving a different broker URL or user makes the next
subscription open a new connection.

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
the tag block U+E0000–E007F) and the line/paragraph separators U+2028/U+2029
are stripped from the text; the card says when anything was removed.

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
cards are pending per conversation.

## Replies

If a message carries `reply_to`, the card says so. Approving that message also
authorises the agent to answer it **once**: the agent gets a
`reply_external_message` tool that takes the message id and a text. The reply
is published to the default exchange with routing key = your `reply_to`, your
`correlation_id`, `content_type: text/plain` and `type: codeg.reply`, as a
mandatory publish with publisher confirms. It counts as sent only when the
broker routed and confirmed it; otherwise the tool reports an error and the
approval stays usable for another attempt. A second reply to the same message
is refused.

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
