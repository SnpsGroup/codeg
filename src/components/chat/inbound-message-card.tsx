"use client"

import { useRef, useState } from "react"
import { useTranslations } from "next-intl"
import { Clock, InboxIcon, Loader2 } from "lucide-react"

import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import {
  inboundQueueDeliver,
  inboundQueueDiscard,
  inboundQueueResolve,
} from "@/lib/api"
import type { InboundAwaitingMessage, InboundMessage } from "@/lib/types"
import {
  useDeliverApprovedInbound,
  useInboundAwaiting,
  useInboundPending,
} from "@/stores/inbound-queue-store"

interface InboundMessageCardProps {
  message: InboundMessage
  /** Further messages waiting behind this one. */
  queued: number
  /** Approve (`true`) or reject. Returns a promise so the card can hold an
   *  in-flight state and surface a retryable error on failure. */
  onResolve: (messageId: string, accept: boolean) => Promise<void>
}

/**
 * One external (AMQP) message awaiting the user's decision. Nothing reaches
 * the agent until Approve is pressed.
 *
 * The body is untrusted text from outside codeg, so it is drawn as plain text
 * in a `<pre>` — never through the markdown renderer, which would parse raw
 * HTML and turn paths and `codeg://` links into clickable things. What the
 * user reads here is exactly what approving sends.
 *
 * In-flight handling follows `PlanApprovalCard`: on success the backend's
 * `inbound-queue://changed` removes the message and unmounts this card, so the
 * buttons stay disabled rather than flashing back on.
 */
export function InboundMessageCard({
  message,
  queued,
  onResolve,
}: InboundMessageCardProps) {
  const t = useTranslations("Folder.chat.inboundMessage")
  const [submitting, setSubmitting] = useState<"approve" | "reject" | null>(
    null
  )
  const [error, setError] = useState(false)
  const inFlight = useRef(false)

  const run = async (accept: boolean) => {
    if (inFlight.current) return
    inFlight.current = true
    setSubmitting(accept ? "approve" : "reject")
    setError(false)
    try {
      await onResolve(message.id, accept)
    } catch {
      setError(true)
      setSubmitting(null)
    }
    inFlight.current = false
  }

  const locked = submitting !== null

  return (
    <div className="w-full space-y-3 rounded-lg border border-border/60 bg-card/60 p-4">
      <div className="flex items-center gap-1.5 text-sm font-medium text-foreground">
        <InboxIcon className="size-4 shrink-0 text-muted-foreground" />
        <span className="min-w-0 truncate">
          {t("from", { sender: message.sender })}
        </span>
        <time
          className="shrink-0 text-xs font-normal text-muted-foreground"
          dateTime={message.received_at}
        >
          {new Date(message.received_at).toLocaleTimeString()}
        </time>
        {queued > 0 && (
          <Badge variant="secondary" className="ms-auto shrink-0">
            {t("queued", { count: queued })}
          </Badge>
        )}
      </div>

      <pre className="max-h-80 overflow-auto rounded-md border border-border/60 bg-muted/30 px-3.5 py-3 font-sans text-sm break-words whitespace-pre-wrap">
        {message.text}
      </pre>

      {message.sanitized && (
        <p className="text-xs text-amber-600 dark:text-amber-400">
          {t("sanitized")}
        </p>
      )}

      <p className="text-xs text-muted-foreground">
        {message.wants_reply ? t("wantsReply") : t("hint")}
      </p>

      <div className="flex flex-wrap items-center gap-2">
        <Button size="sm" disabled={locked} onClick={() => void run(true)}>
          {submitting === "approve" && (
            <Loader2 className="size-3.5 animate-spin" />
          )}
          {t("approve")}
        </Button>
        <Button
          variant="outline"
          size="sm"
          disabled={locked}
          onClick={() => void run(false)}
        >
          {submitting === "reject" && (
            <Loader2 className="size-3.5 animate-spin" />
          )}
          {t("reject")}
        </Button>
      </div>

      {error && <p className="text-xs text-destructive">{t("submitError")}</p>}
    </div>
  )
}

interface InboundAwaitingCardProps {
  message: InboundAwaitingMessage
  /** Drop the message. Returns a promise so the card can hold an in-flight
   *  state and surface a retryable error on failure. */
  onDiscard: (messageId: string) => Promise<void>
  /** Try sending again now, after a failed attempt. */
  onRetry: () => Promise<void>
}

/**
 * An approved external message the backend holds until the agent can take
 * it (a turn is running, or no connection is up), or is handing to it right
 * now. Same plain-text rendering as {@link InboundMessageCard}. On success the
 * backend's `inbound-queue://changed` removes the message and unmounts this
 * card. A message being sent cannot be discarded.
 */
export function InboundAwaitingCard({
  message,
  onDiscard,
  onRetry,
}: InboundAwaitingCardProps) {
  const t = useTranslations("Folder.chat.inboundMessage")
  const [submitting, setSubmitting] = useState<"discard" | "retry" | null>(null)
  const [error, setError] = useState(false)

  const run = async (action: "discard" | "retry") => {
    if (submitting) return
    setSubmitting(action)
    setError(false)
    try {
      if (action === "discard") {
        await onDiscard(message.id)
      } else {
        await onRetry()
        // The card stays; the backend's change event updates it.
        setSubmitting(null)
      }
    } catch {
      setError(true)
      setSubmitting(null)
    }
  }

  const locked = submitting !== null || message.sending

  return (
    <div className="w-full space-y-2 rounded-lg border border-border/60 bg-card/60 p-3">
      <div className="flex items-center gap-1.5 text-sm font-medium text-foreground">
        <Clock className="size-4 shrink-0 text-muted-foreground" />
        <span className="min-w-0 truncate">
          {t("from", { sender: message.sender })}
        </span>
        <Badge variant="secondary" className="ms-auto shrink-0">
          {message.sending && <Loader2 className="size-3 animate-spin" />}
          {message.sending ? t("sending") : t("awaiting")}
        </Badge>
      </div>

      <pre className="max-h-40 overflow-auto rounded-md border border-border/60 bg-muted/30 px-3 py-2 font-sans text-sm break-words whitespace-pre-wrap">
        {message.text}
      </pre>

      {message.last_error && !message.sending && (
        <p className="text-xs text-destructive">
          {t("lastError", { error: message.last_error })}
        </p>
      )}

      <div className="flex flex-wrap items-center gap-2">
        {message.last_error && (
          <Button size="sm" disabled={locked} onClick={() => void run("retry")}>
            {submitting === "retry" && (
              <Loader2 className="size-3.5 animate-spin" />
            )}
            {t("retry")}
          </Button>
        )}
        <Button
          variant="outline"
          size="sm"
          disabled={locked}
          onClick={() => void run("discard")}
        >
          {submitting === "discard" && (
            <Loader2 className="size-3.5 animate-spin" />
          )}
          {t("discard")}
        </Button>
      </div>

      {error && <p className="text-xs text-destructive">{t("submitError")}</p>}
    </div>
  )
}

interface InboundInboxProps {
  conversationId: number
  /** Whether this tab's connection can take a prompt now. */
  connectionReady: boolean
}

/**
 * A conversation's external (AMQP) messages above the composer: the approved
 * ones waiting for the agent, then the oldest one awaiting a decision.
 *
 * Approving only tells the backend: it owns an approved message until the
 * agent has it, so a closed tab or a dropped connection cannot lose it. This
 * component nudges the backend when the connection comes up.
 */
export function InboundInbox({
  conversationId,
  connectionReady,
}: InboundInboxProps) {
  const pending = useInboundPending(conversationId)
  const awaiting = useInboundAwaiting(conversationId)
  useDeliverApprovedInbound(conversationId, connectionReady)

  const resolve = async (messageId: string, accept: boolean) => {
    await inboundQueueResolve(conversationId, messageId, accept)
  }
  const discard = async (messageId: string) => {
    await inboundQueueDiscard(conversationId, messageId)
  }
  const retry = async () => {
    await inboundQueueDeliver(conversationId)
  }

  return (
    <div className="space-y-2">
      {awaiting.map((message) => (
        <InboundAwaitingCard
          key={message.id}
          message={message}
          onDiscard={discard}
          onRetry={retry}
        />
      ))}
      {pending.length > 0 && (
        // Keyed so each message gets a card with fresh in-flight state.
        <InboundMessageCard
          key={pending[0].id}
          message={pending[0]}
          queued={pending.length - 1}
          onResolve={resolve}
        />
      )}
    </div>
  )
}
