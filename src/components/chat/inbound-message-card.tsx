"use client"

import { useRef, useState } from "react"
import { useTranslations } from "next-intl"
import { InboxIcon, Loader2 } from "lucide-react"

import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import type { InboundMessage } from "@/lib/types"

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
