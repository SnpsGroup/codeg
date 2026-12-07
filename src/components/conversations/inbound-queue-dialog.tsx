"use client"

import { useState } from "react"
import { useTranslations } from "next-intl"
import { Check, Copy, Loader2 } from "lucide-react"

import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { inboundQueueSubscribe, inboundQueueUnsubscribe } from "@/lib/api"
import { toErrorMessage } from "@/lib/app-error"
import { copyTextToClipboard } from "@/lib/utils"
import {
  useInboundQueueStore,
  useInboundSubscription,
} from "@/stores/inbound-queue-store"

interface InboundQueueDialogProps {
  /** The conversation the dialog was opened for; `null` closes it. */
  conversationId: number | null
  onClose: () => void
}

/**
 * Subscribe a conversation to its external (AMQP) inbox, or manage the
 * subscription it has: copy the address publishers send to, see what the
 * agent replied, unsubscribe (which deletes the queue).
 */
export function InboundQueueDialog({
  conversationId,
  onClose,
}: InboundQueueDialogProps) {
  const t = useTranslations("Folder.chat.inboundQueue")
  const enabled = useInboundQueueStore((s) => s.enabled)
  const subscription = useInboundSubscription(conversationId)
  const [discoverable, setDiscoverable] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [copied, setCopied] = useState(false)

  const run = async (action: () => Promise<unknown>) => {
    setBusy(true)
    setError(null)
    try {
      await action()
    } catch (err) {
      setError(toErrorMessage(err))
    }
    setBusy(false)
  }

  const copyAddress = async () => {
    if (!subscription) return
    await copyTextToClipboard(subscription.address)
    setCopied(true)
    setTimeout(() => setCopied(false), 1500)
  }

  return (
    <Dialog
      open={conversationId != null}
      onOpenChange={(open) => {
        if (!open) onClose()
      }}
    >
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{t("title")}</DialogTitle>
          <DialogDescription>{t("description")}</DialogDescription>
        </DialogHeader>

        {!enabled ? (
          <p className="text-sm text-muted-foreground">{t("notEnabled")}</p>
        ) : subscription ? (
          <div className="space-y-3">
            <div className="space-y-1.5">
              <Label htmlFor="inbound-queue-address">{t("address")}</Label>
              <div className="flex items-center gap-2">
                <Input
                  id="inbound-queue-address"
                  readOnly
                  value={subscription.address}
                  className="font-mono text-xs"
                />
                <Button
                  variant="outline"
                  size="icon"
                  aria-label={t("copy")}
                  title={t("copy")}
                  onClick={() => void copyAddress()}
                >
                  {copied ? (
                    <Check className="size-4" />
                  ) : (
                    <Copy className="size-4" />
                  )}
                </Button>
              </div>
              <p className="text-xs text-muted-foreground">
                {subscription.discoverable
                  ? t("discoverableOn")
                  : t("discoverableOff")}
              </p>
            </div>

            {subscription.replies.length > 0 && (
              <div className="space-y-1.5">
                <p className="text-sm font-medium">{t("repliesTitle")}</p>
                <ul className="max-h-48 space-y-1.5 overflow-auto">
                  {subscription.replies.map((reply, index) => (
                    <li
                      key={index}
                      className="rounded-md border border-border/60 bg-muted/30 px-3 py-2 text-xs"
                    >
                      <p className="text-muted-foreground">
                        {t("replyTo", { recipient: reply.recipient })} ·{" "}
                        {new Date(reply.sent_at).toLocaleTimeString()}
                      </p>
                      <p className="break-words whitespace-pre-wrap">
                        {reply.text}
                      </p>
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </div>
        ) : (
          <div className="flex items-start gap-2">
            <Checkbox
              id="inbound-queue-discoverable"
              checked={discoverable}
              onCheckedChange={(checked) => setDiscoverable(checked === true)}
              disabled={busy}
            />
            <div className="space-y-1">
              <Label htmlFor="inbound-queue-discoverable">
                {t("discoverable")}
              </Label>
              <p className="text-xs text-muted-foreground">
                {t("discoverableHint")}
              </p>
            </div>
          </div>
        )}

        {error && <p className="text-xs text-destructive">{error}</p>}

        <DialogFooter>
          <Button variant="outline" onClick={onClose}>
            {t("close")}
          </Button>
          {enabled && conversationId != null && subscription && (
            <Button
              variant="destructive"
              disabled={busy}
              onClick={() =>
                void run(() => inboundQueueUnsubscribe(conversationId))
              }
            >
              {busy && <Loader2 className="size-3.5 animate-spin" />}
              {t("unsubscribe")}
            </Button>
          )}
          {enabled && conversationId != null && !subscription && (
            <Button
              disabled={busy}
              onClick={() =>
                void run(() =>
                  inboundQueueSubscribe(conversationId, discoverable)
                )
              }
            >
              {busy && <Loader2 className="size-3.5 animate-spin" />}
              {t("subscribe")}
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
