import { useEffect, useRef } from "react"
import { create } from "zustand"
import {
  getInboundQueueSettings,
  inboundQueueDeliver,
  inboundQueueList,
} from "@/lib/api"
import { onTransportReconnect, subscribe } from "@/lib/platform"
import {
  INBOUND_QUEUE_CHANGED_EVENT,
  type InboundAwaitingMessage,
  type InboundMessage,
  type InboundSubscription,
} from "@/lib/types"
import { registerBackendScopedStoreReset } from "@/stores/backend-scoped-store-reset"

/**
 * The per-conversation AMQP inboxes this window knows about. The backend is
 * the only writer: every change it makes is announced on
 * `inbound-queue://changed`, and this store answers by re-reading the whole
 * (small, in-memory) list — no merging, so nothing can drift.
 */
export interface InboundQueueState {
  /** Subscribed conversations by id. A new Map on every read. */
  byConversation: ReadonlyMap<number, InboundSubscription>
  /** Whether the feature is switched on in settings. */
  enabled: boolean
  refresh: () => Promise<void>
}

let refreshSeq = 0

export const useInboundQueueStore = create<InboundQueueState>()((set) => ({
  byConversation: new Map(),
  enabled: false,

  refresh: async () => {
    const seq = ++refreshSeq
    try {
      const [subscriptions, settings] = await Promise.all([
        inboundQueueList(),
        getInboundQueueSettings(),
      ])
      // A slower, older read must not overwrite a newer one.
      if (seq !== refreshSeq) return
      set({
        byConversation: new Map(
          subscriptions.map((s) => [s.conversation_id, s])
        ),
        enabled: settings.enabled,
      })
    } catch (err) {
      console.error("[InboundQueue] refresh failed:", err)
    }
  },
}))

const NO_MESSAGES: readonly InboundMessage[] = []

/** The conversation's subscription, or `undefined` when it has none. */
export function useInboundSubscription(
  conversationId: number | null | undefined
): InboundSubscription | undefined {
  return useInboundQueueStore((s) =>
    conversationId == null ? undefined : s.byConversation.get(conversationId)
  )
}

/** External messages awaiting the user's decision, oldest first. */
export function useInboundPending(
  conversationId: number | null | undefined
): readonly InboundMessage[] {
  return useInboundSubscription(conversationId)?.pending ?? NO_MESSAGES
}

const NO_AWAITING: readonly InboundAwaitingMessage[] = []

/** Approved messages the backend holds until the agent can take them, oldest
 *  first. */
export function useInboundAwaiting(
  conversationId: number | null | undefined
): readonly InboundAwaitingMessage[] {
  return useInboundSubscription(conversationId)?.awaiting ?? NO_AWAITING
}

/**
 * Nudge the backend to deliver approved messages when this tab's connection
 * can take them: each time "the connection is ready and messages are waiting"
 * becomes true — the connection coming up (after an idle disconnect or a
 * reload), or messages showing up while it is up. The backend also delivers
 * on approval and at every turn end; this covers a connection that comes up
 * after both.
 */
export function useDeliverApprovedInbound(
  conversationId: number | null | undefined,
  connectionReady: boolean
): void {
  const waiting = useInboundAwaiting(conversationId).length > 0
  // The conversation the condition holds for, so a switch to another one
  // counts as a new edge.
  const dueFor = connectionReady && waiting ? (conversationId ?? null) : null
  const lastDueFor = useRef<number | null>(null)
  useEffect(() => {
    const rising = dueFor !== null && dueFor !== lastDueFor.current
    lastDueFor.current = dueFor
    if (!rising) return
    inboundQueueDeliver(dueFor).catch((err) => {
      console.error("[InboundQueue] deliver failed:", err)
    })
  }, [dueFor])
}

/** Restore the pristine state. Tests and the backend-scoped reset only. */
export function resetInboundQueueStore(): void {
  refreshSeq = 0
  useInboundQueueStore.setState(useInboundQueueStore.getInitialState(), true)
}

registerBackendScopedStoreReset(resetInboundQueueStore)

/**
 * Keep this window's inboxes live: a read once broadcasts reach this window,
 * another on every broadcast, and one after a WebSocket reconnect (broadcasts
 * that fire while nobody listens are lost). Mount once per window.
 */
export function useInboundQueueSync(): void {
  useEffect(() => {
    let disposed = false
    let unlisten: (() => void) | undefined
    const refresh = () => void useInboundQueueStore.getState().refresh()

    void (async () => {
      try {
        const dispose = await subscribe(INBOUND_QUEUE_CHANGED_EVENT, refresh)
        if (disposed) {
          dispose()
          return
        }
        unlisten = dispose
      } catch (err) {
        console.error("[InboundQueue] subscribe failed:", err)
      }
      if (!disposed) refresh()
    })()

    const offReconnect = onTransportReconnect(refresh)

    return () => {
      disposed = true
      unlisten?.()
      offReconnect?.()
    }
  }, [])
}

/** The bridge component for layouts: mounts {@link useInboundQueueSync}. */
export function InboundQueueSync(): null {
  useInboundQueueSync()
  return null
}
