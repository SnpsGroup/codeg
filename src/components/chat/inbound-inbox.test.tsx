/**
 * An approved external message belongs to the backend until the agent has it:
 * the inbox only tells the backend (approve, discard, "the connection is up,
 * deliver now"), and draws what the backend holds. Nothing goes through this
 * tab's in-memory send queue, which a reload or a closed tab would lose.
 */
import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react"
import { NextIntlClientProvider } from "next-intl"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { InboundInbox } from "@/components/chat/inbound-message-card"
import enMessages from "@/i18n/messages/en.json"
import type {
  InboundAwaitingMessage,
  InboundMessage,
  InboundSubscription,
} from "@/lib/types"
import {
  resetInboundQueueStore,
  useInboundQueueStore,
} from "@/stores/inbound-queue-store"

const api = vi.hoisted(() => ({
  inboundQueueResolve: vi.fn(() => Promise.resolve()),
  inboundQueueDiscard: vi.fn(() => Promise.resolve()),
  inboundQueueDeliver: vi.fn(() => Promise.resolve()),
  inboundQueueList: vi.fn(() => Promise.resolve([])),
  getInboundQueueSettings: vi.fn(() => Promise.resolve({ enabled: true })),
}))
vi.mock("@/lib/api", () => api)

const CID = 42

function message(id: string, text = `text of ${id}`): InboundMessage {
  return {
    id,
    sender: "ci-bot",
    text,
    received_at: "2026-12-01T12:00:00Z",
    wants_reply: false,
    sanitized: false,
  }
}

function awaitingMessage(
  id: string,
  lastError: string | null = null,
  sending = false
): InboundAwaitingMessage {
  return { ...message(id), last_error: lastError, sending }
}

function setInbox(
  pending: InboundMessage[],
  awaiting: InboundAwaitingMessage[]
) {
  const subscription: InboundSubscription = {
    conversation_id: CID,
    address: "codeg.s.test",
    discoverable: false,
    pending,
    awaiting,
    replies: [],
  }
  useInboundQueueStore.setState({
    byConversation: new Map([[CID, subscription]]),
    enabled: true,
  })
}

function inbox(connectionReady: boolean) {
  return (
    <NextIntlClientProvider locale="en" messages={enMessages}>
      <InboundInbox conversationId={CID} connectionReady={connectionReady} />
    </NextIntlClientProvider>
  )
}

beforeEach(() => {
  resetInboundQueueStore()
  for (const fn of Object.values(api)) fn.mockClear()
})

afterEach(() => cleanup())

describe("InboundInbox", () => {
  it("approving only tells the backend", async () => {
    setInbox([message("m1")], [])
    render(inbox(true))
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Approve" }))
    })
    expect(api.inboundQueueResolve).toHaveBeenCalledExactlyOnceWith(
      CID,
      "m1",
      true
    )
    expect(api.inboundQueueDeliver).not.toHaveBeenCalled()
    expect(api.inboundQueueDiscard).not.toHaveBeenCalled()
  })

  it("draws approved messages after a re-mount and delivers once the connection is ready", () => {
    setInbox([], [awaitingMessage("m1"), awaitingMessage("m2")])
    const { rerender } = render(inbox(false))
    expect(screen.getByText("text of m1")).toBeTruthy()
    expect(screen.getByText("text of m2")).toBeTruthy()
    expect(
      screen.getAllByText("Approved, sending when the agent is ready")
    ).toHaveLength(2)
    expect(api.inboundQueueDeliver).not.toHaveBeenCalled()

    rerender(inbox(true))
    expect(api.inboundQueueDeliver).toHaveBeenCalledExactlyOnceWith(CID)
    // Still ready: no new edge.
    rerender(inbox(true))
    expect(api.inboundQueueDeliver).toHaveBeenCalledTimes(1)
    // Down (idle disconnect) and up again.
    rerender(inbox(false))
    rerender(inbox(true))
    expect(api.inboundQueueDeliver).toHaveBeenCalledTimes(2)
  })

  it("delivers when approved messages show up while the connection is ready", () => {
    setInbox([message("m1")], [])
    render(inbox(true))
    expect(api.inboundQueueDeliver).not.toHaveBeenCalled()
    act(() => setInbox([], [awaitingMessage("m1")]))
    expect(api.inboundQueueDeliver).toHaveBeenCalledExactlyOnceWith(CID)
  })

  it("delivers right away when mounted ready with messages waiting", () => {
    setInbox([], [awaitingMessage("m1")])
    render(inbox(true))
    expect(api.inboundQueueDeliver).toHaveBeenCalledExactlyOnceWith(CID)
  })

  it("discards an approved message through the backend", async () => {
    setInbox([], [awaitingMessage("m1")])
    render(inbox(false))
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Discard" }))
    })
    expect(api.inboundQueueDiscard).toHaveBeenCalledExactlyOnceWith(CID, "m1")
    expect(api.inboundQueueResolve).not.toHaveBeenCalled()
  })

  it("re-enables Discard with an error when it fails", async () => {
    api.inboundQueueDiscard.mockImplementationOnce(() =>
      Promise.reject(new Error("no longer waiting"))
    )
    setInbox([], [awaitingMessage("m1")])
    render(inbox(false))
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Discard" }))
    })
    expect(screen.getByText("That did not go through. Try again.")).toBeTruthy()
    expect(
      (screen.getByRole("button", { name: "Discard" }) as HTMLButtonElement)
        .disabled
    ).toBe(false)
  })

  it("shows why the last send failed, and retries through the backend", async () => {
    setInbox([], [awaitingMessage("m1", "conversation was moved")])
    render(inbox(false))
    expect(
      screen.getByText(
        "The last attempt to send it failed: conversation was moved"
      )
    ).toBeTruthy()
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry" }))
    })
    expect(api.inboundQueueDeliver).toHaveBeenCalledExactlyOnceWith(CID)
    expect(
      (screen.getByRole("button", { name: "Retry" }) as HTMLButtonElement)
        .disabled
    ).toBe(false)
  })

  it("offers Retry only after a failure", () => {
    setInbox([], [awaitingMessage("m1")])
    render(inbox(false))
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull()
  })

  it("shows a message being sent, which cannot be discarded", () => {
    setInbox([], [awaitingMessage("m1", null, true), awaitingMessage("m2")])
    render(inbox(true))
    expect(screen.getByText("Sending to the agent")).toBeTruthy()
    const [sending, waiting] = screen.getAllByRole("button", {
      name: "Discard",
    }) as HTMLButtonElement[]
    expect(sending.disabled).toBe(true)
    expect(waiting.disabled).toBe(false)
  })

  it("does not nudge again while the same messages go from waiting to sending", () => {
    setInbox([], [awaitingMessage("m1")])
    render(inbox(true))
    expect(api.inboundQueueDeliver).toHaveBeenCalledTimes(1)
    act(() => setInbox([], [awaitingMessage("m1", null, true)]))
    act(() => setInbox([], [awaitingMessage("m1")]))
    expect(api.inboundQueueDeliver).toHaveBeenCalledTimes(1)
  })
})

// The panel itself is too heavy to render here (see
// tab-first-show-auto-connect.test.tsx), so its one line of wiring is pinned
// by source; the behaviour lives in `InboundInbox`, tested above.
describe("conversation detail panel wiring", () => {
  const source = readFileSync(
    resolve(__dirname, "../conversations/conversation-detail-panel.tsx"),
    "utf8"
  )

  it("hands inbound messages to the inbox, not to the send queue", () => {
    expect(source).not.toContain("inboundQueueResolve")
    expect(source).toMatch(
      /<InboundInbox\s+conversationId=\{dbConversationId\}\s+connectionReady=\{connectionReady\}/
    )
  })
})
