import { fireEvent, render, screen, waitFor } from "@testing-library/react"
import { NextIntlClientProvider } from "next-intl"
import { describe, expect, it, vi } from "vitest"

import { InboundMessageCard } from "@/components/chat/inbound-message-card"
import enMessages from "@/i18n/messages/en.json"
import type { InboundMessage } from "@/lib/types"

const message: InboundMessage = {
  id: "m1",
  sender: "ci-bot",
  text: "<img src=x onerror=alert(1)> see [docs](codeg://session/1)\n# not a heading",
  received_at: "2026-12-01T12:00:00Z",
  wants_reply: false,
  sanitized: false,
}

function renderCard(
  onResolve: (id: string, accept: boolean) => Promise<void>,
  overrides: Partial<InboundMessage> = {},
  queued = 0
) {
  return render(
    <NextIntlClientProvider locale="en" messages={enMessages}>
      <InboundMessageCard
        message={{ ...message, ...overrides }}
        queued={queued}
        onResolve={onResolve}
      />
    </NextIntlClientProvider>
  )
}

describe("InboundMessageCard", () => {
  it("shows the untrusted body as literal text, not markup", () => {
    const { container } = renderCard(vi.fn())
    const body = container.querySelector("pre")
    expect(body?.textContent).toBe(message.text)
    // Nothing in the body was parsed into elements.
    expect(body?.children).toHaveLength(0)
    expect(container.querySelector("img, a, h1")).toBeNull()
    expect(screen.getByText("External message from ci-bot")).toBeTruthy()
  })

  it("approves and rejects with the message id, once", async () => {
    const onResolve = vi.fn(() => new Promise<void>(() => {}))
    renderCard(onResolve)
    fireEvent.click(screen.getByRole("button", { name: "Approve" }))
    // In flight: a second click (on either button) must not resolve again.
    fireEvent.click(screen.getByRole("button", { name: "Reject" }))
    fireEvent.click(screen.getByRole("button", { name: "Approve" }))
    expect(onResolve).toHaveBeenCalledTimes(1)
    expect(onResolve).toHaveBeenCalledWith("m1", true)
  })

  it("rejects without approving", () => {
    const onResolve = vi.fn(() => Promise.resolve())
    renderCard(onResolve)
    fireEvent.click(screen.getByRole("button", { name: "Reject" }))
    expect(onResolve).toHaveBeenCalledWith("m1", false)
  })

  it("re-enables with an error when resolving fails", async () => {
    renderCard(vi.fn(() => Promise.reject(new Error("already handled"))))
    fireEvent.click(screen.getByRole("button", { name: "Approve" }))
    await waitFor(() =>
      expect(
        screen.getByText("That did not go through. Try again.")
      ).toBeTruthy()
    )
    expect(
      (screen.getByRole("button", { name: "Approve" }) as HTMLButtonElement)
        .disabled
    ).toBe(false)
  })

  it("warns when approving also lets the agent reply, and counts the queue", () => {
    renderCard(vi.fn(), { wants_reply: true }, 2)
    expect(screen.getByText(/the agent can reply to them once/)).toBeTruthy()
    expect(screen.getByText("+2 more")).toBeTruthy()
  })

  it("says so when hidden characters were removed", () => {
    const { unmount } = renderCard(vi.fn())
    expect(screen.queryByText(/Hidden characters/)).toBeNull()
    unmount()
    renderCard(vi.fn(), { sanitized: true })
    expect(screen.getByText(/Hidden characters/)).toBeTruthy()
  })
})
