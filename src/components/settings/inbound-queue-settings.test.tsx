/**
 * The stored broker password is only used with the URL and username it was
 * saved for; the form says when it has to be typed again.
 */
import { fireEvent, render, screen } from "@testing-library/react"
import { NextIntlClientProvider } from "next-intl"
import { describe, expect, it, vi } from "vitest"

import enMessages from "@/i18n/messages/en.json"
import { getInboundQueueSettings } from "@/lib/api"

import { InboundQueueSettings } from "./inbound-queue-settings"

vi.mock("@/lib/api", () => ({
  getInboundQueueSettings: vi.fn(),
  setInboundQueueSettings: vi.fn(() => new Promise(() => {})),
  testInboundQueueConnection: vi.fn(() => new Promise(() => {})),
}))
vi.mock("sonner", () => ({ toast: { success: vi.fn(), error: vi.fn() } }))

const required = /Enter the password/
const stored = "Stored. Leave empty to keep it."

async function renderSettings() {
  vi.mocked(getInboundQueueSettings).mockResolvedValue({
    enabled: true,
    url: "amqps://mq.example.com:5671",
    username: "codeg",
    has_password: true,
  })
  render(
    <NextIntlClientProvider locale="en" messages={enMessages}>
      <InboundQueueSettings />
    </NextIntlClientProvider>
  )
  return (await screen.findByLabelText("Password")) as HTMLInputElement
}

describe("InboundQueueSettings", () => {
  it("keeps the stored password for the saved broker", async () => {
    const password = await renderSettings()
    expect(password.placeholder).toBe(stored)
    expect(screen.queryByText(required)).toBeNull()
  })

  it("asks for the password once the URL or username changes", async () => {
    const password = await renderSettings()
    fireEvent.change(screen.getByLabelText("Broker URL"), {
      target: { value: "amqps://other.example.com" },
    })
    expect(screen.getByText(required)).toBeTruthy()
    expect(password.placeholder).toBe("")

    fireEvent.change(password, { target: { value: "secret" } })
    expect(screen.queryByText(required)).toBeNull()

    fireEvent.change(password, { target: { value: "" } })
    fireEvent.change(screen.getByLabelText("Broker URL"), {
      target: { value: "amqps://mq.example.com:5671" },
    })
    fireEvent.change(screen.getByLabelText("Username"), {
      target: { value: "admin" },
    })
    expect(screen.getByText(required)).toBeTruthy()
  })
})
