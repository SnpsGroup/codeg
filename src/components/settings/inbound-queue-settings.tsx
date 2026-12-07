"use client"

import { useEffect, useState } from "react"
import { useTranslations } from "next-intl"
import { Loader2 } from "lucide-react"
import { toast } from "sonner"

import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { ScrollArea } from "@/components/ui/scroll-area"
import { Switch } from "@/components/ui/switch"
import {
  getInboundQueueSettings,
  setInboundQueueSettings,
  testInboundQueueConnection,
} from "@/lib/api"
import { toErrorMessage } from "@/lib/app-error"
import type { InboundQueueSettings as Settings } from "@/lib/types"

/**
 * The AMQP broker conversations subscribe their external inbox on. The
 * password is write-only: it goes to the secret store and never comes back,
 * so an empty field means "keep the stored one" — but only for the URL and
 * username it was saved with. Change either and the password must be typed
 * again (the backend enforces this; the field just says so).
 */
export function InboundQueueSettings() {
  const t = useTranslations("InboundQueueSettings")
  const [settings, setSettings] = useState<Settings | null>(null)
  const [saved, setSaved] = useState<Settings | null>(null)
  const [password, setPassword] = useState("")
  const [busy, setBusy] = useState<"save" | "test" | null>(null)

  useEffect(() => {
    getInboundQueueSettings()
      .then((value) => {
        setSettings(value)
        setSaved(value)
      })
      .catch((err) => toast.error(toErrorMessage(err)))
  }, [])

  if (!settings || !saved) return null

  const brokerChanged =
    settings.url.trim() !== saved.url.trim() ||
    settings.username.trim() !== saved.username.trim()
  const storedUsable = saved.has_password && !brokerChanged
  const passwordRequired = saved.has_password && brokerChanged && !password

  const patch = (change: Partial<Settings>) =>
    setSettings({ ...settings, ...change })

  const save = async () => {
    setBusy("save")
    try {
      const value = await setInboundQueueSettings(settings, password)
      setSettings(value)
      setSaved(value)
      setPassword("")
      toast.success(t("saved"))
    } catch (err) {
      toast.error(toErrorMessage(err))
    }
    setBusy(null)
  }

  const test = async () => {
    setBusy("test")
    try {
      await testInboundQueueConnection(settings, password)
      toast.success(t("testOk"))
    } catch (err) {
      toast.error(t("testFailed", { error: toErrorMessage(err) }))
    }
    setBusy(null)
  }

  return (
    <ScrollArea className="h-full">
      <div className="w-full max-w-2xl space-y-4 p-3 md:p-4">
        <section className="space-y-1">
          <h1 className="text-sm font-semibold">{t("sectionTitle")}</h1>
          <p className="text-xs text-muted-foreground">
            {t("sectionDescription")}
          </p>
        </section>

        <div className="flex items-center gap-2">
          <Switch
            id="inbound-queue-enabled"
            checked={settings.enabled}
            onCheckedChange={(enabled) => patch({ enabled })}
          />
          <Label htmlFor="inbound-queue-enabled">{t("enabled")}</Label>
        </div>

        <div className="space-y-1.5">
          <Label htmlFor="inbound-queue-url">{t("url")}</Label>
          <Input
            id="inbound-queue-url"
            value={settings.url}
            placeholder="amqps://broker.example.com:5671/vhost"
            onChange={(e) => patch({ url: e.target.value })}
          />
          <p className="text-xs text-muted-foreground">{t("urlHint")}</p>
        </div>

        <div className="space-y-1.5">
          <Label htmlFor="inbound-queue-username">{t("username")}</Label>
          <Input
            id="inbound-queue-username"
            value={settings.username}
            autoComplete="off"
            onChange={(e) => patch({ username: e.target.value })}
          />
        </div>

        <div className="space-y-1.5">
          <Label htmlFor="inbound-queue-password">{t("password")}</Label>
          <Input
            id="inbound-queue-password"
            type="password"
            value={password}
            autoComplete="new-password"
            placeholder={storedUsable ? t("passwordStored") : ""}
            aria-invalid={passwordRequired || undefined}
            aria-describedby={
              passwordRequired ? "inbound-queue-password-required" : undefined
            }
            onChange={(e) => setPassword(e.target.value)}
          />
          {passwordRequired && (
            <p
              id="inbound-queue-password-required"
              className="text-xs text-amber-600 dark:text-amber-400"
            >
              {t("passwordRequired")}
            </p>
          )}
        </div>

        <p className="text-xs text-muted-foreground">{t("saveNote")}</p>

        <div className="flex items-center gap-2">
          <Button
            size="sm"
            disabled={busy !== null}
            onClick={() => void save()}
          >
            {busy === "save" && <Loader2 className="size-3.5 animate-spin" />}
            {t("save")}
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={busy !== null}
            onClick={() => void test()}
          >
            {busy === "test" && <Loader2 className="size-3.5 animate-spin" />}
            {t("test")}
          </Button>
        </div>
      </div>
    </ScrollArea>
  )
}
