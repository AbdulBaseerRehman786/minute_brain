import "server-only";
import type { SupabaseClient } from "@supabase/supabase-js";

/**
 * Sends alerts to brokers and admins.
 *
 * Channels switch on automatically once their settings exist:
 *  - WhatsApp: the official WhatsApp Business Platform (Meta Cloud API).
 *      WHATSAPP_TOKEN, WHATSAPP_PHONE_NUMBER_ID
 *      Uses pre-approved message templates (see PROJECT_NOTES.md for their exact wording).
 *  - Email: Resend.
 *      RESEND_API_KEY, NOTIFY_FROM_EMAIL
 * Every attempt (sent, failed or skipped because a channel isn't set up yet) is
 * written to the lead's history, so nothing is lost silently.
 */

export type AlertKind = "new_lead" | "reminder" | "admin_alert";

const TEMPLATES: Record<AlertKind, string> = {
  new_lead: process.env.WHATSAPP_TEMPLATE_NEW_LEAD ?? "new_lead_alert",
  reminder: process.env.WHATSAPP_TEMPLATE_REMINDER ?? "lead_reminder",
  admin_alert: process.env.WHATSAPP_TEMPLATE_ADMIN ?? "admin_alert",
};

const SUBJECTS: Record<AlertKind, string> = {
  new_lead: "New Estate BNK lead for you",
  reminder: "Reminder: please contact your Estate BNK lead",
  admin_alert: "Estate BNK admin alert",
};

type Recipient = { whatsapp?: string | null; email?: string | null; label: string };

type Result = { channel: "whatsapp" | "email"; to: string; ok: boolean; info?: string };

async function sendWhatsApp(to: string, kind: AlertKind, params: string[]): Promise<Result> {
  const token = process.env.WHATSAPP_TOKEN;
  const phoneId = process.env.WHATSAPP_PHONE_NUMBER_ID;
  if (!token || !phoneId) return { channel: "whatsapp", to, ok: false, info: "not set up yet" };
  try {
    const res = await fetch(`https://graph.facebook.com/v21.0/${phoneId}/messages`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        messaging_product: "whatsapp",
        to: to.replace(/\D/g, ""),
        type: "template",
        template: {
          name: TEMPLATES[kind],
          language: { code: process.env.WHATSAPP_TEMPLATE_LANG ?? "en" },
          components: [
            { type: "body", parameters: params.map((text) => ({ type: "text", text: text.slice(0, 200) })) },
          ],
        },
      }),
    });
    return { channel: "whatsapp", to, ok: res.ok, info: res.ok ? undefined : `HTTP ${res.status}` };
  } catch (e) {
    return { channel: "whatsapp", to, ok: false, info: (e as Error).message };
  }
}

async function sendEmail(to: string, kind: AlertKind, text: string): Promise<Result> {
  const key = process.env.RESEND_API_KEY;
  const from = process.env.NOTIFY_FROM_EMAIL;
  if (!key || !from) return { channel: "email", to, ok: false, info: "not set up yet" };
  try {
    const res = await fetch("https://api.resend.com/emails", {
      method: "POST",
      headers: { Authorization: `Bearer ${key}`, "Content-Type": "application/json" },
      body: JSON.stringify({ from, to: [to], subject: SUBJECTS[kind], text }),
    });
    return { channel: "email", to, ok: res.ok, info: res.ok ? undefined : `HTTP ${res.status}` };
  } catch (e) {
    return { channel: "email", to, ok: false, info: (e as Error).message };
  }
}

/**
 * Alert one or more people about a lead.
 * `params` fill the WhatsApp template's {{1}}, {{2}}, … ; `text` is the email body.
 */
export async function alert(
  db: SupabaseClient,
  leadId: string,
  kind: AlertKind,
  recipients: Recipient[],
  params: string[],
  text: string
): Promise<Result[]> {
  const results: Result[] = [];
  for (const r of recipients) {
    if (r.whatsapp) results.push(await sendWhatsApp(r.whatsapp, kind, params));
    if (r.email) results.push(await sendEmail(r.email, kind, text));
  }
  await db.from("lead_events").insert({
    lead_id: leadId,
    type: "notification",
    detail: {
      kind,
      recipients: recipients.map((r) => r.label),
      results: results.map(({ channel, ok, info }) => ({ channel, ok, info })),
    },
  });
  return results;
}

/** Admin contacts, from the settings table. */
export async function adminRecipients(db: SupabaseClient): Promise<Recipient[]> {
  const { data } = await db
    .from("settings")
    .select("key, value")
    .in("key", ["admin_alert_whatsapp", "admin_alert_email"]);
  const get = (k: string) => ((data ?? []).find((s) => s.key === k)?.value as string[] | undefined) ?? [];
  return [
    ...get("admin_alert_whatsapp").map((w) => ({ whatsapp: w, label: "admin" })),
    ...get("admin_alert_email").map((e) => ({ email: e, label: "admin" })),
  ];
}
