import "server-only";
import { supabaseAdmin } from "./supabase-admin";
import { adminRecipients, alert } from "./notify";
import { leadSummary } from "./lead-summary";

type Broker = { full_name: string; whatsapp: string | null; email: string | null };

const LEAD_FIELDS =
  "id, name, phone, bucket, intent, property_types, areas, size_wanted, budget, timeline, assigned_at, created_at, brokers(full_name, whatsapp, email)";

/**
 * Runs every few minutes (scheduled by the hosting service).
 *  1. Lead still "new" after `response_timer_minutes`  → remind the broker (once).
 *  2. Still "new" after `escalate_after_minutes`       → alert the admins (once), who can reassign.
 *  3. Unassigned (admin queue) for over `response_timer_minutes` → alert the admins (once).
 */
export async function runLeadTimers(now = new Date()) {
  const db = supabaseAdmin();
  if (!db) return { skipped: "no database" };

  const { data: settings } = await db
    .from("settings")
    .select("key, value")
    .in("key", ["response_timer_minutes", "escalate_after_minutes"]);
  const num = (k: string, d: number) => Number(settings?.find((s) => s.key === k)?.value ?? d);
  const remindMin = num("response_timer_minutes", 30);
  const escalateMin = num("escalate_after_minutes", 60);
  const ago = (min: number) => new Date(now.getTime() - min * 60_000).toISOString();

  let reminded = 0;
  let escalated = 0;

  // 1. Reminders to brokers
  const { data: toRemind } = await db
    .from("leads")
    .select(LEAD_FIELDS)
    .eq("status", "new")
    .not("assigned_broker_id", "is", null)
    .is("reminder_sent_at", null)
    .lt("assigned_at", ago(remindMin))
    .limit(50);
  for (const lead of toRemind ?? []) {
    const b = lead.brokers as unknown as Broker | null;
    if (!b) continue;
    await alert(
      db,
      lead.id,
      "reminder",
      [{ whatsapp: b.whatsapp, email: b.email, label: b.full_name }],
      [lead.name, leadSummary(lead)],
      `Reminder: your lead ${lead.name} (${leadSummary(lead)}) hasn't been marked as contacted yet.\nWhatsApp: ${lead.phone}\n\nPlease contact them now.`
    );
    await db.from("leads").update({ reminder_sent_at: now.toISOString() }).eq("id", lead.id);
    await db.from("lead_events").insert({ lead_id: lead.id, type: "reminder_sent", detail: { after_minutes: remindMin } });
    reminded++;
  }

  // 2 & 3. Escalate to admins
  const admins = await adminRecipients(db);
  const { data: overdue } = await db
    .from("leads")
    .select(LEAD_FIELDS)
    .eq("status", "new")
    .not("assigned_broker_id", "is", null)
    .is("escalated_at", null)
    .lt("assigned_at", ago(escalateMin))
    .limit(50);
  const { data: unassigned } = await db
    .from("leads")
    .select(LEAD_FIELDS)
    .eq("status", "new")
    .is("assigned_broker_id", null)
    .is("escalated_at", null)
    .lt("created_at", ago(remindMin))
    .limit(50);

  for (const lead of [...(overdue ?? []), ...(unassigned ?? [])]) {
    const b = lead.brokers as unknown as Broker | null;
    const what = b
      ? `${b.full_name} hasn't contacted this lead after ${escalateMin} minutes`
      : `Lead waiting in the admin queue for over ${remindMin} minutes`;
    await alert(
      db,
      lead.id,
      "admin_alert",
      admins,
      [what, leadSummary(lead), lead.phone],
      `${what}.\n\n${leadSummary(lead)}\nClient: ${lead.name}\nWhatsApp: ${lead.phone}\n\nYou can reassign it from the dashboard.`
    );
    await db.from("leads").update({ escalated_at: now.toISOString() }).eq("id", lead.id);
    await db.from("lead_events").insert({ lead_id: lead.id, type: "escalated", detail: { reason: what } });
    escalated++;
  }

  return { reminded, escalated };
}
