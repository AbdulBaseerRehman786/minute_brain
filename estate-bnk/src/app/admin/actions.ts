"use server";

import { randomInt } from "crypto";
import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { supabaseServer } from "@/lib/supabase-server";
import { supabaseAdmin } from "@/lib/supabase-admin";
import { loginIdToEmail, requireAdmin, requireUser } from "@/lib/auth";
import { notifyNewLead } from "@/lib/leads";
import { STATUSES, fromKarachiInput } from "@/lib/format";
import { ROUTING_CATEGORIES } from "@/config/routing";
import { areaOptions } from "@/config/site";

export type FormState = { error?: string; ok?: string; password?: string; loginId?: string } | null;

// ---------- Login ----------

export async function login(_prev: FormState, form: FormData): Promise<FormState> {
  const loginId = String(form.get("loginId") ?? "").trim();
  const password = String(form.get("password") ?? "");
  if (!loginId || !password) return { error: "Please enter your mobile number (or email) and password." };
  const db = await supabaseServer();
  const { error } = await db.auth.signInWithPassword({ email: loginIdToEmail(loginId), password });
  if (error) return { error: "That mobile number/email and password don't match. Please try again." };
  redirect("/admin");
}

export async function logout() {
  const db = await supabaseServer();
  await db.auth.signOut();
  redirect("/admin/login");
}

export async function changeOwnPassword(_prev: FormState, form: FormData): Promise<FormState> {
  await requireUser();
  const pw = String(form.get("password") ?? "");
  if (pw.length < 8) return { error: "Please use at least 8 characters." };
  const db = await supabaseServer();
  const { error } = await db.auth.updateUser({ password: pw });
  return error ? { error: error.message } : { ok: "Password changed." };
}

// ---------- Leads ----------

export async function setStatus(leadId: string, status: string) {
  await requireUser();
  if (!(STATUSES as readonly string[]).includes(status)) return;
  const db = await supabaseServer();
  await db.from("leads").update({ status }).eq("id", leadId);
  revalidatePath(`/admin/leads/${leadId}`);
  revalidatePath("/admin");
}

export async function addNote(leadId: string, _prev: FormState, form: FormData): Promise<FormState> {
  const me = await requireUser();
  const body = String(form.get("body") ?? "").trim();
  if (!body) return { error: "Please write a note." };
  const followUp = fromKarachiInput(String(form.get("follow_up_at") ?? ""));
  const db = await supabaseServer();
  const { error } = await db
    .from("lead_notes")
    .insert({ lead_id: leadId, author_id: me.id, body: body.slice(0, 4000), follow_up_at: followUp });
  if (error) return { error: "Couldn't save the note. Please try again." };
  revalidatePath(`/admin/leads/${leadId}`);
  revalidatePath("/admin");
  return { ok: "Note saved." };
}

export async function completeFollowUp(noteId: string, leadId: string) {
  await requireUser();
  const db = await supabaseServer();
  await db.from("lead_notes").update({ follow_up_done: true }).eq("id", noteId);
  revalidatePath(`/admin/leads/${leadId}`);
  revalidatePath("/admin");
}

export async function reassignLead(leadId: string, form: FormData) {
  await requireAdmin();
  const target = String(form.get("broker") ?? "");
  const admin = supabaseAdmin();
  if (!admin) return;
  if (target === "auto") {
    // Back into the fair rotation.
    await admin.from("leads").update({ assigned_broker_id: null, assigned_at: null }).eq("id", leadId);
    await admin.rpc("route_lead", { p_lead_id: leadId });
  } else {
    const db = await supabaseServer();
    await db.from("leads").update({ assigned_broker_id: target }).eq("id", leadId);
  }
  await notifyNewLead(leadId).catch((e) => console.error("notify failed", e));
  revalidatePath(`/admin/leads/${leadId}`);
  revalidatePath("/admin");
}

// ---------- Team (admins only) ----------

function cleanPhone(v: string): string | null {
  let d = v.replace(/\D/g, "");
  if (!d) return null;
  if (d.startsWith("0")) d = "92" + d.slice(1);
  return "+" + d;
}

export async function saveBroker(_prev: FormState, form: FormData): Promise<FormState> {
  await requireAdmin();
  const id = String(form.get("id") ?? "");
  const full_name = String(form.get("full_name") ?? "").trim();
  if (!full_name) return { error: "Please enter a name." };
  const row = {
    full_name,
    whatsapp: cleanPhone(String(form.get("whatsapp") ?? "")),
    email: String(form.get("email") ?? "").trim() || null,
    property_types: form.getAll("property_types").map(String).filter((c) => (ROUTING_CATEGORIES as readonly string[]).includes(c)),
    areas: form.getAll("areas").map(String).filter((a) => areaOptions.includes(a)),
    is_backup: form.get("is_backup") === "on",
    active: form.get("active") === "on",
  };
  const db = await supabaseServer();
  const { error } = id
    ? await db.from("brokers").update(row).eq("id", id)
    : await db.from("brokers").insert(row);
  if (error) return { error: "Couldn't save. Please try again." };
  revalidatePath("/admin/team");
  return { ok: "Saved." };
}

function newPassword(): string {
  const letters = "abcdefghjkmnpqrstuvwxyz";
  const pick = (n: number) => Array.from({ length: n }, () => letters[randomInt(letters.length)]).join("");
  return `Bnk-${randomInt(1000, 9999)}-${pick(4)}`;
}

/** Create a login for a broker (brokerId) or an admin-only person (no brokerId). */
export async function createLogin(_prev: FormState, form: FormData): Promise<FormState> {
  await requireAdmin();
  const admin = supabaseAdmin();
  if (!admin) return { error: "Database not connected." };
  const brokerId = String(form.get("broker_id") ?? "") || null;
  const loginId = String(form.get("login_id") ?? "").trim();
  const fullName = String(form.get("full_name") ?? "").trim();
  const role = form.get("role") === "admin" ? "admin" : "broker";
  if (!loginId) return { error: "Please enter a mobile number or email to log in with." };
  if (!brokerId && !fullName) return { error: "Please enter a name." };

  let name = fullName;
  if (brokerId) {
    const { data: b } = await admin.from("brokers").select("full_name").eq("id", brokerId).single();
    name = b?.full_name ?? fullName;
  }

  const password = newPassword();
  const { data, error } = await admin.auth.admin.createUser({
    email: loginIdToEmail(loginId),
    password,
    email_confirm: true,
    user_metadata: { full_name: name },
  });
  if (error || !data.user) {
    return { error: error?.message.includes("already") ? "A login with that number/email already exists." : "Couldn't create the login." };
  }
  await admin.from("profiles").update({ role, full_name: name }).eq("id", data.user.id);
  if (brokerId) await admin.from("brokers").update({ profile_id: data.user.id }).eq("id", brokerId);
  // No page refresh here on purpose: the one-time password must stay on screen
  // until the admin has copied or sent it. The page shows the new login next visit.
  return { ok: "Login created.", password, loginId };
}

export async function resetPassword(_prev: FormState, form: FormData): Promise<FormState> {
  await requireAdmin();
  const admin = supabaseAdmin();
  const profileId = String(form.get("profile_id") ?? "");
  if (!admin || !profileId) return { error: "Couldn't reset." };
  const password = newPassword();
  const { error } = await admin.auth.admin.updateUserById(profileId, { password });
  if (error) return { error: "Couldn't reset the password." };
  return { ok: "New password set.", password };
}

export async function setRole(profileId: string, role: "admin" | "broker") {
  const me = await requireAdmin();
  if (profileId === me.id && role !== "admin") return; // can't remove your own admin access
  const db = await supabaseServer();
  await db.from("profiles").update({ role }).eq("id", profileId);
  revalidatePath("/admin/team");
}

export async function removeLogin(profileId: string) {
  const me = await requireAdmin();
  if (profileId === me.id) return;
  const admin = supabaseAdmin();
  if (!admin) return;
  await admin.auth.admin.deleteUser(profileId);
  revalidatePath("/admin/team");
}

// ---------- Settings (admins only) ----------

export async function saveSettings(_prev: FormState, form: FormData): Promise<FormState> {
  await requireAdmin();
  const num = (k: string, min: number, max: number) => {
    const n = Math.round(Number(form.get(k)));
    return isFinite(n) ? Math.min(max, Math.max(min, n)) : null;
  };
  const list = (k: string) =>
    String(form.get(k) ?? "")
      .split(/[\n,]+/)
      .map((s) => s.trim())
      .filter(Boolean);

  const remind = num("response_timer_minutes", 5, 1440);
  const escalate = num("escalate_after_minutes", 5, 2880);
  const stale = num("listing_stale_days", 1, 365);
  if (remind === null || escalate === null || stale === null) return { error: "Please enter numbers." };
  if (escalate <= remind) return { error: "\"Alert admins after\" must be longer than the reminder time." };

  const rows = [
    { key: "response_timer_minutes", value: remind },
    { key: "escalate_after_minutes", value: escalate },
    { key: "listing_stale_days", value: stale },
    { key: "admin_alert_whatsapp", value: list("admin_alert_whatsapp").map((p) => cleanPhone(p)).filter(Boolean) },
    { key: "admin_alert_email", value: list("admin_alert_email") },
  ].map((r) => ({ ...r, updated_at: new Date().toISOString() }));

  const db = await supabaseServer();
  const { error } = await db.from("settings").upsert(rows);
  if (error) return { error: "Couldn't save settings." };
  revalidatePath("/admin/settings");
  return { ok: "Settings saved." };
}
