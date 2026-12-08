import "server-only";
import { cache } from "react";
import { redirect } from "next/navigation";
import { supabaseServer } from "./supabase-server";

export type CurrentUser = {
  id: string;
  name: string;
  role: "admin" | "broker";
  isAdmin: boolean;
  brokerId: string | null;
};

/** The logged-in team member, or null. Cached for the duration of one request. */
export const getCurrentUser = cache(async (): Promise<CurrentUser | null> => {
  const db = await supabaseServer();
  const {
    data: { user },
  } = await db.auth.getUser();
  if (!user) return null;
  const [{ data: profile }, { data: broker }] = await Promise.all([
    db.from("profiles").select("full_name, role").eq("id", user.id).single(),
    db.from("brokers").select("id, full_name").eq("profile_id", user.id).maybeSingle(),
  ]);
  if (!profile) return null;
  return {
    id: user.id,
    name: broker?.full_name ?? profile.full_name ?? "Team member",
    role: profile.role,
    isAdmin: profile.role === "admin",
    brokerId: broker?.id ?? null,
  };
});

export async function requireUser(): Promise<CurrentUser> {
  const me = await getCurrentUser();
  if (!me) redirect("/admin/login");
  return me;
}

export async function requireAdmin(): Promise<CurrentUser> {
  const me = await requireUser();
  if (!me.isAdmin) redirect("/admin");
  return me;
}

/**
 * Team members log in with an email address OR their mobile number.
 * A mobile number becomes an internal login name, e.g. 03001234567 → 923001234567@team.estatebnk.invalid
 * (".invalid" can never receive email; it's only a login name).
 */
export const PHONE_LOGIN_DOMAIN = "team.estatebnk.invalid";

export function loginIdToEmail(input: string): string {
  const v = input.trim().toLowerCase();
  if (v.includes("@")) return v;
  let digits = v.replace(/\D/g, "");
  if (digits.startsWith("0")) digits = "92" + digits.slice(1);
  return `${digits}@${PHONE_LOGIN_DOMAIN}`;
}

export function emailToLoginId(email: string | undefined | null): string {
  if (!email) return "";
  if (email.endsWith(`@${PHONE_LOGIN_DOMAIN}`)) {
    const digits = email.split("@")[0];
    return digits.startsWith("92") ? "0" + digits.slice(2) : digits;
  }
  return email;
}
