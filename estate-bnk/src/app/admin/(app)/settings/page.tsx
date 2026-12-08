import { requireAdmin } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { SettingsForm } from "./SettingsForm";
import { PasswordForm } from "../account/PasswordForm";

export const metadata = { title: "Settings" };

export default async function SettingsPage() {
  await requireAdmin();
  const db = await supabaseServer();
  const { data } = await db.from("settings").select("key, value");
  const values = Object.fromEntries((data ?? []).map((r) => [r.key, r.value]));
  return (
    <>
      <h1 className="a-h1">Settings</h1>
      <SettingsForm values={values} />
      <PasswordForm />
    </>
  );
}
