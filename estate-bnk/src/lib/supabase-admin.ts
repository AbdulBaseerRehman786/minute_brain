import "server-only";
import { createClient, type SupabaseClient } from "@supabase/supabase-js";

/**
 * Database connection used only on the server (never sent to visitors' browsers).
 * It uses the secret key, so it can write leads regardless of the security rules.
 * Returns null if the database settings haven't been filled in.
 */
let client: SupabaseClient | null = null;

export function supabaseAdmin(): SupabaseClient | null {
  const url = process.env.NEXT_PUBLIC_SUPABASE_URL;
  const key = process.env.SUPABASE_SECRET_KEY;
  if (!url || !key) return null;
  client ??= createClient(url, key, {
    auth: { persistSession: false, autoRefreshToken: false },
  });
  return client;
}
