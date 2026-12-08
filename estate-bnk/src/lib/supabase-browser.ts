"use client";

import { createBrowserClient } from "@supabase/ssr";

/** Database/storage connection in the browser, as the logged-in team member (used for photo uploads). */
export function supabaseBrowser() {
  return createBrowserClient(
    process.env.NEXT_PUBLIC_SUPABASE_URL!,
    process.env.NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY!
  );
}
