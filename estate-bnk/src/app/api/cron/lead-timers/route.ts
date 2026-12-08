import { NextResponse } from "next/server";
import { runLeadTimers } from "@/lib/lead-timers";

export const dynamic = "force-dynamic";

/** Called on a schedule by the hosting service. Protected by CRON_SECRET. */
export async function GET(req: Request) {
  const secret = process.env.CRON_SECRET;
  if (!secret || req.headers.get("authorization") !== `Bearer ${secret}`) {
    return NextResponse.json({ ok: false }, { status: 401 });
  }
  const result = await runLeadTimers();
  return NextResponse.json({ ok: true, ...result });
}
