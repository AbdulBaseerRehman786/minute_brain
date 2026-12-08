import { after, NextResponse } from "next/server";
import { leadInput, notifyNewLead, saveLead } from "@/lib/leads";

// Simple protection against someone flooding the form: max 5 leads per 10 minutes per visitor.
// (Per server instance; a shared limit comes with the database.)
const hits = new Map<string, number[]>();
const WINDOW_MS = 10 * 60 * 1000;
const MAX_HITS = 5;

function tooMany(ip: string): boolean {
  const now = Date.now();
  const recent = (hits.get(ip) ?? []).filter((t) => now - t < WINDOW_MS);
  recent.push(now);
  hits.set(ip, recent);
  return recent.length > MAX_HITS;
}

export async function POST(req: Request) {
  const ip = req.headers.get("x-forwarded-for")?.split(",")[0]?.trim() ?? "unknown";
  if (tooMany(ip)) {
    return NextResponse.json({ ok: false, error: "Too many requests. Please try again later." }, { status: 429 });
  }

  let body: unknown;
  try {
    body = await req.json();
  } catch {
    return NextResponse.json({ ok: false, error: "Invalid request" }, { status: 400 });
  }

  const parsed = leadInput.safeParse(body);
  if (!parsed.success) {
    return NextResponse.json({ ok: false, error: "Please check your details and try again." }, { status: 400 });
  }

  // Spam trap filled in: pretend success, store nothing.
  if (parsed.data.contact.website) {
    return NextResponse.json({ ok: true });
  }

  try {
    const lead = await saveLead(parsed.data);
    // Alert the broker right after replying, so the visitor isn't kept waiting.
    after(() => notifyNewLead(lead.id).catch((e) => console.error("notify failed", e)));
    return NextResponse.json({ ok: true, brokerName: lead.brokerName });
  } catch (err) {
    console.error(err);
    return NextResponse.json(
      { ok: false, error: "Sorry, we couldn't save your details. Please message us on WhatsApp." },
      { status: 500 }
    );
  }
}
