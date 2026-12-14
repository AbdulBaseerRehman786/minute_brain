import { promises as fs } from "fs";
import path from "path";
import { randomUUID } from "crypto";
import { z } from "zod";
import { buckets } from "@/config/buckets";
import { categoriesFor } from "@/config/routing";
import { supabaseAdmin } from "./supabase-admin";
import { adminRecipients, alert } from "./notify";
import { leadSummary } from "./lead-summary";

/** What a lead looks like when it arrives from any form (and later, the chatbot). */
export const leadInput = z.object({
  listingId: z.string().uuid().optional(),
  bucket: z.string().refine((s) => buckets.some((b) => b.slug === s), "Unknown bucket"),
  answers: z.record(z.string(), z.union([z.string().max(500), z.array(z.string().max(200)).max(20)])),
  contact: z.object({
    name: z.string().trim().min(2).max(100),
    phone: z
      .string()
      .trim()
      .max(30)
      .refine((p) => {
        const d = p.replace(/\D/g, "");
        return d.length >= 10 && d.length <= 15;
      }, "Invalid phone number"),
    email: z.union([z.literal(""), z.string().trim().email().max(200)]).optional(),
    country: z.string().max(60).optional(),
    website: z.string().max(200).optional(), // spam trap
  }),
  source: z.object({
    channel: z.enum(["form", "listing", "chatbot", "valuation", "whatsapp", "other"]),
    page: z.string().max(300).optional(),
    referrer: z.string().max(500).optional(),
    campaign: z.string().max(100).optional(),
    medium: z.string().max(100).optional(),
    sourceParam: z.string().max(100).optional(),
  }),
});

export type LeadInput = z.infer<typeof leadInput>;

/** Pulls the key facts out of each bucket's answers, so leads can be routed and reported on. */
function normalise(input: LeadInput) {
  const a = input.answers;
  const one = (v: unknown) => (typeof v === "string" && v ? v : undefined);
  const list = (v: unknown): string[] => (Array.isArray(v) ? v : typeof v === "string" && v ? [v] : []);

  const intentByBucket: Record<string, string | undefined> = {
    invest: "invest",
    overseas: "manage",
    "find-a-home": one(a.intent)?.toLowerCase(),
    "sell-or-rent-out": one(a.intent)?.toLowerCase(),
  };

  const intent = intentByBucket[input.bucket] ?? one(a.intent)?.toLowerCase() ?? null;
  const property_types = list(a.propertyTypes ?? a.propertyType);
  return {
    intent,
    property_types,
    categories: categoriesFor(input.bucket, intent, property_types),
    areas: list(a.areas ?? a.area),
    budget: one(a.budget) ?? null,
    size_wanted: one(a.size) ?? null,
    timeline: one(a.timeline) ?? null,
  };
}

/**
 * Saves a lead.
 *
 * With the database connected (Supabase settings in .env.local / the hosting
 * settings), the lead is saved there. Without it, a local file is used when
 * testing on a computer, so nothing is lost while setting up.
 */
export type SavedLead = { id: string; brokerName?: string };

export async function saveLead(input: LeadInput): Promise<SavedLead> {
  const { website: _spamTrap, ...contact } = input.contact;
  const db = supabaseAdmin();

  if (db) {
    const { data, error } = await db
      .from("leads")
      .insert({
        bucket: input.bucket,
        name: contact.name,
        phone: contact.phone,
        email: contact.email || null,
        country: contact.country || null,
        ...normalise(input),
        answers: input.answers,
        source_channel: input.source.channel,
        source_page: input.source.page ?? null,
        referrer: input.source.referrer ?? null,
        utm_source: input.source.sourceParam ?? null,
        utm_medium: input.source.medium ?? null,
        utm_campaign: input.source.campaign ?? null,
        listing_id: input.listingId ?? null,
      })
      .select("id")
      .single();
    if (error) throw new Error(`Could not save lead: ${error.message}`);
    const id = data.id as string;

    // An enquiry about a specific listing goes straight to the broker who owns it.
    if (input.listingId) {
      const { data: listing } = await db
        .from("listings")
        .select("broker_id, brokers(full_name, active)")
        .eq("id", input.listingId)
        .maybeSingle();
      const owner = listing?.brokers as unknown as { full_name: string; active: boolean } | null;
      if (listing?.broker_id && owner?.active) {
        await db.from("leads").update({ assigned_broker_id: listing.broker_id, assigned_at: new Date().toISOString() }).eq("id", id);
        await db.from("lead_events").insert({
          lead_id: id,
          type: "assigned",
          detail: { broker_id: listing.broker_id, rule: "listing_owner" },
        });
        return { id, brokerName: owner.full_name };
      }
      // A listing with no broker (e.g. the office's own plots) goes to the admin queue.
      if (listing && !listing.broker_id) {
        await db.from("lead_events").insert({
          lead_id: id,
          type: "unassigned",
          detail: { reason: "Listing has no broker: admin queue" },
        });
        return { id };
      }
    }

    // Otherwise route to a broker. If routing fails, the lead is still safely saved (admin queue).
    const { data: brokerId, error: routeError } = await db.rpc("route_lead", { p_lead_id: id });
    if (routeError) {
      console.error("route_lead failed", routeError.message);
      return { id };
    }
    if (!brokerId) return { id };
    const { data: broker } = await db.from("brokers").select("full_name").eq("id", brokerId).single();
    return { id, brokerName: broker?.full_name };
  }

  const lead = { ...input, contact, id: randomUUID(), createdAt: new Date().toISOString() };

  if (process.env.NODE_ENV === "production") {
    console.log("[lead: no database configured]", JSON.stringify(lead));
    return { id: lead.id };
  }

  const dir = path.join(process.cwd(), ".data");
  const file = path.join(dir, "leads.json");
  await fs.mkdir(dir, { recursive: true });
  let all: unknown[] = [];
  try {
    all = JSON.parse(await fs.readFile(file, "utf8"));
  } catch {
    /* first lead */
  }
  all.push(lead);
  await fs.writeFile(file, JSON.stringify(all, null, 2));
  return { id: lead.id };
}

/**
 * Alerts the assigned broker about a new lead, or the admins if nobody matched.
 * Runs after the visitor has already seen their thank-you message.
 */
export async function notifyNewLead(leadId: string): Promise<void> {
  const db = supabaseAdmin();
  if (!db) return;
  const { data: lead } = await db
    .from("leads")
    .select("id, name, phone, bucket, intent, property_types, areas, size_wanted, budget, timeline, brokers(full_name, whatsapp, email)")
    .eq("id", leadId)
    .single();
  if (!lead) return;

  const summary = leadSummary(lead);
  const broker = lead.brokers as unknown as { full_name: string; whatsapp: string | null; email: string | null } | null;

  if (broker) {
    await alert(
      db,
      lead.id,
      "new_lead",
      [{ whatsapp: broker.whatsapp, email: broker.email, label: broker.full_name }],
      [summary, lead.name, lead.phone],
      `New lead for you: ${summary}\n\nClient: ${lead.name}\nWhatsApp: ${lead.phone}\n\nPlease contact them and mark the lead as contacted.`
    );
  } else {
    await alert(
      db,
      lead.id,
      "admin_alert",
      await adminRecipients(db),
      ["New lead with no matching broker", summary, lead.phone],
      `A new lead didn't match any broker and is waiting in the admin queue.\n\n${summary}\nClient: ${lead.name}\nWhatsApp: ${lead.phone}`
    );
  }
}
