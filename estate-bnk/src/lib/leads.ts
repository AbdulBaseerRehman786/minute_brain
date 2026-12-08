import { promises as fs } from "fs";
import path from "path";
import { randomUUID } from "crypto";
import { z } from "zod";
import { buckets } from "@/config/buckets";
import { supabaseAdmin } from "./supabase-admin";

/** What a lead looks like when it arrives from any form (and later, the chatbot). */
export const leadInput = z.object({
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
    channel: z.enum(["form", "chatbot", "valuation", "whatsapp", "other"]),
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

  return {
    intent: intentByBucket[input.bucket] ?? one(a.intent)?.toLowerCase() ?? null,
    property_types: list(a.propertyTypes ?? a.propertyType),
    areas: list(a.areas ?? a.area),
    budget: one(a.budget) ?? null,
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
export async function saveLead(input: LeadInput): Promise<{ id: string }> {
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
      })
      .select("id")
      .single();
    if (error) throw new Error(`Could not save lead: ${error.message}`);
    return { id: data.id as string };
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
