import { promises as fs } from "fs";
import path from "path";
import { randomUUID } from "crypto";
import { z } from "zod";
import { buckets } from "@/config/buckets";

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

export type Lead = Omit<LeadInput, "contact"> & {
  id: string;
  createdAt: string;
  status: "new";
  contact: Omit<LeadInput["contact"], "website">;
};

/**
 * Saves a lead.
 *
 * Step 1: leads are written to a local file (.data/leads.json) so the forms can be
 * tested on a computer. In the next step this is replaced by the real database
 * (Supabase), followed by routing to the right broker and notifications.
 */
export async function saveLead(input: LeadInput): Promise<Lead> {
  const { website: _spamTrap, ...contact } = input.contact;
  const lead: Lead = {
    ...input,
    contact,
    id: randomUUID(),
    createdAt: new Date().toISOString(),
    status: "new",
  };

  if (process.env.NODE_ENV === "production") {
    // No database connected yet. Logged so nothing is silently lost on a preview deployment.
    console.log("[lead]", JSON.stringify(lead));
    return lead;
  }

  const dir = path.join(process.cwd(), ".data");
  const file = path.join(dir, "leads.json");
  await fs.mkdir(dir, { recursive: true });
  let all: Lead[] = [];
  try {
    all = JSON.parse(await fs.readFile(file, "utf8"));
  } catch {
    /* first lead */
  }
  all.push(lead);
  await fs.writeFile(file, JSON.stringify(all, null, 2));
  return lead;
}
