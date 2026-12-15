/**
 * Business details for Estate BNK.
 *
 * RULE: never invent business details. Anything we have not been given yet is
 * written as placeholder("…"), which shows up on the site in a clearly marked
 * dashed box, and is listed in PROJECT_NOTES.md under "What Baseer needs to supply".
 */

export const PLACEHOLDER_PREFIX = "[PLACEHOLDER: ";

export function placeholder(what: string): string {
  return `${PLACEHOLDER_PREFIX}${what}]`;
}

export function isPlaceholder(value: string | null | undefined): boolean {
  return !value || value.startsWith(PLACEHOLDER_PREFIX);
}

export const site = {
  name: "Estate BNK",
  bnk: "Buy · Negotiate · Keep",
  url: process.env.NEXT_PUBLIC_SITE_URL ?? "http://localhost:3000",
  city: "Karachi",
  country: "Pakistan",

  // Facts supplied in the brief:
  yearsExperience: 40,
  brokerCount: 12,
  focusAreas: ["DHA Phase 8", "DHA", "Clifton"],
  otherAreas: [
    "DHA City",
    "Bahria Town",
    "Korangi Industrial Area",
    "SITE",
    "Other parts of Karachi",
  ],

  // To be supplied:
  founderName: "Sami ur Rehman",
  // Set in Vercel (Settings → Environment Variables → NEXT_PUBLIC_WHATSAPP_NUMBER), not in this public repo.
  whatsappNumber: process.env.NEXT_PUBLIC_WHATSAPP_NUMBER || placeholder("Main WhatsApp number, e.g. 923001234567"),
  phone: placeholder("Office phone number"),
  email: placeholder("Office email address"),
  address: placeholder("Office address"),
  officeHours: placeholder("Office hours, e.g. Mon–Sat, 10am–7pm"),
  /** Finishes the sentence "A broker will contact you on WhatsApp …" */
  responsePromise: placeholder("how fast you promise to reply, e.g. within 2 working hours"),
} as const;

/** Areas offered in forms. Editable here; moves into the database with the admin dashboard. */
export const areaOptions = [
  "DHA Phase 8",
  "DHA (other phases)",
  "Clifton",
  "DHA City",
  "Bahria Town",
  "Korangi Industrial Area",
  "SITE",
  "Elsewhere in Karachi",
  "Not sure yet",
];

/** WhatsApp click-to-chat link, or null if the number hasn't been supplied yet. */
export function whatsappLink(message?: string): string | null {
  const digits = site.whatsappNumber.replace(/\D/g, "");
  if (isPlaceholder(site.whatsappNumber) || digits.length < 10) return null;
  const text = message ? `?text=${encodeURIComponent(message)}` : "";
  return `https://wa.me/${digits}${text}`;
}
