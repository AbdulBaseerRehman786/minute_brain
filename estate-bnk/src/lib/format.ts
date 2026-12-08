/** Shared labels and date formatting for the dashboard (Karachi time). */

export const STATUSES = ["new", "contacted", "viewing", "negotiation", "closed_won", "closed_lost"] as const;
export type LeadStatus = (typeof STATUSES)[number];

export const STATUS_LABEL: Record<LeadStatus, string> = {
  new: "New",
  contacted: "Contacted",
  viewing: "Viewing",
  negotiation: "Negotiation",
  closed_won: "Closed: won",
  closed_lost: "Closed: lost",
};

export const CATEGORY_LABEL: Record<string, string> = {
  plots: "Plots",
  residential: "Residential (houses, bungalows, apartments)",
  commercial: "Commercial",
  industrial: "Industrial / factory",
  rentals: "Rentals",
  overseas: "Overseas management",
};

const TZ = "Asia/Karachi";

export function formatDateTime(iso: string | null | undefined): string {
  if (!iso) return "";
  return new Intl.DateTimeFormat("en-GB", {
    timeZone: TZ,
    day: "numeric",
    month: "short",
    hour: "numeric",
    minute: "2-digit",
    hour12: true,
  }).format(new Date(iso));
}

export function timeAgo(iso: string | null | undefined, now = Date.now()): string {
  if (!iso) return "";
  const min = Math.round((now - new Date(iso).getTime()) / 60000);
  if (min < 1) return "just now";
  if (min < 60) return `${min} min ago`;
  const h = Math.round(min / 60);
  if (h < 24) return `${h} h ago`;
  const d = Math.round(h / 24);
  return `${d} day${d === 1 ? "" : "s"} ago`;
}

export function formatMinutes(min: number | null): string {
  if (min === null || !isFinite(min)) return "–";
  if (min < 60) return `${Math.round(min)} min`;
  const h = min / 60;
  if (h < 48) return `${h.toFixed(1)} h`;
  return `${(h / 24).toFixed(1)} days`;
}

/** Karachi local time → value for <input type="datetime-local"> and back. */
export function toKarachiInput(d: Date): string {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: TZ,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).formatToParts(d);
  const get = (t: string) => parts.find((p) => p.type === t)?.value ?? "00";
  return `${get("year")}-${get("month")}-${get("day")}T${get("hour") === "24" ? "00" : get("hour")}:${get("minute")}`;
}

export function fromKarachiInput(v: string): string | null {
  if (!v) return null;
  // Pakistan has no daylight saving: always UTC+5.
  const d = new Date(`${v}:00+05:00`);
  return isNaN(d.getTime()) ? null : d.toISOString();
}

export function waLink(phone: string, text?: string): string {
  let digits = phone.replace(/\D/g, "");
  if (digits.startsWith("0")) digits = "92" + digits.slice(1);
  return `https://wa.me/${digits}${text ? `?text=${encodeURIComponent(text)}` : ""}`;
}

/** The last moment of today in Karachi (UTC+5, no daylight saving), as an ISO time. */
export function endOfKarachiDay(now = new Date()): string {
  const PKT = 5 * 3600_000;
  const local = new Date(now.getTime() + PKT);
  local.setUTCHours(23, 59, 59, 999);
  return new Date(local.getTime() - PKT).toISOString();
}
