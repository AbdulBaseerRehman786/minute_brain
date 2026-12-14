/** Listing options and formatting. Shared by the public pages and the dashboard. */

import { areaOptions } from "./site";

export const PROPERTY_TYPES = {
  plot: "Plot",
  house: "House / bungalow",
  apartment: "Apartment",
  commercial: "Commercial",
  industrial: "Industrial / factory",
} as const;
export type PropertyType = keyof typeof PROPERTY_TYPES;

/** Headings for each category ("sub listing") on the public listings page. */
export const PROPERTY_CATEGORIES: Record<PropertyType, string> = {
  plot: "Plots",
  house: "Houses & bungalows",
  apartment: "Apartments",
  commercial: "Commercial",
  industrial: "Industrial & factories",
};

export const LISTING_TYPES = { sale: "For sale", rent: "For rent" } as const;
export type ListingType = keyof typeof LISTING_TYPES;

export const LISTING_STATUS = {
  available: "Available",
  under_offer: "Under offer",
  sold: "Sold / rented",
} as const;
export type ListingStatus = keyof typeof LISTING_STATUS;

export const SIZE_UNITS = ["sq yd", "kanal", "sq ft"] as const;

/** Areas a listing can be in (the form's list, minus "Not sure yet"). */
export const LISTING_AREAS = areaOptions.filter((a) => a !== "Not sure yet");

export type Listing = {
  id: string;
  created_at: string;
  updated_at: string;
  broker_id: string | null;
  listing_type: ListingType;
  property_type: PropertyType;
  area: string;
  phase_block: string | null;
  size_value: number | null;
  size_unit: string | null;
  bedrooms: number | null;
  bathrooms: number | null;
  price_pkr: number | null;
  title: string;
  description: string | null;
  status: ListingStatus;
  published: boolean;
  facing: string | null;
  features: string[];
  road_width: string | null;
  paperwork: string | null;
  dimensions: string | null;
};

/** Suggestions for the key-detail fields (any other text can be typed too). */
export const FACING_OPTIONS = ["West", "East", "North", "South", "West and East", "North and South"];
export const FEATURE_OPTIONS = [
  "Corner",
  "Next to corner",
  "Main road / boulevard",
  "Park-facing",
  "Beach / sea-facing",
  "Cul-de-sac (gola)",
  "Facing commercial",
  "Irregular plot",
  "Street plot",
];
export const ROAD_WIDTH_OPTIONS = ["30–40 ft", "50 ft", "60 ft", "100 ft or more"];
export const PAPERWORK_OPTIONS = ["Transfer-ready", "Transfer in process"];

/** "West-facing · Corner" style summary for cards. */
export function keySummary(l: Pick<Listing, "facing" | "features">): string | null {
  const parts = [l.facing ? `${l.facing}-facing` : null, ...(l.features ?? []).filter((f) => f !== "Street plot")];
  return parts.filter(Boolean).join(" · ") || null;
}

export type ListingPhoto = { id: string; listing_id: string; path: string; thumb_path: string; sort: number };

/** PKR in the way Karachi talks about property: crore and lakh. */
export function formatPKR(n: number | null | undefined, rent = false): string {
  if (!n) return "Price on request";
  const trim = (x: number) => (Math.round(x * 100) / 100).toString();
  let s: string;
  if (n >= 10_000_000) s = `PKR ${trim(n / 10_000_000)} crore`;
  else if (n >= 100_000) s = `PKR ${trim(n / 100_000)} lakh`;
  else s = `PKR ${n.toLocaleString("en-PK")}`;
  return rent ? `${s} / month` : s;
}

export function formatSize(l: Pick<Listing, "size_value" | "size_unit">): string | null {
  if (!l.size_value || !l.size_unit) return null;
  return `${Number(l.size_value).toLocaleString("en-PK")} ${l.size_unit}`;
}

export function photoUrl(path: string): string {
  return `${process.env.NEXT_PUBLIC_SUPABASE_URL}/storage/v1/object/public/listing-photos/${path}`;
}

export function formatDate(iso: string): string {
  return new Intl.DateTimeFormat("en-GB", { timeZone: "Asia/Karachi", day: "numeric", month: "short", year: "numeric" }).format(
    new Date(iso)
  );
}
