import "server-only";
import { createClient } from "@supabase/supabase-js";
import type { Listing, ListingPhoto } from "@/config/listings";

/**
 * Read-only connection as an ordinary visitor (no login, no cookies).
 * The database only lets it see published listings.
 */
function publicDb() {
  const url = process.env.NEXT_PUBLIC_SUPABASE_URL;
  const key = process.env.NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY;
  if (!url || !key) return null;
  return createClient(url, key, { auth: { persistSession: false } });
}

export type PublicListing = Listing & { photos: ListingPhoto[] };

const FIELDS = "*, photos:listing_photos(id, listing_id, path, thumb_path, sort)";

export type ListingFilters = { type?: string; property?: string; area?: string };

export async function getPublicListings(f: ListingFilters = {}, limit = 60): Promise<PublicListing[]> {
  const db = publicDb();
  if (!db) return [];
  let q = db
    .from("listings")
    .select(FIELDS)
    .in("status", ["available", "under_offer"])
    .order("updated_at", { ascending: false })
    .limit(limit);
  if (f.type === "sale" || f.type === "rent") q = q.eq("listing_type", f.type);
  if (f.property) q = q.eq("property_type", f.property);
  if (f.area) q = q.eq("area", f.area);
  const { data, error } = await q;
  if (error) {
    console.error("listings query failed", error.message);
    return [];
  }
  return (data as PublicListing[]).map((l) => ({ ...l, photos: [...l.photos].sort((a, b) => a.sort - b.sort) }));
}

export async function getPublicListing(id: string): Promise<PublicListing | null> {
  if (!/^[0-9a-f-]{36}$/i.test(id)) return null;
  const db = publicDb();
  if (!db) return null;
  const { data } = await db.from("listings").select(FIELDS).eq("id", id).maybeSingle();
  if (!data) return null;
  const l = data as PublicListing;
  return { ...l, photos: [...l.photos].sort((a, b) => a.sort - b.sort) };
}
