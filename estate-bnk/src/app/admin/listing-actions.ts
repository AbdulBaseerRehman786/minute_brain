"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { requireUser } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { LISTING_AREAS, LISTING_STATUS, LISTING_TYPES, PROPERTY_TYPES, SIZE_UNITS } from "@/config/listings";

export type ListingFormState = { error?: string; ok?: string; id?: string } | null;

const has = <T extends object>(obj: T, k: string): k is Extract<keyof T, string> => k in obj;

function refresh(id?: string) {
  revalidatePath("/admin/listings");
  revalidatePath("/listings");
  revalidatePath("/");
  if (id) {
    revalidatePath(`/admin/listings/${id}`);
    revalidatePath(`/listings/${id}`);
  }
}

export async function saveListing(_prev: ListingFormState, form: FormData): Promise<ListingFormState> {
  const me = await requireUser();
  const id = String(form.get("id") ?? "") || null;
  const s = (k: string) => String(form.get(k) ?? "").trim();
  const n = (k: string) => {
    const v = s(k).replace(/,/g, "");
    if (!v) return null;
    const x = Number(v);
    return isFinite(x) && x > 0 ? x : NaN;
  };

  const listing_type = s("listing_type");
  const property_type = s("property_type");
  const area = s("area");
  const status = s("status") || "available";
  const size_unit = s("size_unit") || null;
  if (!has(LISTING_TYPES, listing_type)) return { error: "Please choose For sale or For rent." };
  if (!has(PROPERTY_TYPES, property_type)) return { error: "Please choose the property type." };
  if (!LISTING_AREAS.includes(area)) return { error: "Please choose the area." };
  if (!has(LISTING_STATUS, status)) return { error: "Please choose a status." };
  if (size_unit && !(SIZE_UNITS as readonly string[]).includes(size_unit)) return { error: "Please choose a size unit." };

  const price = form.get("price_on_request") === "on" ? null : n("price_pkr");
  const size = n("size_value");
  const beds = n("bedrooms");
  const baths = n("bathrooms");
  if (Number.isNaN(price)) return { error: "Please enter the price as a number, in rupees." };
  if (price === null && form.get("price_on_request") !== "on") return { error: "Please enter a price, or tick “Price on request”." };
  if (Number.isNaN(size)) return { error: "Please enter the size as a number." };
  if (Number.isNaN(beds) || Number.isNaN(baths)) return { error: "Bedrooms and bathrooms must be numbers." };

  const title = s("title").slice(0, 120);
  if (title.length < 5) return { error: "Please give the listing a short title." };

  const row: Record<string, unknown> = {
    listing_type,
    property_type,
    area,
    phase_block: s("phase_block").slice(0, 120) || null,
    size_value: size,
    size_unit: size ? size_unit ?? "sq yd" : null,
    bedrooms: property_type === "house" || property_type === "apartment" ? beds : null,
    bathrooms: property_type === "house" || property_type === "apartment" ? baths : null,
    price_pkr: price === null ? null : Math.round(price),
    title,
    description: s("description").slice(0, 5000) || null,
    status,
    published: form.get("published") === "on",
    facing: s("facing").slice(0, 40) || null,
    features: [
      ...form.getAll("features").map((f) => String(f).trim()),
      ...s("features_other").split(",").map((f) => f.trim()),
    ]
      .filter(Boolean)
      .map((f) => f.slice(0, 60))
      .filter((f, i, a) => a.indexOf(f) === i)
      .slice(0, 12),
    road_width: s("road_width").slice(0, 40) || null,
    paperwork: s("paperwork").slice(0, 60) || null,
    dimensions: s("dimensions").slice(0, 40) || null,
  };

  // Owner: brokers always own their own listings; admins can pick any broker.
  const ownerField = s("broker_id");
  if (me.isAdmin && ownerField === "none") row.broker_id = null;
  else if (me.isAdmin && ownerField) row.broker_id = ownerField;
  else if (!id) {
    if (!me.brokerId) return { error: "Please choose which broker this listing belongs to." };
    row.broker_id = me.brokerId;
  }

  const db = await supabaseServer();
  // Private: never shown on the website.
  const plotNo = s("plot_no").slice(0, 40) || null;
  const savePrivate = (listingId: string) =>
    db.from("listing_private").upsert({ listing_id: listingId, plot_no: plotNo, updated_at: new Date().toISOString() });

  if (id) {
    const { error } = await db.from("listings").update(row).eq("id", id);
    if (error) return { error: "Couldn't save. Please try again." };
    const { error: privError } = await savePrivate(id);
    if (privError) return { error: "Saved, but the plot number couldn't be saved. Please try again." };
    refresh(id);
    return { ok: "Saved.", id };
  }
  const { data, error } = await db.from("listings").insert(row).select("id").single();
  if (error || !data) return { error: "Couldn't save. Please try again." };
  if (plotNo) await savePrivate(data.id);
  refresh(data.id);
  return { ok: "Saved.", id: data.id };
}

/** "Still accurate": refreshes the Last updated date without changing anything else. */
export async function confirmListing(id: string) {
  await requireUser();
  const db = await supabaseServer();
  const { data } = await db.from("listings").select("status").eq("id", id).single();
  if (data) await db.from("listings").update({ status: data.status }).eq("id", id);
  refresh(id);
}

export async function deleteListing(id: string) {
  await requireUser();
  const db = await supabaseServer();
  const { data: photos } = await db.from("listing_photos").select("path, thumb_path").eq("listing_id", id);
  const { error } = await db.from("listings").delete().eq("id", id);
  if (!error && photos?.length) {
    await db.storage.from("listing-photos").remove(photos.flatMap((p) => [p.path, p.thumb_path]));
  }
  refresh();
  redirect("/admin/listings");
}

export async function addPhotos(listingId: string, items: { path: string; thumb: string }[]) {
  await requireUser();
  const ok = items.filter((i) => i.path.startsWith(`${listingId}/`) && i.thumb.startsWith(`${listingId}/`)).slice(0, 30);
  if (!ok.length) return;
  const db = await supabaseServer();
  const { data: existing } = await db.from("listing_photos").select("sort").eq("listing_id", listingId).order("sort", { ascending: false }).limit(1);
  let next = (existing?.[0]?.sort ?? -1) + 1;
  await db.from("listing_photos").insert(ok.map((i) => ({ listing_id: listingId, path: i.path, thumb_path: i.thumb, sort: next++ })));
  refresh(listingId);
}

export async function deletePhoto(photoId: string) {
  await requireUser();
  const db = await supabaseServer();
  const { data: p } = await db.from("listing_photos").select("listing_id, path, thumb_path").eq("id", photoId).single();
  if (!p) return;
  const { error } = await db.from("listing_photos").delete().eq("id", photoId);
  if (!error) await db.storage.from("listing-photos").remove([p.path, p.thumb_path]);
  refresh(p.listing_id);
}

/** Make this photo the cover (first). */
export async function makeCover(photoId: string) {
  await requireUser();
  const db = await supabaseServer();
  const { data: p } = await db.from("listing_photos").select("listing_id").eq("id", photoId).single();
  if (!p) return;
  const { data: all } = await db.from("listing_photos").select("id").eq("listing_id", p.listing_id).order("sort");
  const order = [photoId, ...(all ?? []).map((x) => x.id).filter((x) => x !== photoId)];
  for (let i = 0; i < order.length; i++) {
    await db.from("listing_photos").update({ sort: i }).eq("id", order[i]);
  }
  refresh(p.listing_id);
}
