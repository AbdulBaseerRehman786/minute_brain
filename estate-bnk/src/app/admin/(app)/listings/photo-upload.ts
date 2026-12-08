"use client";

import { supabaseBrowser } from "@/lib/supabase-browser";

/** Shrinks a phone photo before upload, so it's quick on slow connections. */
async function resize(file: File, maxSide: number, quality: number): Promise<Blob> {
  const bitmap = await createImageBitmap(file, { imageOrientation: "from-image" });
  const scale = Math.min(1, maxSide / Math.max(bitmap.width, bitmap.height));
  const w = Math.round(bitmap.width * scale);
  const h = Math.round(bitmap.height * scale);
  const canvas = document.createElement("canvas");
  canvas.width = w;
  canvas.height = h;
  canvas.getContext("2d")!.drawImage(bitmap, 0, 0, w, h);
  bitmap.close();
  return new Promise((resolve, reject) =>
    canvas.toBlob((b) => (b ? resolve(b) : reject(new Error("Couldn't process photo"))), "image/jpeg", quality)
  );
}

/** Uploads photos for a listing; returns storage paths for each (full + thumbnail). */
export async function uploadListingPhotos(
  listingId: string,
  files: File[],
  onProgress?: (done: number, total: number) => void
): Promise<{ path: string; thumb: string }[]> {
  const db = supabaseBrowser();
  const out: { path: string; thumb: string }[] = [];
  let done = 0;
  for (const file of files) {
    const [full, thumb] = await Promise.all([resize(file, 1600, 0.82), resize(file, 640, 0.78)]);
    const name = crypto.randomUUID();
    const path = `${listingId}/${name}.jpg`;
    const thumbPath = `${listingId}/${name}_t.jpg`;
    const opts = { contentType: "image/jpeg", cacheControl: "31536000", upsert: false };
    const [a, b] = await Promise.all([
      db.storage.from("listing-photos").upload(path, full, opts),
      db.storage.from("listing-photos").upload(thumbPath, thumb, opts),
    ]);
    if (a.error || b.error) throw new Error(a.error?.message ?? b.error?.message);
    out.push({ path, thumb: thumbPath });
    onProgress?.(++done, files.length);
  }
  return out;
}
