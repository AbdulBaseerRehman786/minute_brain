"use client";

import { useState } from "react";
import { useRouter } from "next/navigation";
import { photoUrl, type ListingPhoto } from "@/config/listings";
import { addPhotos, deletePhoto, makeCover } from "../../listing-actions";
import { uploadListingPhotos } from "./photo-upload";

export function PhotoManager({ listingId, photos }: { listingId: string; photos: ListingPhoto[] }) {
  const router = useRouter();
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState("");

  async function onFiles(list: FileList | null) {
    const files = Array.from(list ?? []).slice(0, 20);
    if (!files.length) return;
    setError("");
    try {
      setBusy(`Uploading 0 of ${files.length}…`);
      const paths = await uploadListingPhotos(listingId, files, (d, t) => setBusy(`Uploading ${d} of ${t}…`));
      await addPhotos(listingId, paths);
      router.refresh();
    } catch {
      setError("Some photos didn't upload. Please try again.");
    } finally {
      setBusy(null);
    }
  }

  async function run(label: string, fn: () => Promise<void>) {
    setBusy(label);
    await fn();
    router.refresh();
    setBusy(null);
  }

  return (
    <section className="a-card a-stack" aria-labelledby="photos-title">
      <h2 id="photos-title" className="a-h2">Photos ({photos.length})</h2>
      {photos.length > 0 && (
        <ul className="a-photos" role="list">
          {photos.map((p, i) => (
            <li key={p.id}>
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={photoUrl(p.thumb_path)} alt={`Photo ${i + 1}`} loading="lazy" />
              <div className="a-photo__actions">
                {i === 0 ? (
                  <span className="a-badge a-badge--accent">Cover</span>
                ) : (
                  <button type="button" className="link-btn" disabled={!!busy} onClick={() => run("Updating…", () => makeCover(p.id))}>Make cover</button>
                )}
                <button type="button" className="link-btn a-danger" disabled={!!busy} onClick={() => run("Removing…", () => deletePhoto(p.id))} aria-label={`Remove photo ${i + 1}`}>Remove</button>
              </div>
            </li>
          ))}
        </ul>
      )}
      <div className="field">
        <label htmlFor="add-photos">Add photos</label>
        <input id="add-photos" type="file" accept="image/*" multiple className="input" disabled={!!busy} onChange={(e) => onFiles(e.target.files)} />
      </div>
      {busy && <p className="a-ok" role="status">{busy}</p>}
      {error && <p className="error" role="alert">{error}</p>}
    </section>
  );
}
