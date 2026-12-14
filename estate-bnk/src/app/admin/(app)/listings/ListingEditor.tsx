"use client";

import { useActionState, useEffect, useState } from "react";
import { useRouter } from "next/navigation";
import {
  FACING_OPTIONS,
  FEATURE_OPTIONS,
  LISTING_AREAS,
  PAPERWORK_OPTIONS,
  ROAD_WIDTH_OPTIONS,
  LISTING_STATUS,
  LISTING_TYPES,
  PROPERTY_TYPES,
  SIZE_UNITS,
  formatPKR,
  type Listing,
} from "@/config/listings";
import { addPhotos, saveListing, type ListingFormState } from "../../listing-actions";
import { uploadListingPhotos } from "./photo-upload";

type Props = {
  listing?: Listing;
  plotNo?: string | null;
  isAdmin: boolean;
  brokers?: { id: string; full_name: string }[];
  myBrokerId: string | null;
};

export function ListingEditor({ listing: l, plotNo, isAdmin, brokers, myBrokerId }: Props) {
  const router = useRouter();
  const [state, action, pending] = useActionState<ListingFormState, FormData>(saveListing, null);
  const [type, setType] = useState(l?.property_type ?? "plot");
  const [price, setPrice] = useState(l?.price_pkr ? String(l.price_pkr) : "");
  const [onRequest, setOnRequest] = useState(!!l && !l.price_pkr);
  const [files, setFiles] = useState<File[]>([]);
  const [uploading, setUploading] = useState<string | null>(null);
  const [uploadError, setUploadError] = useState("");
  const isNew = !l;
  const rooms = type === "house" || type === "apartment";
  const priceNum = Number(price.replace(/,/g, ""));

  // After a new listing is saved: upload the chosen photos, then open the listing.
  useEffect(() => {
    if (!isNew || !state?.id) return;
    const id = state.id;
    (async () => {
      if (files.length) {
        try {
          setUploading(`Uploading photos 0 of ${files.length}…`);
          const paths = await uploadListingPhotos(id, files, (d, t) => setUploading(`Uploading photos ${d} of ${t}…`));
          await addPhotos(id, paths);
        } catch {
          setUploadError("The listing was saved, but some photos didn't upload. You can add them again on the next screen.");
        }
      }
      router.push(`/admin/listings/${id}?saved=1`);
    })();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [state?.id]);

  return (
    <form action={action} className="a-stack">
      {l && <input type="hidden" name="id" value={l.id} />}

      <section className="a-card a-stack">
        <h2 className="a-h2">Basics</h2>
        <fieldset className="a-fieldset">
          <legend>For sale or rent?</legend>
          <div className="a-checks">
            {Object.entries(LISTING_TYPES).map(([k, v]) => (
              <label key={k} className="a-check">
                <input type="radio" name="listing_type" value={k} defaultChecked={(l?.listing_type ?? "sale") === k} /> {v}
              </label>
            ))}
          </div>
        </fieldset>
        <fieldset className="a-fieldset">
          <legend>Property type</legend>
          <div className="a-checks">
            {Object.entries(PROPERTY_TYPES).map(([k, v]) => (
              <label key={k} className="a-check">
                <input type="radio" name="property_type" value={k} checked={type === k} onChange={() => setType(k as typeof type)} /> {v}
              </label>
            ))}
          </div>
        </fieldset>
        <div className="a-grid2 a-grid2--tight">
          <div className="field">
            <label htmlFor="area">Area</label>
            <select id="area" name="area" className="input" defaultValue={l?.area ?? "DHA Phase 8"} required>
              {LISTING_AREAS.map((a) => <option key={a}>{a}</option>)}
            </select>
          </div>
          <div className="field">
            <label htmlFor="phase_block">Phase / block / street <span className="muted">(optional)</span></label>
            <input id="phase_block" name="phase_block" className="input" defaultValue={l?.phase_block ?? ""} placeholder="e.g. Zone A, Street 12" />
          </div>
          <div className="field">
            <label htmlFor="plot_no">Plot / house number <span className="muted">(team only, never shown on the website)</span></label>
            <input id="plot_no" name="plot_no" className="input" maxLength={40} defaultValue={plotNo ?? ""} placeholder="e.g. 150" />
          </div>
          <div className="field">
            <label htmlFor="size_value">Size</label>
            <div className="a-row a-row--nowrap">
              <input id="size_value" name="size_value" className="input" inputMode="decimal" defaultValue={l?.size_value ?? ""} placeholder="500" />
              <label htmlFor="size_unit" className="visually-hidden">Size unit</label>
              <select id="size_unit" name="size_unit" className="input input--unit" defaultValue={l?.size_unit ?? "sq yd"}>
                {SIZE_UNITS.map((u) => <option key={u}>{u}</option>)}
              </select>
            </div>
          </div>
          {rooms && (
            <div className="a-row a-row--nowrap">
              <div className="field">
                <label htmlFor="bedrooms">Bedrooms</label>
                <input id="bedrooms" name="bedrooms" className="input" inputMode="numeric" defaultValue={l?.bedrooms ?? ""} />
              </div>
              <div className="field">
                <label htmlFor="bathrooms">Bathrooms</label>
                <input id="bathrooms" name="bathrooms" className="input" inputMode="numeric" defaultValue={l?.bathrooms ?? ""} />
              </div>
            </div>
          )}
        </div>
      </section>

      <section className="a-card a-stack">
        <h2 className="a-h2">Key details <span className="muted small">(shown on the website; leave blank if not sure)</span></h2>
        <div className="a-grid2 a-grid2--tight">
          <div className="field">
            <label htmlFor="facing">Facing</label>
            <input id="facing" name="facing" className="input" list="facing-list" maxLength={40} defaultValue={l?.facing ?? ""} placeholder="e.g. West" />
            <datalist id="facing-list">{FACING_OPTIONS.map((o) => <option key={o} value={o} />)}</datalist>
          </div>
          <div className="field">
            <label htmlFor="dimensions">Dimensions</label>
            <input id="dimensions" name="dimensions" className="input" maxLength={40} defaultValue={l?.dimensions ?? ""} placeholder="e.g. 120 × 150 ft" />
          </div>
          <div className="field">
            <label htmlFor="road_width">Road width</label>
            <input id="road_width" name="road_width" className="input" list="road-list" maxLength={40} defaultValue={l?.road_width ?? ""} placeholder="e.g. 60 ft" />
            <datalist id="road-list">{ROAD_WIDTH_OPTIONS.map((o) => <option key={o} value={o} />)}</datalist>
          </div>
          <div className="field">
            <label htmlFor="paperwork">Paperwork</label>
            <select id="paperwork" name="paperwork" className="input" defaultValue={l?.paperwork ?? ""}>
              <option value="">Not sure / don&apos;t show</option>
              {PAPERWORK_OPTIONS.map((o) => <option key={o}>{o}</option>)}
              {l?.paperwork && !PAPERWORK_OPTIONS.includes(l.paperwork) && <option>{l.paperwork}</option>}
            </select>
          </div>
        </div>
        <fieldset className="a-fieldset">
          <legend>Location</legend>
          <div className="a-checks">
            {FEATURE_OPTIONS.map((o) => (
              <label key={o} className="a-check">
                <input type="checkbox" name="features" value={o} defaultChecked={l?.features?.includes(o)} /> {o}
              </label>
            ))}
          </div>
        </fieldset>
        <div className="field">
          <label htmlFor="features_other">Other location details <span className="muted">(optional, separate with commas)</span></label>
          <input
            id="features_other"
            name="features_other"
            className="input"
            defaultValue={(l?.features ?? []).filter((f) => !FEATURE_OPTIONS.includes(f)).join(", ")}
            placeholder="e.g. Near mosque"
          />
        </div>
      </section>

      <section className="a-card a-stack">
        <h2 className="a-h2">Price</h2>
        <div className="field">
          <label htmlFor="price_pkr">Price in rupees (PKR){" "}<span className="muted">for rent: per month</span></label>
          <input
            id="price_pkr"
            name="price_pkr"
            className="input"
            inputMode="numeric"
            value={price}
            onChange={(e) => setPrice(e.target.value)}
            disabled={onRequest}
            placeholder="e.g. 45000000"
            aria-describedby="price-help"
          />
          <p id="price-help" className="small a-pricehelp" aria-live="polite">
            {!onRequest && priceNum > 0 ? <>= <strong>{formatPKR(priceNum)}</strong></> : "Type the full amount; we'll show it in crore/lakh."}
          </p>
        </div>
        <label className="a-check">
          <input type="checkbox" name="price_on_request" checked={onRequest} onChange={(e) => setOnRequest(e.target.checked)} /> Price on request
        </label>
      </section>

      <section className="a-card a-stack">
        <h2 className="a-h2">Description</h2>
        <div className="field">
          <label htmlFor="title">Title</label>
          <input id="title" name="title" className="input" maxLength={120} defaultValue={l?.title ?? ""} placeholder="e.g. 500 sq yd corner plot, Phase 8" required />
        </div>
        <div className="field">
          <label htmlFor="description">Details <span className="muted">(optional)</span></label>
          <textarea id="description" name="description" className="input" rows={5} defaultValue={l?.description ?? ""} placeholder="Facing, possession, condition, nearby…" />
        </div>
      </section>

      {isNew && (
        <section className="a-card a-stack">
          <h2 className="a-h2">Photos</h2>
          <div className="field">
            <label htmlFor="photos">Add photos <span className="muted">(you can add more later)</span></label>
            <input id="photos" type="file" accept="image/*" multiple className="input" onChange={(e) => setFiles(Array.from(e.target.files ?? []).slice(0, 20))} />
          </div>
          {files.length > 0 && <p className="small muted">{files.length} photo{files.length > 1 ? "s" : ""} selected. The first will be the cover.</p>}
        </section>
      )}

      <section className="a-card a-stack">
        <h2 className="a-h2">Status</h2>
        <div className="a-checks">
          {Object.entries(LISTING_STATUS).map(([k, v]) => (
            <label key={k} className="a-check">
              <input type="radio" name="status" value={k} defaultChecked={(l?.status ?? "available") === k} /> {v}
            </label>
          ))}
        </div>
        <label className="a-check">
          <input type="checkbox" name="published" defaultChecked={l?.published ?? true} /> Show on the website
        </label>
        {isAdmin && brokers && (
          <div className="field">
            <label htmlFor="broker_id">Broker for this listing</label>
            <select id="broker_id" name="broker_id" className="input" defaultValue={l ? l.broker_id ?? "none" : myBrokerId ?? ""} required>
              <option value="" disabled>Choose…</option>
              <option value="none">No broker: enquiries go to the admin queue</option>
              {brokers.map((b) => <option key={b.id} value={b.id}>{b.full_name}</option>)}
            </select>
          </div>
        )}
      </section>

      {state?.error && <p className="error" role="alert">{state.error}</p>}
      {state?.ok && !isNew && <p className="a-ok" role="status">{state.ok}</p>}
      {uploading && <p className="a-ok" role="status">{uploading}</p>}
      {uploadError && <p className="error" role="alert">{uploadError}</p>}
      <button className="btn btn--primary btn--block a-sticky-save" disabled={pending || !!uploading}>
        {pending || uploading ? "Saving…" : isNew ? "Save listing" : "Save changes"}
      </button>
    </form>
  );
}
