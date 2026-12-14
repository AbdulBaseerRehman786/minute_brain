import Link from "next/link";
import { requireUser } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { LISTING_STATUS, LISTING_TYPES, formatDate, formatPKR, photoUrl, type Listing, type ListingPhoto } from "@/config/listings";
import { confirmListing } from "../../listing-actions";

export const metadata = { title: "Listings" };

type Row = Listing & {
  photos: Pick<ListingPhoto, "thumb_path" | "sort">[];
  brokers: { full_name: string } | null;
  private: { plot_no: string | null } | null;
};

export default async function AdminListings({ searchParams }: { searchParams: Promise<{ show?: string }> }) {
  const me = await requireUser();
  const sp = await searchParams;
  const showAll = sp.show === "all" || (me.isAdmin && sp.show !== "mine") || !me.brokerId;
  const db = await supabaseServer();

  let q = db
    .from("listings")
    .select("*, photos:listing_photos(thumb_path, sort), brokers(full_name), private:listing_private(plot_no)")
    .order("updated_at", { ascending: true })
    .limit(300);
  if (!showAll && me.brokerId) q = q.eq("broker_id", me.brokerId);
  const [{ data }, { data: staleSetting }] = await Promise.all([
    q,
    db.from("settings").select("value").eq("key", "listing_stale_days").maybeSingle(),
  ]);
  const staleDays = Number(staleSetting?.value ?? 30);
  const cutoff = Date.now() - staleDays * 86400000;
  const rows = (data ?? []) as Row[];
  const isStale = (l: Row) => l.status !== "sold" && new Date(l.updated_at).getTime() < cutoff;
  // Stale ones first, then most recently updated.
  rows.sort((a, b) => Number(isStale(b)) - Number(isStale(a)) || b.updated_at.localeCompare(a.updated_at));
  const staleMine = rows.filter((l) => isStale(l) && l.broker_id === me.brokerId).length;

  return (
    <>
      <div className="a-leadhead a-spread">
        <h1 className="a-h1">{showAll ? "All listings" : "My listings"}</h1>
        <Link href="/admin/listings/new" className="btn btn--primary btn--sm">+ Add listing</Link>
      </div>

      {me.brokerId && (
        <nav className="a-tabs" aria-label="Which listings">
          <Link href="/admin/listings?show=mine" className={`a-tab ${!showAll ? "is-on" : ""}`}>Mine</Link>
          <Link href="/admin/listings?show=all" className={`a-tab ${showAll ? "is-on" : ""}`}>Everyone&apos;s</Link>
        </nav>
      )}

      {staleMine > 0 && (
        <p className="a-card a-warnbox" role="status">
          <strong>{staleMine} of your listings {staleMine === 1 ? "hasn't" : "haven't"} been updated in {staleDays} days.</strong>{" "}
          Check the price and status, then tap &ldquo;Still accurate&rdquo; or edit it.
        </p>
      )}

      {rows.length === 0 ? (
        <p className="muted a-empty">No listings yet. Tap &ldquo;Add listing&rdquo; to add the first one.</p>
      ) : (
        <ul className="a-leads" role="list">
          {rows.map((l) => {
            const cover = [...l.photos].sort((a, b) => a.sort - b.sort)[0];
            const mine = me.isAdmin || l.broker_id === me.brokerId;
            const stale = isStale(l);
            return (
              <li key={l.id} className="a-listing">
                <Link href={`/admin/listings/${l.id}`} className="a-listing__link">
                  <span className="a-listing__img">
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    {cover ? <img src={photoUrl(cover.thumb_path)} alt="" loading="lazy" /> : <span>No photo</span>}
                  </span>
                  <span className="a-listing__body">
                    <strong>{l.title}</strong>
                    {l.private?.plot_no && <span className="small">Plot no. {l.private.plot_no}</span>}
                    <span className="small">{formatPKR(l.price_pkr, l.listing_type === "rent")} · {LISTING_TYPES[l.listing_type]}</span>
                    <span className="small muted">
                      {LISTING_STATUS[l.status]}
                      {!l.published && " · hidden"}
                      {showAll && (l.brokers ? ` · ${l.brokers.full_name}` : !l.broker_id ? " · Admin queue" : "")}
                      {" · updated "}{formatDate(l.updated_at)}
                    </span>
                    {stale && <span className="a-badge a-badge--warn a-badge--inline">Needs updating</span>}
                  </span>
                </Link>
                {stale && mine && (
                  <form action={confirmListing.bind(null, l.id)}>
                    <button className="btn btn--ghost btn--sm">Still accurate</button>
                  </form>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </>
  );
}
