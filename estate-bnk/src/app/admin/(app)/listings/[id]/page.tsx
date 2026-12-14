import Link from "next/link";
import { notFound } from "next/navigation";
import { requireUser } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { LISTING_STATUS, formatDate, formatPKR, photoUrl, type Listing, type ListingPhoto } from "@/config/listings";
import { confirmListing } from "../../../listing-actions";
import { DeleteListingButton } from "../DeleteListingButton";
import { ListingEditor } from "../ListingEditor";
import { PhotoManager } from "../PhotoManager";

export const metadata = { title: "Listing" };

export default async function EditListing({
  params,
  searchParams,
}: {
  params: Promise<{ id: string }>;
  searchParams: Promise<{ saved?: string }>;
}) {
  const me = await requireUser();
  const { id } = await params;
  const { saved } = await searchParams;
  if (!/^[0-9a-f-]{36}$/i.test(id)) notFound();
  const db = await supabaseServer();
  const [{ data: listing }, { data: photos }, { data: brokers }, { data: priv }] = await Promise.all([
    db.from("listings").select("*, brokers(full_name)").eq("id", id).maybeSingle(),
    db.from("listing_photos").select("*").eq("listing_id", id).order("sort"),
    me.isAdmin ? db.from("brokers").select("id, full_name").order("full_name") : Promise.resolve({ data: null }),
    db.from("listing_private").select("plot_no").eq("listing_id", id).maybeSingle(),
  ]);
  const plotNo = (priv?.plot_no as string | null | undefined) ?? null;
  if (!listing) notFound();
  const l = listing as Listing & { brokers: { full_name: string } | null };
  const canEdit = me.isAdmin || l.broker_id === me.brokerId;

  if (!canEdit) {
    // Another broker's listing: view only.
    const cover = (photos as ListingPhoto[] | null)?.[0];
    return (
      <>
        <p className="small"><Link href="/admin/listings?show=all" className="text-link">← Listings</Link></p>
        <h1 className="a-h1">{l.title}</h1>
        {/* eslint-disable-next-line @next/next/no-img-element */}
        {cover && <img src={photoUrl(cover.path)} alt="" className="a-cover" />}
        <p>{formatPKR(l.price_pkr, l.listing_type === "rent")} · {LISTING_STATUS[l.status]} · updated {formatDate(l.updated_at)}</p>
        {plotNo && <p><strong>Plot no. {plotNo}</strong> <span className="small muted">(team only)</span></p>}
        <p className="muted">Listed by {l.brokers?.full_name ?? (l.broker_id ? "another broker" : "the office (admin queue)")}. Only they or an admin can edit it.</p>
        {l.published && <Link href={`/listings/${l.id}`} className="btn btn--ghost btn--sm">View on website</Link>}
      </>
    );
  }

  return (
    <>
      <p className="small"><Link href="/admin/listings" className="text-link">← Listings</Link></p>
      <div className="a-leadhead a-spread">
        <h1 className="a-h1">Edit listing</h1>
        {l.published && (
          <Link href={`/listings/${l.id}`} className="btn btn--ghost btn--sm" target="_blank">View on website ↗</Link>
        )}
      </div>
      {saved && <p className="a-ok" role="status">Listing saved{l.published ? " and live on the website" : ""}.</p>}
      <div className="a-row">
        <p className="small muted">Last updated {formatDate(l.updated_at)}</p>
        <form action={confirmListing.bind(null, l.id)}>
          <button className="link-btn">Mark as still accurate</button>
        </form>
      </div>

      <PhotoManager listingId={l.id} photos={(photos ?? []) as ListingPhoto[]} />
      <ListingEditor listing={l} plotNo={plotNo} isAdmin={me.isAdmin} brokers={brokers ?? undefined} myBrokerId={me.brokerId} />

      <section className="a-card a-stack">
        <h2 className="a-h2">Delete listing</h2>
        <p className="small muted">If it&apos;s sold or rented, prefer setting the status to &ldquo;Sold / rented&rdquo;. That keeps the record. Deleting removes it and its photos for good.</p>
        <DeleteListingButton id={l.id} />
      </section>
    </>
  );
}
