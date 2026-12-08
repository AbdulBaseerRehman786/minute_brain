import type { Metadata } from "next";
import Link from "next/link";
import { ListingCard } from "@/components/ListingCard";
import { getPublicListings } from "@/lib/listings-public";
import { LISTING_AREAS, PROPERTY_TYPES } from "@/config/listings";
import { whatsappLink } from "@/config/site";

export const metadata: Metadata = {
  title: "Property listings in Karachi: DHA, Clifton & more",
  description: "Plots, houses, apartments and commercial property for sale and rent in DHA Phase 8, DHA, Clifton and across Karachi. Prices updated by our brokers.",
  alternates: { canonical: "/listings" },
};

type Search = { type?: string; property?: string; area?: string };

export default async function ListingsPage({ searchParams }: { searchParams: Promise<Search> }) {
  const f = await searchParams;
  const listings = await getPublicListings(f);
  const filtered = !!(f.type || f.property || f.area);
  const wa = whatsappLink("Hi Estate BNK, I'm looking for a property. Can you help?");

  return (
    <>
      <section className="bucket-hero">
        <div className="container">
          <p className="eyebrow">Listings</p>
          <h1 className="page-title">Properties for sale and rent</h1>
          <p className="lead muted">Every price shows when our broker last checked it.</p>
        </div>
      </section>

      <section className="section section--tight">
        <div className="container">
          <form className="filters" action="/listings">
            <div className="filters__field">
              <label htmlFor="f-type">Buy or rent</label>
              <select id="f-type" name="type" className="input" defaultValue={f.type ?? ""}>
                <option value="">Any</option>
                <option value="sale">For sale</option>
                <option value="rent">For rent</option>
              </select>
            </div>
            <div className="filters__field">
              <label htmlFor="f-prop">Property type</label>
              <select id="f-prop" name="property" className="input" defaultValue={f.property ?? ""}>
                <option value="">Any</option>
                {Object.entries(PROPERTY_TYPES).map(([k, v]) => (
                  <option key={k} value={k}>{v}</option>
                ))}
              </select>
            </div>
            <div className="filters__field">
              <label htmlFor="f-area">Area</label>
              <select id="f-area" name="area" className="input" defaultValue={f.area ?? ""}>
                <option value="">Any</option>
                {LISTING_AREAS.map((a) => (
                  <option key={a}>{a}</option>
                ))}
              </select>
            </div>
            <button className="btn btn--primary">Show</button>
            {filtered && <Link href="/listings" className="link-btn">Clear</Link>}
          </form>

          {listings.length === 0 ? (
            <div className="empty-state">
              <p className="lead">{filtered ? "No listings match those choices right now." : "New listings are being added. Check back soon."}</p>
              <p className="muted">Tell us what you&apos;re looking for and a broker will let you know when something fits.</p>
              <div className="cta-row">
                <Link href="/find-a-home" className="btn btn--primary">Tell us what you need</Link>
                {wa && <a href={wa} className="btn btn--ghost" target="_blank" rel="noopener noreferrer">WhatsApp us</a>}
              </div>
            </div>
          ) : (
            <ul className="listing-grid" role="list">
              {listings.map((l) => (
                <li key={l.id}><ListingCard l={l} /></li>
              ))}
            </ul>
          )}
        </div>
      </section>
    </>
  );
}
