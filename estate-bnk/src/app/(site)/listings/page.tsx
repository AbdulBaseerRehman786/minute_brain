import type { Metadata } from "next";
import Link from "next/link";
import { ListingCard } from "@/components/ListingCard";
import { getPublicListings } from "@/lib/listings-public";
import { LISTING_AREAS, PROPERTY_CATEGORIES, type PropertyType } from "@/config/listings";
import { whatsappLink } from "@/config/site";

export const metadata: Metadata = {
  title: "Property listings in Karachi: DHA, Clifton & more",
  description: "Plots, houses, apartments and commercial property for sale and rent in DHA Phase 8, DHA, Clifton and across Karachi. Prices updated by our brokers.",
  alternates: { canonical: "/listings" },
};

type Search = { type?: string; property?: string; area?: string };

export default async function ListingsPage({ searchParams }: { searchParams: Promise<Search> }) {
  const f = await searchParams;
  const category = f.property && f.property in PROPERTY_CATEGORIES ? (f.property as PropertyType) : null;
  // Everything matching buy/rent + area; the category tabs then split it up.
  const all = await getPublicListings({ type: f.type, area: f.area }, 300);
  const cats = Object.keys(PROPERTY_CATEGORIES) as PropertyType[];
  const count = (c: PropertyType) => all.filter((l) => l.property_type === c).length;
  const listings = category ? all.filter((l) => l.property_type === category) : all;
  const filtered = !!(f.type || category || f.area);
  const href = (c: PropertyType | null) => {
    const q = new URLSearchParams();
    if (f.type) q.set("type", f.type);
    if (c) q.set("property", c);
    if (f.area) q.set("area", f.area);
    const qs = q.toString();
    return qs ? `/listings?${qs}` : "/listings";
  };
  const PREVIEW = 6;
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
            {category && <input type="hidden" name="property" value={category} />}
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

          <nav className="cat-tabs" aria-label="Property categories">
            <Link href={href(null)} className={`cat-tab ${!category ? "is-on" : ""}`} aria-current={!category ? "page" : undefined}>
              All <span className="cat-tab__n">{all.length}</span>
            </Link>
            {cats.map((c) => (
              <Link key={c} href={href(c)} className={`cat-tab ${category === c ? "is-on" : ""}`} aria-current={category === c ? "page" : undefined}>
                {PROPERTY_CATEGORIES[c]} <span className="cat-tab__n">{count(c)}</span>
              </Link>
            ))}
          </nav>

          {listings.length === 0 ? (
            <div className="empty-state">
              <p className="lead">{filtered ? "No listings match those choices right now." : "New listings are being added. Check back soon."}</p>
              <p className="muted">Tell us what you&apos;re looking for and a broker will let you know when something fits.</p>
              <div className="cta-row">
                <Link href="/find-a-home" className="btn btn--primary">Tell us what you need</Link>
                {wa && <a href={wa} className="btn btn--ghost" target="_blank" rel="noopener noreferrer">WhatsApp us</a>}
              </div>
            </div>
          ) : category ? (
            <>
              <h2 className="cat-heading">{PROPERTY_CATEGORIES[category]}</h2>
              <ul className="listing-grid" role="list">
                {listings.map((l) => (
                  <li key={l.id}><ListingCard l={l} /></li>
                ))}
              </ul>
            </>
          ) : (
            cats
              .filter((c) => count(c) > 0)
              .map((c) => {
                const items = all.filter((l) => l.property_type === c);
                return (
                  <section key={c} className="cat-section" aria-labelledby={`cat-${c}`}>
                    <div className="cat-section__head">
                      <h2 id={`cat-${c}`} className="cat-heading">
                        {PROPERTY_CATEGORIES[c]} <span className="muted">({items.length})</span>
                      </h2>
                      {items.length > PREVIEW && (
                        <Link href={href(c)} className="text-link">See all {items.length} →</Link>
                      )}
                    </div>
                    <ul className="listing-grid" role="list">
                      {items.slice(0, PREVIEW).map((l) => (
                        <li key={l.id}><ListingCard l={l} /></li>
                      ))}
                    </ul>
                  </section>
                );
              })
          )}
        </div>
      </section>
    </>
  );
}
