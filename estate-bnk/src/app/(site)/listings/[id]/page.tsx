import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";
import { getPublicListing } from "@/lib/listings-public";
import { LISTING_STATUS, LISTING_TYPES, PROPERTY_TYPES, formatDate, formatPKR, formatSize, photoUrl } from "@/config/listings";
import { site, whatsappLink } from "@/config/site";
import { Icon } from "@/components/Icon";
import { ListingEnquiry } from "./ListingEnquiry";

type Params = { id: string };

export async function generateMetadata({ params }: { params: Promise<Params> }): Promise<Metadata> {
  const l = await getPublicListing((await params).id);
  if (!l) return {};
  const price = formatPKR(l.price_pkr, l.listing_type === "rent");
  const desc = `${PROPERTY_TYPES[l.property_type]} ${LISTING_TYPES[l.listing_type].toLowerCase()} in ${l.area}, Karachi. ${price}. ${formatSize(l) ?? ""}`.trim();
  return {
    title: `${l.title}: ${price}`,
    description: desc,
    alternates: { canonical: `/listings/${l.id}` },
    openGraph: {
      title: `${l.title} · ${price}`,
      description: desc,
      url: `/listings/${l.id}`,
      images: l.photos[0] ? [{ url: photoUrl(l.photos[0].path) }] : undefined,
    },
  };
}

export default async function ListingPage({ params }: { params: Promise<Params> }) {
  const l = await getPublicListing((await params).id);
  if (!l) notFound();
  const rent = l.listing_type === "rent";
  const size = formatSize(l);
  const wa = whatsappLink(`Hi Estate BNK, I'm interested in this property: ${l.title} (${site.url}/listings/${l.id})`);

  const facts: [string, string | null][] = [
    ["Type", PROPERTY_TYPES[l.property_type]],
    ["Area", l.area],
    ["Phase / block", l.phase_block],
    ["Size", size],
    ["Dimensions", l.dimensions],
    ["Facing", l.facing],
    ["Location", l.features?.length ? l.features.join(", ") : null],
    ["Road width", l.road_width],
    ["Paperwork", l.paperwork],
    ["Bedrooms", l.bedrooms ? String(l.bedrooms) : null],
    ["Bathrooms", l.bathrooms ? String(l.bathrooms) : null],
    ["Status", LISTING_STATUS[l.status]],
  ];

  const jsonLd = {
    "@context": "https://schema.org",
    "@type": "RealEstateListing",
    name: l.title,
    url: `${site.url}/listings/${l.id}`,
    datePosted: l.created_at,
    dateModified: l.updated_at,
    image: l.photos.map((p) => photoUrl(p.path)),
    ...(l.price_pkr ? { offers: { "@type": "Offer", price: l.price_pkr, priceCurrency: "PKR" } } : {}),
  };

  return (
    <>
      <script type="application/ld+json" dangerouslySetInnerHTML={{ __html: JSON.stringify(jsonLd) }} />
      <section className="listing-page">
        <div className="container">
          <p className="small"><Link href="/listings" className="text-link">← All listings</Link></p>

          {l.photos.length > 0 && (
            <div className="gallery" role="region" aria-label="Photos (swipe for more)" tabIndex={0}>
              {l.photos.map((p, i) => (
                // eslint-disable-next-line @next/next/no-img-element
                <img
                  key={p.id}
                  src={photoUrl(p.path)}
                  alt={`${l.title}: photo ${i + 1} of ${l.photos.length}`}
                  loading={i === 0 ? "eager" : "lazy"}
                  decoding="async"
                  width={1600}
                  height={1200}
                />
              ))}
            </div>
          )}
          {l.photos.length > 1 && <p className="small muted">{l.photos.length} photos, swipe to see more</p>}

          <div className="listing-layout">
            <div>
              <p className="eyebrow">{LISTING_TYPES[l.listing_type]}{l.status !== "available" && ` · ${LISTING_STATUS[l.status]}`}</p>
              <h1 className="page-title">{l.title}</h1>
              <p className="listing-price">{formatPKR(l.price_pkr, rent)}</p>
              <p className="small muted">Last updated {formatDate(l.updated_at)}</p>

              <dl className="facts-list">
                {facts.filter(([, v]) => v).map(([k, v]) => (
                  <div key={k}><dt>{k}</dt><dd>{v}</dd></div>
                ))}
              </dl>

              {l.description && <div className="listing-desc">{l.description}</div>}
            </div>

            <div className="listing-side">
              {l.status === "sold" ? (
                <div className="form-card">
                  <h2 className="form-q">This property is no longer available.</h2>
                  <p className="muted">Tell us what you&apos;re looking for and we&apos;ll find similar options.</p>
                  <Link href="/find-a-home" className="btn btn--primary btn--block">Find something similar</Link>
                </div>
              ) : (
                <ListingEnquiry
                  listingId={l.id}
                  listingTitle={l.title}
                  intent={rent ? "Rent" : "Buy"}
                  propertyType={{ plot: "Plot", house: "House", apartment: "Apartment", commercial: "Commercial", industrial: "Industrial / factory" }[l.property_type]}
                  area={l.area}
                />
              )}
              {wa && (
                <a href={wa} className="btn btn--ghost btn--block" target="_blank" rel="noopener noreferrer">
                  <Icon name="whatsapp" size={18} /> Ask on WhatsApp
                </a>
              )}
            </div>
          </div>
        </div>
      </section>
    </>
  );
}
