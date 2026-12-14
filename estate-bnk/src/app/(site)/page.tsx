import Link from "next/link";
import { BucketCards } from "@/components/BucketCards";
import { ListingCard } from "@/components/ListingCard";
import { getPublicListings } from "@/lib/listings-public";
import { LogoMark } from "@/components/Logo";
import { Detail } from "@/components/Placeholder";
import { Icon } from "@/components/Icon";
import { Greeting } from "@/components/Greeting";
import { site, isPlaceholder, whatsappLink } from "@/config/site";

function jsonLd() {
  const data: Record<string, unknown> = {
    "@context": "https://schema.org",
    "@type": "RealEstateAgent",
    name: site.name,
    slogan: site.bnk,
    url: site.url,
    logo: `${site.url}/brand/estate-bnk-mark.svg`,
    areaServed: [...site.focusAreas, ...site.otherAreas.slice(0, -1)].map((a) => ({
      "@type": "Place",
      name: `${a}, Karachi`,
    })),
  };
  // Only include contact details once they're real.
  if (!isPlaceholder(site.phone)) data.telephone = site.phone;
  if (!isPlaceholder(site.email)) data.email = site.email;
  if (!isPlaceholder(site.address))
    data.address = { "@type": "PostalAddress", streetAddress: site.address, addressLocality: "Karachi", addressCountry: "PK" };
  return data;
}

// Re-check for new listings at most once a minute (and immediately when a broker saves one).
export const revalidate = 60;

export default async function Home() {
  const latest = await getPublicListings({}, 3);
  const wa = whatsappLink("Hi Estate BNK, I'd like some help with a property.");
  return (
    <>
      <script type="application/ld+json" dangerouslySetInnerHTML={{ __html: JSON.stringify(jsonLd()) }} />

      <Greeting />
      <section className="hero hero--banner">
        <div className="banner">
          <div className="banner__media">
            <picture>
              <source
                type="image/avif"
                srcSet="/brand/office-dusk-480.avif 480w, /brand/office-dusk-720.avif 720w, /brand/office-dusk-864.avif 864w"
                sizes="(min-width: 700px) 50vh, 100vw"
              />
              <source
                type="image/webp"
                srcSet="/brand/office-dusk-480.webp 480w, /brand/office-dusk-720.webp 720w, /brand/office-dusk-864.webp 864w"
                sizes="(min-width: 700px) 50vh, 100vw"
              />
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img
                src="/brand/office-dusk.jpg"
                alt="The Estate BNK office at dusk: a five-storey glass building with its lit entrance and arched ground-floor windows, Karachi"
                width={864}
                height={1151}
                fetchPriority="high"
                loading="eager"
                decoding="async"
              />
            </picture>
          </div>
        </div>
        <div className="container hero__inner">
          <div className="hero__mark">
            <LogoMark size={132} animate />
            <p className="greet-text" aria-hidden="true">Welcome</p>
          </div>
          <p className="eyebrow hero__bnk">{site.bnk}</p>
          <h1 className="hero__title">
            Karachi real estate, with {site.yearsExperience}&nbsp;years of experience behind every deal.
          </h1>
          <div className="cta-row hero__cta">
            <a href="#buckets" className="btn btn--primary">
              How can we help? <Icon name="arrow" size={18} />
            </a>
            <Link href="/listings" className="btn btn--ghost">See listings</Link>
          </div>
          <p className="lead muted">Specialists in DHA Phase&nbsp;8, DHA and Clifton.</p>
        </div>
      </section>

      <section id="buckets" className="section section--tight" aria-labelledby="buckets-title">
        <div className="container">
          <h2 id="buckets-title" className="section-title">
            What brings you here?
          </h2>
          <BucketCards />
        </div>
      </section>

      <section className="section section--cta cta-band" aria-labelledby="cta-title">
        <div className="container">
          <div className="cta-band__inner">
            <h2 id="cta-title" className="section-title">
              Thinking of selling? Start with a free valuation request.
            </h2>
            <div className="cta-row">
              <Link href="/sell-or-rent-out" className="btn btn--primary">
                Request a free valuation <Icon name="arrow" size={18} />
              </Link>
              {wa && (
                <a href={wa} className="btn btn--ghost" target="_blank" rel="noopener noreferrer">
                  <Icon name="whatsapp" size={18} /> WhatsApp us
                </a>
              )}
            </div>
          </div>
        </div>
      </section>

      <section className="section section--cta" aria-labelledby="informed-title">
        <div className="container">
          <div className="informed">
            <div>
              <p className="eyebrow">Taxes &amp; fees</p>
              <h2 id="informed-title" className="section-title">Be more informed</h2>
              <p className="muted">
                Capital gains tax, advance tax, stamp duty and society fees: what you pay when you buy or sell in
                Karachi, with the latest official rates.
              </p>
            </div>
            <Link href="/taxes-and-fees" className="btn btn--primary">
              See all taxes &amp; fees <Icon name="arrow" size={18} />
            </Link>
          </div>
        </div>
      </section>

      {latest.length > 0 && (
        <section className="section" aria-labelledby="latest-title">
          <div className="container">
            <p className="eyebrow">Listings</p>
            <div className="section-head">
              <h2 id="latest-title" className="section-title">Latest properties</h2>
              <Link href="/listings" className="text-link">See all →</Link>
            </div>
            <ul className="listing-grid" role="list">
              {latest.map((l) => (
                <li key={l.id}><ListingCard l={l} /></li>
              ))}
            </ul>
          </div>
        </section>
      )}

      <section className="section" aria-labelledby="why-title">
        <div className="container">
          <p className="eyebrow">Why Estate BNK</p>
          <h2 id="why-title" className="section-title">
            Experience you can check, not just claims.
          </h2>
          <div className="facts">
            <div className="fact">
              <span className="fact__num">{site.yearsExperience}</span>
              <span className="fact__label">years in Karachi real estate</span>
            </div>
            <div className="fact">
              <span className="fact__num">{site.brokerCount}</span>
              <span className="fact__label">brokers, each with a specialty</span>
            </div>
            <div className="fact">
              <span className="fact__num fact__num--text">DHA Phase 8</span>
              <span className="fact__label">our specialist area, alongside DHA and Clifton</span>
            </div>
          </div>
          <p className="muted founder">
            Estate BNK is led by <Detail value={site.founderName} />, who has worked in Karachi real estate for{" "}
            {site.yearsExperience} years.
          </p>
        </div>
      </section>

      <section className="section" aria-labelledby="areas-title">
        <div className="container">
          <p className="eyebrow">Where we work</p>
          <h2 id="areas-title" className="section-title">
            Areas we cover
          </h2>
          <ul className="chips" role="list">
            {site.focusAreas.map((a) => (
              <li key={a} className="chip chip--focus">{a}</li>
            ))}
            {site.otherAreas.map((a) => (
              <li key={a} className="chip">{a}</li>
            ))}
          </ul>
        </div>
      </section>

      <section className="section" aria-labelledby="proof-title">
        <div className="container">
          <p className="eyebrow">Clients</p>
          <h2 id="proof-title" className="section-title">
            What our clients say
          </h2>
          <div className="testimonials">
            {[1, 2].map((n) => (
              <figure key={n} className="testimonial">
                <blockquote>
                  <span className="placeholder">[PLACEHOLDER: real client testimonial #{n}, with permission]</span>
                </blockquote>
                <figcaption className="muted small">
                  <span className="placeholder">[PLACEHOLDER: client name or initials, area]</span>
                </figcaption>
              </figure>
            ))}
          </div>
        </div>
      </section>
    </>
  );
}
