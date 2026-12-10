import { BucketCards } from "@/components/BucketCards";
import { LogoMark, Wordmark } from "@/components/Logo";
import { Greeting } from "@/components/Greeting";
import { HomeSections } from "@/components/HomeSections";
import { site, isPlaceholder } from "@/config/site";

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

export default function Home() {
  return (
    <>
      <script type="application/ld+json" dangerouslySetInnerHTML={{ __html: JSON.stringify(jsonLd()) }} />

      <Greeting />
      <section className="hero">
        <div className="container hero__inner">
          <div className="hero__mark">
            <LogoMark size={132} animate />
            <p className="greet-text" aria-hidden="true">Welcome</p>
          </div>
          <Wordmark className="hero__wordmark" />
          <p className="eyebrow hero__bnk">{site.bnk}</p>
          <h1 className="hero__title">
            Karachi real estate, with {site.yearsExperience}&nbsp;years of experience behind every deal.
          </h1>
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

      <HomeSections />
    </>
  );
}
