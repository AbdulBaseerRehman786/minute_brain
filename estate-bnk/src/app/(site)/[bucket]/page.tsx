import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";
import { buckets, getBucket } from "@/config/buckets";
import { LeadForm } from "@/components/LeadForm";
import { Icon } from "@/components/Icon";
import { isPlaceholder, site, whatsappLink } from "@/config/site";

type Params = { bucket: string };

export function generateStaticParams(): Params[] {
  return buckets.map((b) => ({ bucket: b.slug }));
}

export const dynamicParams = false;

export async function generateMetadata({ params }: { params: Promise<Params> }): Promise<Metadata> {
  const b = getBucket((await params).bucket);
  if (!b) return {};
  return {
    title: b.title,
    description: `${b.page.headline} ${b.page.intro}`.slice(0, 160),
    alternates: { canonical: `/${b.slug}` },
    openGraph: { title: `${b.title} | Estate BNK`, description: b.cardText, url: `/${b.slug}` },
  };
}

export default async function BucketPage({ params }: { params: Promise<Params> }) {
  const b = getBucket((await params).bucket);
  if (!b) notFound();
  const wa = whatsappLink(b.whatsappMessage);

  return (
    <>
      <section className="bucket-hero">
        <div className="container">
          <p className="eyebrow">
            <span className="bucket-hero__icon"><Icon name={b.icon} size={18} /></span> {b.title}
          </p>
          <h1 className="page-title">{b.page.headline}</h1>
          <p className="lead muted">{b.page.intro}</p>
        </div>
      </section>

      <section className="section section--tight">
        <div className="container bucket-layout">
          <div className="bucket-form" id="start">
            <LeadForm
              bucketSlug={b.slug}
              bucketTitle={b.title}
              title={b.page.formTitle}
              questions={b.questions}
              askCountry={b.askCountry}
              responsePromise={site.responsePromise}
              responsePromiseIsPlaceholder={isPlaceholder(site.responsePromise)}
            />
            {wa && (
              <p className="small muted center">
                Prefer to talk?{" "}
                <a href={wa} target="_blank" rel="noopener noreferrer" className="text-link">
                  Message us on WhatsApp
                </a>
              </p>
            )}
          </div>

          <ul className="points" role="list">
            {b.page.points.map((p) => (
              <li key={p.title} className="point">
                <h2 className="point__title">{p.title}</h2>
                <p className="muted">{p.text}</p>
              </li>
            ))}
          </ul>
        </div>
      </section>

      <section className="section section--tight">
        <div className="container">
          <h2 className="small-title">Something else?</h2>
          <ul className="other-buckets" role="list">
            {buckets
              .filter((o) => o.slug !== b.slug)
              .map((o) => (
                <li key={o.slug}>
                  <Link href={`/${o.slug}`} className="other-bucket">
                    <Icon name={o.icon} size={20} /> {o.title}
                  </Link>
                </li>
              ))}
          </ul>
        </div>
      </section>
    </>
  );
}
