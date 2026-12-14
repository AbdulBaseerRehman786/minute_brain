import Link from "next/link";
import { LISTING_STATUS, LISTING_TYPES, PROPERTY_TYPES, formatDate, formatPKR, formatSize, keySummary, photoUrl } from "@/config/listings";
import type { PublicListing } from "@/lib/listings-public";

export function ListingCard({ l }: { l: PublicListing }) {
  const cover = l.photos[0];
  const size = formatSize(l);
  const key = keySummary(l);
  return (
    <Link href={`/listings/${l.id}`} className="listing-card">
      <span className="listing-card__img">
        {cover ? (
          // eslint-disable-next-line @next/next/no-img-element
          <img src={photoUrl(cover.thumb_path)} alt="" loading="lazy" decoding="async" width={600} height={450} />
        ) : (
          <span className="listing-card__noimg">{PROPERTY_TYPES[l.property_type]}</span>
        )}
        <span className="listing-card__tag">{LISTING_TYPES[l.listing_type]}</span>
        {l.status !== "available" && <span className="listing-card__status">{LISTING_STATUS[l.status]}</span>}
      </span>
      <span className="listing-card__body">
        <span className="listing-card__price">{formatPKR(l.price_pkr, l.listing_type === "rent")}</span>
        <span className="listing-card__title">{l.title}</span>
        <span className="listing-card__meta">
          {[PROPERTY_TYPES[l.property_type], size, l.dimensions, l.bedrooms ? `${l.bedrooms} bed` : null, [l.phase_block, l.area].filter(Boolean).join(", ")]
            .filter(Boolean)
            .join(" · ")}
        </span>
        {key && <span className="listing-card__key">{key}</span>}
        <span className="listing-card__updated">Last updated {formatDate(l.updated_at)}</span>
      </span>
    </Link>
  );
}
