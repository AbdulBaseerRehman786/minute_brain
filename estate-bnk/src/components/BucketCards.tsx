import Link from "next/link";
import { buckets } from "@/config/buckets";
import { Icon } from "./Icon";

export function BucketCards() {
  return (
    <ul className="buckets" role="list">
      {buckets.map((b, i) => (
        <li key={b.slug} style={{ "--i": i } as React.CSSProperties}>
          <Link href={`/${b.slug}`} className="bucket-card">
            <span className="bucket-card__icon">
              <Icon name={b.icon} size={28} />
            </span>
            <span className="bucket-card__title">{b.title}</span>
            <span className="bucket-card__text">{b.cardText}</span>
            <span className="bucket-card__go" aria-hidden="true">
              <Icon name="arrow" size={20} />
            </span>
          </Link>
        </li>
      ))}
    </ul>
  );
}
