import Link from "next/link";
import { buckets } from "@/config/buckets";
import { site } from "@/config/site";
import { Detail } from "./Placeholder";
import { LogoMark, Wordmark } from "./Logo";

export function Footer() {
  return (
    <footer className="site-footer">
      <div className="container footer-grid">
        <div>
          <div className="brand">
            <LogoMark size={28} title="" />
            <Wordmark />
          </div>
          <p className="muted small">{site.bnk}</p>
          <p className="muted small">Real estate brokerage, Karachi.</p>
        </div>
        <nav aria-label="Services">
          <h2 className="footer-heading">Services</h2>
          <ul className="footer-list">
            <li><Link href="/listings">Property listings</Link></li>
            <li><Link href="/taxes-and-fees">Taxes &amp; fees</Link></li>
            {buckets.map((b) => (
              <li key={b.slug}>
                <Link href={`/${b.slug}`}>{b.title}</Link>
              </li>
            ))}
          </ul>
        </nav>
        <div>
          <h2 className="footer-heading">Contact</h2>
          <ul className="footer-list">
            <li><Detail value={site.address} /></li>
            <li><Detail value={site.phone} /></li>
            <li><Detail value={site.email} /></li>
            <li><Detail value={site.officeHours} /></li>
          </ul>
        </div>
      </div>
      <div className="container">
        <p className="muted small footer-legal">© {new Date().getFullYear()} Estate BNK. All rights reserved.</p>
      </div>
    </footer>
  );
}
