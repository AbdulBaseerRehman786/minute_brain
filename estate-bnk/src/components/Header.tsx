import Link from "next/link";
import { LogoMark, Wordmark } from "./Logo";

export function Header() {
  return (
    <header className="site-header">
      <div className="container site-header__inner">
        <Link href="/" className="brand" aria-label="Estate BNK home">
          <LogoMark size={30} title="" />
          <Wordmark />
        </Link>
        <nav aria-label="Main" className="main-nav">
          <Link href="/listings" className="nav-link">
            Listings
          </Link>
          <Link href="/#buckets" className="nav-link nav-link--wide">
            How can we help?
          </Link>
        </nav>
      </div>
    </header>
  );
}
