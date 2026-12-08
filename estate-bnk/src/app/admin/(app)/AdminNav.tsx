"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

export function AdminNav({ links }: { links: { href: string; label: string }[] }) {
  const path = usePathname();
  return (
    <nav className="a-nav" aria-label="Dashboard">
      <div className="a-wrap a-nav__inner">
        {links.map((l) => {
          const on = l.href === "/admin" ? path === "/admin" || path.startsWith("/admin/leads") : path.startsWith(l.href);
          return (
            <Link key={l.href} href={l.href} className={`a-nav__link ${on ? "is-on" : ""}`} aria-current={on ? "page" : undefined}>
              {l.label}
            </Link>
          );
        })}
      </div>
    </nav>
  );
}
