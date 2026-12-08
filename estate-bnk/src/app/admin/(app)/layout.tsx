import Link from "next/link";
import { requireUser } from "@/lib/auth";
import { LogoMark } from "@/components/Logo";
import { logout } from "../actions";
import { AdminNav } from "./AdminNav";

export const dynamic = "force-dynamic";

export default async function AppLayout({ children }: { children: React.ReactNode }) {
  const me = await requireUser();
  const links = [
    { href: "/admin", label: "Leads" },
    { href: "/admin/listings", label: "Listings" },
    ...(me.isAdmin
      ? [
          { href: "/admin/stats", label: "Stats" },
          { href: "/admin/team", label: "Team" },
          { href: "/admin/settings", label: "Settings" },
        ]
      : [{ href: "/admin/account", label: "Account" }]),
  ];
  return (
    <>
      <header className="a-top">
        <div className="a-wrap a-top__inner">
          <Link href="/admin" className="brand" aria-label="Dashboard home">
            <LogoMark size={26} title="" />
            <span className="a-top__name">{me.name}</span>
            <span className={`a-role a-role--${me.role}`}>{me.isAdmin ? "Admin" : "Broker"}</span>
          </Link>
          <form action={logout}>
            <button className="link-btn a-logout">Log out</button>
          </form>
        </div>
        <AdminNav links={links} />
      </header>
      <main id="main" className="a-wrap a-main">
        {children}
      </main>
    </>
  );
}
