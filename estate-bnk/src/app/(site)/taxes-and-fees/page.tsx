import type { Metadata } from "next";
import Link from "next/link";
import { FeeCalculator } from "@/components/FeeCalculator";
import { Icon } from "@/components/Icon";
import { buyerTax, sellerTax, pct, lastChecked, ratesFrom, sources } from "@/config/fees";
import { whatsappLink } from "@/config/site";

export const metadata: Metadata = {
  title: "Property taxes and fees in Karachi (2026-27)",
  description:
    "What buyers and sellers pay on property in Karachi: advance tax (236K and 236C), capital gains tax, stamp duty, society transfer fees and the overseas Pakistani filer rate. From FBR's official 2026-27 rates.",
  alternates: { canonical: "/taxes-and-fees" },
};

const [b1, b2, b3] = buyerTax.nonAtl;

export default function TaxesAndFeesPage() {
  const wa = whatsappLink("Hi Estate BNK, I have a question about the taxes and fees on a property.");
  return (
    <>
      <section className="bucket-hero">
        <div className="container">
          <p className="eyebrow">Be more informed</p>
          <h1 className="page-title">Property taxes and fees in Karachi</h1>
          <p className="lead muted">
            What you pay when you buy or sell, in plain language. Federal tax rates are taken from FBR&apos;s own
            documents for {ratesFrom}. Last checked {lastChecked}.
          </p>
          <nav className="chip-row" aria-label="On this page">
            <a href="#buying" className="chip">Buying</a>
            <a href="#selling" className="chip">Selling</a>
            <a href="#overseas" className="chip">Overseas Pakistanis</a>
            <a href="#calculator" className="chip">Calculator</a>
          </nav>
        </div>
      </section>

      <section className="section section--tight">
        <div className="container fees">
          <div className="fees-note">
            <strong>First, check if you&apos;re a filer.</strong> Most of these taxes are much lower if your name is on
            FBR&apos;s <strong>Active Taxpayer List (ATL)</strong>, meaning you&apos;ve filed your income tax return.
            You can check your status on FBR&apos;s website or by SMS: send ATL, a space and your CNIC number (no
            dashes) to 9966.
          </div>

          <h2 id="buying" className="fees-h">If you&apos;re buying</h2>

          <article className="fee">
            <h3>Advance tax on purchase <span className="fee__law">Section 236K</span></h3>
            <p className="muted">
              Paid by the buyer when the property is transferred, on its fair market value (FBR&apos;s valuation).
            </p>
            <table className="fee-table">
              <thead>
                <tr><th scope="col">Your status</th><th scope="col">Rate</th></tr>
              </thead>
              <tbody>
                <tr><td>On the ATL (filer)</td><td><strong>{pct(buyerTax.atl)}</strong></td></tr>
                <tr><td>Not on the ATL, value up to Rs 5 crore</td><td>{pct(b1.rate)}</td></tr>
                <tr><td>Not on the ATL, Rs 5 – 10 crore</td><td>{pct(b2.rate)}</td></tr>
                <tr><td>Not on the ATL, above Rs 10 crore</td><td>{pct(b3.rate)}</td></tr>
              </tbody>
            </table>
          </article>

          <article className="fee">
            <h3>Stamp duty and registration <span className="fee__law">Government of Sindh</span></h3>
            <p className="muted">
              Paid when the sale deed is registered. The amount depends on the property&apos;s official value, so
              we&apos;ll confirm the exact figure for your property before you commit.
            </p>
          </article>

          <article className="fee">
            <h3>Society transfer fee <span className="fee__law">DHA, Bahria Town and others</span></h3>
            <p className="muted">
              Each housing society charges its own fee to transfer a property into your name. It varies by society
              and property size. Your broker will tell you the current amount.
            </p>
          </article>

          <h2 id="selling" className="fees-h">If you&apos;re selling</h2>

          <article className="fee">
            <h3>Advance tax on sale <span className="fee__law">Section 236C</span></h3>
            <p className="muted">Paid by the seller on the sale price when the property is transferred.</p>
            <table className="fee-table">
              <thead>
                <tr><th scope="col">Your status</th><th scope="col">Rate</th></tr>
              </thead>
              <tbody>
                <tr><td>On the ATL (filer)</td><td><strong>{pct(sellerTax.atl)}</strong></td></tr>
                <tr><td>Not on the ATL</td><td>{pct(sellerTax.nonAtl)}</td></tr>
              </tbody>
            </table>
          </article>

          <article className="fee">
            <h3>Capital gains tax <span className="fee__law">Section 37</span></h3>
            <p className="muted">Tax on your profit (sale price minus what you paid). It depends on when you bought:</p>
            <ul className="fee-list">
              <li>
                <strong>Bought on or after 1 July 2024:</strong> 15% of the gain if you&apos;re on the ATL, whatever
                how long you&apos;ve owned it. If you&apos;re not on the ATL, normal income tax rates apply, at least
                15%.
              </li>
              <li>
                <strong>Bought on or before 30 June 2024:</strong> from 15% down to 0%, depending on how long
                you&apos;ve held it. Open plots reach 0% after six years, and built property after four years.
              </li>
              <li>
                <strong>Inherited property:</strong> since July 2026, its cost for this tax is its fair market value
                when it passed to you.
              </li>
            </ul>
          </article>

          <article className="fee">
            <h3>Society dues and NOC</h3>
            <p className="muted">
              Before a transfer, the society usually needs any outstanding dues cleared and issues a no-objection
              certificate (NOC). Your broker will check this early so it doesn&apos;t hold up the sale.
            </p>
          </article>

          <h2 id="overseas" className="fees-h">Overseas Pakistanis</h2>
          <article className="fee">
            <h3>You can pay the filer rate even if you don&apos;t file</h3>
            <p className="muted">
              If you hold a NICOP or POC and you&apos;re non-resident (in Pakistan for less than 183 days in the tax
              year), FBR charges you the filer rate on advance tax when buying ({pct(buyerTax.atl)}) or selling (
              {pct(sellerTax.atl)}), even if you aren&apos;t on the ATL. The office or society registering the transfer
              records your NICOP or POC on FBR&apos;s portal.
            </p>
          </article>

          <h2 className="fees-h">What changed in July 2026</h2>
          <ul className="fee-list">
            <li>Advance tax for filers was cut: buyers from 1.5–2.5% to {pct(buyerTax.atl)}, sellers from 4.5–5.5% to {pct(sellerTax.atl)}.</li>
            <li>The separate, higher &ldquo;late filer&rdquo; rates were abolished.</li>
            <li>The yearly tax on &ldquo;deemed income&rdquo; from owning property (section 7E) was abolished.</li>
          </ul>
        </div>
      </section>

      <section id="calculator" className="section section--tight">
        <div className="container">
          <FeeCalculator />
        </div>
      </section>

      <section className="section section--tight">
        <div className="container fees">
          <p className="small muted">
            This page is general information, not tax advice. The law (Income Tax Ordinance 2001 as amended) always
            takes priority. Rates change with each budget, usually on 1 July. For your own deal, confirm with a tax
            adviser or ask your broker.
          </p>
          <h2 className="fees-h fees-h--small">Sources</h2>
          <ul className="fee-sources small">
            {sources.map((s) => (
              <li key={s.url}>
                <a href={s.url} target="_blank" rel="noopener noreferrer">{s.label}</a>
              </li>
            ))}
          </ul>
          <div className="cta-row">
            <Link href="/sell-or-rent-out" className="btn btn--primary">
              Request a free valuation <Icon name="arrow" size={18} />
            </Link>
            {wa && (
              <a href={wa} className="btn btn--ghost" target="_blank" rel="noopener noreferrer">
                <Icon name="whatsapp" size={18} /> Ask us on WhatsApp
              </a>
            )}
          </div>
        </div>
      </section>
    </>
  );
}
