/**
 * Property taxes and fees shown on /taxes-and-fees and used by the small calculator there.
 *
 * Federal rates come straight from FBR's own documents (see `sources`). They change with
 * each budget (usually 1 July), so check them every year and update `lastChecked`.
 * Provincial and society charges are described without numbers until Estate BNK confirms them.
 */

export const lastChecked = "9 December 2026";
export const ratesFrom = "the Finance Act 2026, in force from 1 July 2026";

export const MILLION = 1_000_000;

/** Section 236K: advance tax the BUYER pays, on the property's fair market value. */
export const buyerTax = {
  atl: 0.0125,
  // Not on the Active Taxpayer List: by fair market value band.
  nonAtl: [
    { upTo: 50 * MILLION, rate: 0.105 },
    { upTo: 100 * MILLION, rate: 0.145 },
    { upTo: Infinity, rate: 0.185 },
  ],
};

/** Section 236C: advance tax the SELLER pays, on the sale price. */
export const sellerTax = {
  atl: 0.0275,
  nonAtl: 0.115,
};

export type TaxStatus = "atl" | "nonAtl";

export function advanceTaxRate(side: "buy" | "sell", status: TaxStatus, value: number): number {
  if (side === "sell") return sellerTax[status];
  if (status === "atl") return buyerTax.atl;
  return buyerTax.nonAtl.find((b) => value <= b.upTo)!.rate;
}

export function pct(rate: number): string {
  return `${+(rate * 100).toFixed(2)}%`;
}

export const sources = [
  {
    label: "FBR Withholding Tax Rate Card, updated up to 30 June 2026 as per Finance Act 2026",
    url: "https://download1.fbr.gov.pk/Docs/202681113864992WithholdingTaxRatesCard2027.pdf",
  },
  {
    label: "FBR Circular No. 02 of 2026-27 (explains the Finance Act 2026 changes)",
    url: "https://download1.fbr.gov.pk/Docs/202698139527880CircularNo.2of2026-27.pdf",
  },
  {
    label: "Finance Act 2026 (Gazette of Pakistan, 26 June 2026)",
    url: "https://download1.fbr.gov.pk/Docs/20266291261044366FinanceAct2026.pdf",
  },
  {
    label: "FBR: filer rate for overseas Pakistanis under sections 236C and 236K",
    url: "https://fbr.gov.pk/overseas-faqs/174240/174248",
  },
  {
    label: "FBR Circular No. 01 of 2025-26 (capital gains on property)",
    url: "https://download1.fbr.gov.pk/Docs/2025841183918948CircularNo01of2025-26IncomeTax.pdf",
  },
];
