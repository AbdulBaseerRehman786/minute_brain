/**
 * Turns a visitor's answers into routing categories:
 *   plots, residential, commercial, industrial, rentals, overseas
 * Brokers carry the same tags (set in the database / admin dashboard).
 */

export const ROUTING_CATEGORIES = [
  "plots",
  "residential",
  "commercial",
  "industrial",
  "rentals",
  "overseas",
] as const;

export type Category = (typeof ROUTING_CATEGORIES)[number];

/** Property type answer → category. Anything not listed (e.g. "Not sure yet") adds nothing. */
const byPropertyType: Record<string, Category> = {
  Plots: "plots",
  Plot: "plots",
  "Plot to build on": "plots",
  Houses: "residential",
  House: "residential",
  Apartments: "residential",
  Apartment: "residential",
  Commercial: "commercial",
  "Industrial / factory": "industrial",
};

export function categoriesFor(bucket: string, intent: string | null, propertyTypes: string[]): Category[] {
  // Overseas property management is its own specialty.
  if (bucket === "overseas") return ["overseas"];

  // Renting (looking for a rental, or renting a property out) goes to the rentals specialists.
  if (intent === "rent" || intent === "rent out") return ["rentals"];

  const cats = new Set<Category>();
  for (const t of propertyTypes) {
    const c = byPropertyType[t];
    if (c) cats.add(c);
  }
  // "Buy or Rent a Home" with "Not sure yet" → treat as residential.
  if (cats.size === 0 && bucket === "find-a-home") cats.add("residential");
  return [...cats];
}
