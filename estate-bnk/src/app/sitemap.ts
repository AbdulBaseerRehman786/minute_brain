import type { MetadataRoute } from "next";
import { buckets } from "@/config/buckets";
import { site } from "@/config/site";
import { getPublicListings } from "@/lib/listings-public";

export const revalidate = 3600;

export default async function sitemap(): Promise<MetadataRoute.Sitemap> {
  const now = new Date();
  const listings = await getPublicListings({}, 1000);
  return [
    { url: `${site.url}/listings`, lastModified: now, changeFrequency: "daily", priority: 0.9 },
    ...listings.map((l) => ({
      url: `${site.url}/listings/${l.id}`,
      lastModified: new Date(l.updated_at),
      changeFrequency: "weekly" as const,
      priority: 0.7,
    })),
    { url: site.url, lastModified: now, changeFrequency: "weekly", priority: 1 },
    { url: `${site.url}/taxes-and-fees`, lastModified: now, changeFrequency: "monthly", priority: 0.7 },
    ...buckets.map((b) => ({
      url: `${site.url}/${b.slug}`,
      lastModified: now,
      changeFrequency: "monthly" as const,
      priority: 0.8,
    })),
  ];
}
