import { getBucket } from "@/config/buckets";

type LeadLike = {
  bucket: string;
  intent?: string | null;
  property_types?: string[] | null;
  areas?: string[] | null;
  size_wanted?: string | null;
  budget?: string | null;
  timeline?: string | null;
};

/** One-line description of a lead, e.g. "Buy or Rent a Home · buy · House · DHA Phase 8 · 500 – 1,000 sq yards". */
export function leadSummary(l: LeadLike): string {
  return [
    getBucket(l.bucket)?.title ?? l.bucket,
    // "invest" / "manage" just repeat the service name, so leave them out.
    l.intent === "invest" || l.intent === "manage" ? null : l.intent,
    l.property_types?.join(", "),
    l.areas?.join(", "),
    l.size_wanted,
    l.budget, // older leads only
    l.timeline,
  ]
    .filter(Boolean)
    .join(" · ");
}
