import type { Metadata } from "next";
import { CoastScene } from "@/components/scene/CoastScene";
import { HomeSections } from "@/components/HomeSections";
import { site } from "@/config/site";

// Preview of the new "Karachi coastline" homepage. The real homepage (/) is unchanged
// until Baseer chooses to switch.
export const metadata: Metadata = {
  title: "New homepage preview",
  robots: { index: false, follow: false },
};

export const revalidate = 60;

export default function NewHomePreview() {
  return (
    <>
      <CoastScene
        eyebrow={`Estate BNK · ${site.bnk}`}
        headline={`Karachi real estate, with ${site.yearsExperience} years of experience behind every deal.`}
      />
      <HomeSections />
    </>
  );
}
