import type { Metadata, Viewport } from "next";
import "@fontsource/montserrat/latin-400.css";
import "@fontsource/montserrat/latin-500.css";
import "@fontsource/montserrat/latin-600.css";
import "@fontsource/montserrat/latin-700.css";
import "./globals.css";
import { site } from "@/config/site";
import { earlyScripts } from "@/lib/early-scripts";

export const metadata: Metadata = {
  metadataBase: new URL(site.url),
  title: {
    default: "Estate BNK | Karachi Real Estate · DHA Phase 8 & Clifton",
    template: "%s | Estate BNK",
  },
  description: `Karachi real estate brokerage with ${site.yearsExperience} years of experience. Specialists in DHA Phase 8, DHA and Clifton. Buy, sell, rent, invest, and property management for overseas Pakistanis.`,
  openGraph: {
    type: "website",
    siteName: "Estate BNK",
    locale: "en_PK",
  },
  twitter: { card: "summary_large_image" },
  // Preview / not launched yet: ask search engines not to list any page.
  ...(process.env.NEXT_PUBLIC_NOINDEX === "1" ? { robots: { index: false, follow: false } } : {}),
};

export const viewport: Viewport = {
  themeColor: "#FAF9F6",
  width: "device-width",
  initialScale: 1,
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: earlyScripts }} />
      </head>
      <body>
        <a href="#main" className="skip-link">
          Skip to content
        </a>
        {children}
      </body>
    </html>
  );
}
