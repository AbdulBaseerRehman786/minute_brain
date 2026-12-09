import { ImageResponse } from "next/og";

// The preview image shown when a link is shared on WhatsApp, Facebook, etc.
export const alt = "Estate BNK: Karachi real estate. Buy · Negotiate · Keep.";
export const size = { width: 1200, height: 630 };
export const contentType = "image/png";

export default function OgImage() {
  return new ImageResponse(
    (
      <div
        style={{
          width: "100%",
          height: "100%",
          background: "#FAF9F6",
          display: "flex",
          flexDirection: "column",
          alignItems: "center",
          justifyContent: "center",
          color: "#1C1C1C",
        }}
      >
        <svg width="260" height="229" viewBox="200 50 500 440" fill="none" stroke="#1C1C1C" strokeWidth="22">
          <path d="M437 70H320a100 100 0 0 0 0 200h117M320 270a100 100 0 0 0 0 200h117" />
          <path d="M463 70h117a100 100 0 0 1 0 200H463M580 270a100 100 0 0 1 0 200H463" />
        </svg>
        <div style={{ display: "flex", fontSize: 72, letterSpacing: 6, marginTop: 40 }}>
          <span style={{ fontWeight: 400 }}>ESTATE&nbsp;</span>
          <span style={{ fontWeight: 800 }}>BNK</span>
        </div>
        <div style={{ fontSize: 30, color: "#1C1C1C", marginTop: 16, letterSpacing: 4 }}>
          BUY · NEGOTIATE · KEEP
        </div>
        <div style={{ fontSize: 28, color: "#5C5C62", marginTop: 24 }}>
          Karachi real estate · DHA Phase 8 · Clifton
        </div>
      </div>
    ),
    size
  );
}
