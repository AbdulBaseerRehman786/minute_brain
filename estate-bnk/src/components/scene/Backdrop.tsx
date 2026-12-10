/**
 * Distant Karachi: a hazy skyline and the Mazar-e-Quaid, small and respectful,
 * on the horizon behind the office. At night the skyline lights come on and the
 * Mazar is floodlit white, as it is in real life.
 */

/** Mazar-e-Quaid, front view: raised platform, white square body with a tall
 * pointed arch set in a framed portal, a band at the base of the dome, and the
 * slightly pointed white dome with a small finial. */
export function Mazar({ className = "" }: { className?: string }) {
  return (
    <svg className={`mazar ${className}`} viewBox="0 0 200 150" role="img" aria-label="Mazar-e-Quaid in the distance">
      {/* Platform and steps */}
      <rect className="m-base" x="4" y="128" width="192" height="10" />
      <rect className="m-base" x="20" y="121" width="160" height="8" />
      {/* Square body */}
      <rect className="m-body" x="52" y="62" width="96" height="60" />
      <rect className="m-shade" x="128" y="62" width="20" height="60" />
      {/* Portal frame and pointed arch */}
      <rect className="m-frame" x="74" y="67" width="52" height="55" />
      <path className="m-arch" d="M82 122V94C82 82 92 74 100 69C108 74 118 82 118 94V122Z" />
      {/* Dome band */}
      <rect className="m-body" x="60" y="56" width="80" height="7" />
      {/* Dome */}
      <path className="m-dome" d="M63 57C63 30 84 19 100 14C116 19 137 30 137 57Z" />
      <path className="m-domeShade" d="M100 14C116 19 137 30 137 57H118C121 36 112 22 100 14Z" />
      {/* Finial */}
      <rect className="m-finial" x="99" y="5" width="2" height="10" />
      <circle className="m-finial" cx="100" cy="5" r="2" />
    </svg>
  );
}

// Fixed "random" skyline so it's the same on every visit.
const blocks = Array.from({ length: 34 }, (_, i) => {
  const r = (n: number) => ((Math.sin(i * 12.9898 + n * 78.233) * 43758.5453) % 1 + 1) % 1;
  const round = (v: number) => Math.round(v);
  return { w: round(22 + r(1) * 34), h: round(18 + r(2) * 70), gap: round(r(3) * 6), lights: Math.floor(r(4) * 4) };
});

export function Skyline({ className = "" }: { className?: string }) {
  let x = 0;
  const shapes: React.ReactNode[] = [];
  const lights: React.ReactNode[] = [];
  blocks.forEach((b, i) => {
    const y = 100 - b.h;
    shapes.push(<rect key={i} x={x} y={y} width={b.w} height={b.h} />);
    for (let k = 0; k < b.lights; k++) {
      lights.push(
        <rect
          key={`${i}-${k}`}
          className="sky-light"
          style={{ animationDelay: `${(i * 1.7 + k * 2.3) % 11}s` }}
          x={x + 4 + ((k * 9) % Math.max(4, b.w - 8))}
          y={y + 6 + k * 12}
          width="3"
          height="4"
        />,
      );
    }
    x += b.w + b.gap;
  });
  return (
    <svg className={`skyline ${className}`} viewBox={`0 0 ${Math.round(x)} 100`} preserveAspectRatio="none" aria-hidden="true">
      <g className="sky-blocks">{shapes}</g>
      <g>{lights}</g>
    </svg>
  );
}

/** A soft cloud made of overlapping ellipses. */
export function Cloud({ className = "" }: { className?: string }) {
  return (
    <svg className={`cloud ${className}`} viewBox="0 0 220 80" aria-hidden="true">
      <ellipse cx="70" cy="52" rx="60" ry="22" />
      <ellipse cx="115" cy="38" rx="48" ry="28" />
      <ellipse cx="160" cy="52" rx="50" ry="20" />
    </svg>
  );
}

export function Bird({ className = "" }: { className?: string }) {
  return (
    <svg className={`bird ${className}`} viewBox="0 0 30 12" aria-hidden="true">
      <path className="bird__wings" d="M1 6C6 1 11 2 15 7C19 2 24 1 29 6" />
    </svg>
  );
}

/** One row of the sea: a sine wave twice as wide as the screen, slid sideways forever. */
export function WaveRow({ className = "", amp = 8, period = 200 }: { className?: string; amp?: number; period?: number }) {
  const W = 1600;
  let d = `M0 ${20}`;
  for (let x = 0; x <= W; x += period / 2) {
    const up = (x / (period / 2)) % 2 === 0;
    d += ` Q${x + period / 4} ${up ? 20 - amp : 20 + amp} ${x + period / 2} 20`;
  }
  d += ` V60 H0 Z`;
  return (
    <svg className={`wave ${className}`} viewBox={`0 0 ${W} 60`} preserveAspectRatio="none" aria-hidden="true">
      <path d={d} />
    </svg>
  );
}
