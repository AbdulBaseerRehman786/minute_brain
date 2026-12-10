/**
 * The Estate BNK office, redrawn from Baseer's photo (public/brand/office.jpg):
 * grey panel frame, blue glass grid over three floors, rooftop terrace garden,
 * left column with a cantilevered balcony, dark granite ground floor with two
 * entrances and a curtained window. Coordinates follow the photo's pixels.
 * Colours come from CSS variables, so day and night are the same drawing.
 */

function panes(x: number, y: number, w: number, h: number, cols: number, key: string, transom = true) {
  const pw = w / cols;
  const out: React.ReactNode[] = [];
  for (let i = 0; i < cols; i++) {
    // A few panes light up/flicker at night; chosen by position so it's stable.
    const flick = (i * 7 + Math.round(y)) % 5 === 0;
    out.push(
      <rect
        key={`${key}-${i}`}
        className={flick ? "o-pane o-flick" : "o-pane"}
        style={flick ? { animationDelay: `${((i * 13 + y) % 9) * 0.7}s` } : undefined}
        x={x + i * pw + 1.5}
        y={y + 1.5}
        width={pw - 3}
        height={h - 3}
      />,
    );
  }
  if (transom) out.push(<rect key={`${key}-t`} className="o-mullion" x={x} y={y + h * 0.82} width={w} height={3} />);
  return out;
}

export function Office({ className = "" }: { className?: string }) {
  return (
    <svg className={`office ${className}`} viewBox="55 130 770 905" role="img" aria-label="The Estate BNK office building">
      <defs>
        <linearGradient id="o-glass" x1="0" y1="0" x2="1" y2="1">
          <stop offset="0" className="o-g1" />
          <stop offset="1" className="o-g2" />
        </linearGradient>
        <linearGradient id="o-sheen" x1="0" y1="0" x2="1" y2="0">
          <stop offset="0" stopColor="#fff" stopOpacity="0" />
          <stop offset="0.5" stopColor="#fff" stopOpacity="0.22" />
          <stop offset="1" stopColor="#fff" stopOpacity="0" />
        </linearGradient>
      </defs>

      {/* Roof plant room */}
      <rect className="o-clad" x="585" y="140" width="83" height="36" />

      {/* Main body: grey cladding */}
      <rect className="o-clad" x="135" y="172" width="610" height="680" />
      {/* Cladding panel seams */}
      {[175, 215, 300, 345, 390, 435, 480, 525, 570, 615, 703].map((x) => (
        <rect key={x} className="o-seam" x={x} y="172" width="2" height="73" />
      ))}
      {[300, 350, 450, 500, 600, 650, 760, 800].map((y) => (
        <rect key={y} className="o-seam" x="660" y={y} width="85" height="2" />
      ))}
      <rect className="o-seam" x="703" y="245" width="2" height="585" />

      {/* Light horizontal bands */}
      {[
        [245, 14],
        [535, 14],
        [690, 14],
        [830, 16],
      ].map(([y, h]) => (
        <rect key={y} className="o-strip" x="135" y={y} width="610" height={h} />
      ))}
      <rect className="o-strip" x="135" y="388" width="122" height="12" />
      <rect className="o-strip" x="660" y="388" width="85" height="12" />

      {/* Rooftop terrace with plants */}
      <rect className="o-recess" x="277" y="259" width="383" height="88" />
      {[300, 335, 372, 410, 450, 492, 532, 575, 625].map((x, i) => (
        <g key={x} className="o-plant">
          <rect x={x - 2} y={300 + (i % 3) * 4} width="3" height="45" className="o-trunk" />
          <circle cx={x} cy={292 + (i % 3) * 5} r={16 + (i % 2) * 5} />
          <circle cx={x + 10} cy={300 + (i % 3) * 3} r={11} />
        </g>
      ))}
      <rect className="o-rail" x="277" y="345" width="383" height="50" />
      <rect className="o-mullion" x="277" y="345" width="383" height="3" />

      {/* Central glass: three floors */}
      <g fill="url(#o-glass)">
        {panes(277, 400, 383, 135, 8, "a")}
        {panes(277, 552, 383, 138, 8, "b")}
        {panes(277, 705, 383, 125, 8, "c")}
        {/* Left column windows */}
        {panes(135, 266, 122, 122, 3, "l1")}
        {panes(135, 402, 122, 133, 3, "l2")}
        {panes(135, 552, 122, 138, 3, "l3")}
      </g>
      {/* Sky reflection sweeping across the glass */}
      <rect className="o-sheen" x="277" y="400" width="383" height="430" fill="url(#o-sheen)" />

      {/* Left balcony: cantilevered slab, glass behind, glass railing */}
      <rect className="o-strip" x="105" y="690" width="152" height="16" />
      <rect className="o-glassdark" x="150" y="706" width="107" height="78" />
      <rect className="o-rail" x="100" y="782" width="157" height="62" />
      <rect className="o-mullion" x="100" y="782" width="157" height="3" />
      <rect className="o-strip" x="105" y="843" width="152" height="10" />

      {/* Ground floor: dark granite, two entrances and a curtained window */}
      <rect className="o-granite" x="140" y="848" width="605" height="152" />
      {[190, 240, 290, 560, 610, 710].map((x) => (
        <rect key={x} className="o-graniteSeam" x={x} y="848" width="1.5" height="150" />
      ))}
      <rect className="o-glassdark o-door" x="168" y="890" width="100" height="108" />
      <rect className="o-mullion" x="217" y="890" width="2" height="108" />
      <rect className="o-curtain" x="305" y="866" width="235" height="132" />
      {[382, 460].map((x) => (
        <rect key={x} className="o-mullion" x={x} y="866" width="3" height="132" />
      ))}
      <rect className="o-mullion" x="305" y="905" width="235" height="2" />
      <rect className="o-glassdark o-door" x="574" y="870" width="54" height="128" />
      <rect className="o-glassdark o-door" x="630" y="870" width="44" height="128" />

      {/* Steps and pavement */}
      <rect className="o-step" x="88" y="998" width="190" height="10" />
      <rect className="o-step" x="98" y="1008" width="170" height="8" />
      <rect className="o-step" x="572" y="998" width="146" height="10" />
      <rect className="o-step" x="580" y="1008" width="132" height="8" />
      <rect className="o-pave" x="55" y="1014" width="770" height="21" />
    </svg>
  );
}
