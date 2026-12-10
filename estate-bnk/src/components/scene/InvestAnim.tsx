/**
 * Invest: about one second. A plot appears, a SOLD sign drops onto it,
 * then a building rises on it and its windows light up.
 */
export function InvestAnim() {
  // Isometric helpers: plot centre (120,128), half-width 70, half-depth 36.
  return (
    <svg className="anim anim--invest" viewBox="0 0 240 180" aria-hidden="true">
      {/* Plot of land */}
      <g className="ia-plot">
        <polygon className="ia-land" points="120,164 190,128 120,92 50,128" />
        <polygon className="ia-edge" points="120,164 190,128 120,92 50,128" />
      </g>

      {/* Building rises */}
      <g className="ia-building">
        {/* left face */}
        <polygon className="ia-left" points="86,138 120,155 120,65 86,48" />
        {/* right face */}
        <polygon className="ia-right" points="120,155 160,135 160,45 120,65" />
        {/* roof */}
        <polygon className="ia-roof" points="86,48 120,65 160,45 126,28" />
        {/* windows, lighting up floor by floor */}
        {[0, 1, 2, 3, 4].map((f) => (
          <g key={f} className="ia-floor" style={{ animationDelay: `${0.62 + f * 0.06}s` }}>
            <polygon points={`92,${128 - f * 17} 100,${132 - f * 17} 100,${122 - f * 17} 92,${118 - f * 17}`} />
            <polygon points={`105,${134 - f * 17} 113,${138 - f * 17} 113,${128 - f * 17} 105,${124 - f * 17}`} />
            <polygon points={`127,${140 - f * 17} 137,${135 - f * 17} 137,${125 - f * 17} 127,${130 - f * 17}`} />
            <polygon points={`143,${132 - f * 17} 153,${127 - f * 17} 153,${117 - f * 17} 143,${122 - f * 17}`} />
          </g>
        ))}
      </g>

      {/* SOLD sign on a stake */}
      <g className="ia-sold">
        <rect className="ia-stake" x="171" y="92" width="3" height="40" />
        <rect className="ia-board" x="150" y="78" width="46" height="22" rx="3" />
        <text className="ia-soldText" x="173" y="94" textAnchor="middle">
          SOLD
        </text>
      </g>

      {/* A little sparkle when it's done */}
      <g className="ia-spark">
        <path d="M200 40l3 7 7 3-7 3-3 7-3-7-7-3 7-3z" />
      </g>
    </svg>
  );
}
