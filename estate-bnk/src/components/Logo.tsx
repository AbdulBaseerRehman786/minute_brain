/**
 * The Estate BNK symbol: two mirrored halves with a small gap down the middle.
 * With `animate`, the halves slide together on page load (CSS, under a second,
 * and switched off for visitors who ask their phone for reduced motion).
 */
export function LogoMark({
  size = 40,
  animate = false,
  title = "Estate BNK",
}: {
  size?: number;
  animate?: boolean;
  title?: string;
}) {
  return (
    <svg
      className={animate ? "mark mark--animate" : "mark"}
      viewBox="200 50 500 440"
      width={size}
      height={(size * 440) / 500}
      fill="none"
      stroke="currentColor"
      strokeWidth={22}
      role="img"
      aria-label={title}
    >
      <path className="mark__left" d="M437 70H320a100 100 0 0 0 0 200h117M320 270a100 100 0 0 0 0 200h117" />
      <path className="mark__right" d="M463 70h117a100 100 0 0 1 0 200H463M580 270a100 100 0 0 1 0 200H463" />
    </svg>
  );
}

export function Wordmark({ className = "" }: { className?: string }) {
  return (
    <span className={`wordmark ${className}`}>
      ESTATE <strong>BNK</strong>
    </span>
  );
}
