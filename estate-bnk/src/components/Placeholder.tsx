import { isPlaceholder } from "@/config/site";

/** Shows a real value, or a clearly marked dashed box for details we haven't been given yet. */
export function Detail({ value }: { value: string }) {
  if (isPlaceholder(value)) {
    return <span className="placeholder">{value}</span>;
  }
  return <>{value}</>;
}
