export const int = (n: number) => n.toLocaleString("en-US");
export const pct = (r: number | null | undefined, digits = 1) => (r == null ? "–" : `${(r * 100).toFixed(digits)}%`);
export const label = (s: string) => s.replace(/_/g, " ");

/** API timestamps are UTC; a missing zone suffix means UTC too. */
export function when(iso: string | null): string {
  if (!iso) return "–";
  const s = iso.replace(" ", "T");
  return new Date(/[zZ]|[+-]\d\d(:?\d\d)?$/.test(s) ? s : s + "Z").toLocaleString();
}
