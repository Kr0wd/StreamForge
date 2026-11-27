import type { ReactNode } from "react";
import type { Remote } from "./api";

/** One place for loading / error / empty handling. `empty` decides when ready data counts as "no data". */
export function Panel<T>({ title, remote, empty, children, className = "" }: {
  title: string; remote: Remote<T>; empty?: (d: T) => boolean; children: (d: T) => ReactNode; className?: string;
}) {
  let body: ReactNode;
  if (remote.state === "loading") body = <div className="state" role="status">Loading…</div>;
  else if (remote.state === "error") body = <div className="state error" role="alert">{remote.message}</div>;
  else if (empty?.(remote.data)) body = <div className="state">No data yet.</div>;
  else body = children(remote.data);
  return (
    <section className={`panel ${className}`}>
      <h2>{title}</h2>
      {body}
    </section>
  );
}
