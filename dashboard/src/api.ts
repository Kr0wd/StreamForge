import { useEffect, useState } from "react";

export type Remote<T> = { state: "loading" } | { state: "error"; message: string } | { state: "ready"; data: T };

export async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(path);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
  return body as T;
}

export function useApi<T>(path: string): Remote<T> {
  const [r, setR] = useState<Remote<T>>({ state: "loading" });
  useEffect(() => {
    let live = true;
    setR({ state: "loading" });
    getJson<T>(path).then(
      (data) => live && setR({ state: "ready", data }),
      (e: Error) => live && setR({ state: "error", message: e.message }),
    );
    return () => { live = false; };
  }, [path]);
  return r;
}
