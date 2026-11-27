import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, expect, test, vi } from "vitest";
import App from "./App";

const ok = {
  "/api/summary": { received: 10, stored: 7, duplicate: 2, rejected: 1, event_rows: 7, last_ingested_at: null, scored_sessions: 3, snapshot_at: null },
  "/api/funnel": [
    { stage: "page_view", sessions: 8, step_rate: null, overall_rate: 1 },
    { stage: "purchase", sessions: 2, step_rate: 0.25, overall_rate: 0.25 },
  ],
  "/api/hourly": [{ hour: "2026-01-01T10:00:00", total: 10, page_view: 10 }],
  "/api/segments": { device: [{ key: "mobile", sessions: 8, conversions: 2, rate: 0.25 }], country: [], segment: [] },
  "/api/model": { latest: { version: "conversion-v3", trained_at: "2026-01-01T00:00:00Z", approved: true,
    metrics: { roc_auc: 0.8, avg_precision: 0.5, baseline_avg_precision: 0.2, log_loss: 0.3, baseline_log_loss: 0.5, n_train: 6, n_test: 2 } }, history: [] },
  "/api/drift": { status: "drift", n_reference: 100, n_current: 50, threshold: 0.25, psi: { device: 0.9 } },
} as Record<string, unknown>;

function mockApi(overrides: Record<string, { status: number; body: unknown }> = {}) {
  vi.stubGlobal("fetch", vi.fn(async (path: string) => {
    const o = overrides[path];
    const status = o?.status ?? 200;
    return { ok: status < 400, status, json: async () => o?.body ?? ok[path] };
  }));
}

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

test("renders real API values in each panel", async () => {
  mockApi();
  render(<App />);
  expect(await screen.findByText("Drift detected")).toBeTruthy();
  expect(screen.getByText("conversion-v3")).toBeTruthy();
  expect(screen.getByText("Beats baseline")).toBeTruthy();
  expect(screen.getByText("Rejected").nextSibling?.textContent).toBe("1");
  expect(screen.getByText("mobile")).toBeTruthy();
  expect(screen.getByText("0.900")).toBeTruthy();
});

test("shows loading first, then per-panel error and empty states", async () => {
  mockApi({
    "/api/funnel": { status: 503, body: { error: "No analytics snapshot yet." } },
    "/api/hourly": { status: 200, body: [] },
  });
  render(<App />);
  expect(screen.getAllByRole("status").length).toBeGreaterThan(0);
  expect((await screen.findByRole("alert")).textContent).toBe("No analytics snapshot yet.");
  await waitFor(() => expect(screen.getAllByText("No data yet.").length).toBeGreaterThanOrEqual(1));
  expect(screen.getByText("Drift detected")).toBeTruthy(); // one failing panel does not break the others
});
