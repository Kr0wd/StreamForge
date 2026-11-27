import { useApi } from "./api";
import { Funnel, Hourly, SegmentTable } from "./charts";
import { int, label, when } from "./format";
import { Panel } from "./Panel";
import type { Drift, FunnelStage, HourRow, Model, Segments, Summary } from "./types";

const DRIFT_TEXT = { ok: "No drift", drift: "Drift detected", insufficient_data: "Not enough data" } as const;
const MODEL_KEYS = ["roc_auc", "avg_precision", "log_loss"] as const;
const BASELINE: Record<string, string> = { avg_precision: "baseline_avg_precision", log_loss: "baseline_log_loss" };

export default function App() {
  const summary = useApi<Summary>("/api/summary");
  const funnel = useApi<FunnelStage[]>("/api/funnel");
  const hourly = useApi<HourRow[]>("/api/hourly");
  const segments = useApi<Segments>("/api/segments");
  const model = useApi<Model>("/api/model");
  const drift = useApi<Drift>("/api/drift");

  return (
    <main>
      <header>
        <h1>StreamForge</h1>
        <p>Real-time event analytics</p>
      </header>

      <Panel title="Ingestion & processing" remote={summary} empty={(s) => s.received === 0 && s.event_rows === 0} className="wide">
        {(s) => (
          <>
            <div className="stats">
              <Stat label="Received" value={int(s.received)} />
              <Stat label="Stored" value={int(s.stored)} />
              <Stat label="Duplicates" value={int(s.duplicate)} />
              <Stat label="Rejected" value={int(s.rejected)} warn={s.rejected > 0} />
              <Stat label="Scored sessions" value={int(s.scored_sessions)} />
            </div>
            <small>Last event stored {when(s.last_ingested_at)} · analytics snapshot {when(s.snapshot_at)}</small>
          </>
        )}
      </Panel>

      <Panel title="Conversion funnel" remote={funnel} empty={(f) => f[0]?.sessions === 0}>
        {(f) => <Funnel stages={f} />}
      </Panel>

      <Panel title="Events per hour" remote={hourly} empty={(h) => h.length === 0}>
        {(h) => <Hourly rows={h} />}
      </Panel>

      <Panel title="Data drift (Evidently)" remote={drift}>
        {(d) => (
          <>
            <span className={`badge ${d.status}`}>{DRIFT_TEXT[d.status]}</span>
            <small>
              {int(d.n_current)} latest sessions vs {int(d.n_reference)} reference · PSI threshold {d.threshold}
            </small>
            {d.status === "insufficient_data" ? null : (
              <ul className="kv">
                {Object.entries(d.psi).map(([k, v]) => (
                  <li key={k} className={v > d.threshold ? "bad" : ""}><span>{label(k)}</span><b>{v.toFixed(3)}</b></li>
                ))}
              </ul>
            )}
          </>
        )}
      </Panel>

      <Panel title="Model performance" remote={model} empty={(m) => m.latest === null}>
        {(m) => {
          const l = m.latest!;
          return (
            <>
              <div className="row">
                <b>{l.version}</b>
                <span className={`badge ${l.approved ? "ok" : "drift"}`}>{l.approved ? "Beats baseline" : "Below baseline"}</span>
              </div>
              <small>
                Trained {when(l.trained_at)} · {int(Number(l.metrics.n_train))} train / {int(Number(l.metrics.n_test))} test sessions
              </small>
              <ul className="kv">
                {MODEL_KEYS.map((k) => {
                  const base = l.metrics[BASELINE[k]];
                  return (
                    <li key={k}>
                      <span>{label(k)}</span>
                      <b>{Number(l.metrics[k]).toFixed(3)}{base != null && <em>baseline {Number(base).toFixed(3)}</em>}</b>
                    </li>
                  );
                })}
              </ul>
            </>
          );
        }}
      </Panel>

      {(["device", "country", "segment"] as const).map((dim) => (
        <Panel
          key={dim}
          title={`Conversion by ${dim === "segment" ? "model-score segment" : dim}`}
          remote={segments}
          empty={(s) => s[dim].length === 0}
        >
          {(s) => <SegmentTable rows={s[dim]} />}
        </Panel>
      ))}
      <footer>Segments use the latest model score per session: low &lt; 10%, medium &lt; 25%, high otherwise.</footer>
    </main>
  );
}

function Stat({ label, value, warn }: { label: string; value: string; warn?: boolean }) {
  return <div className={`stat ${warn ? "warn" : ""}`}><span>{label}</span><b>{value}</b></div>;
}
