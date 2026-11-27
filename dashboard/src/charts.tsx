import { int, label, pct } from "./format";
import type { FunnelStage, HourRow, SegmentRow } from "./types";

export function Funnel({ stages }: { stages: FunnelStage[] }) {
  const max = Math.max(1, stages[0]?.sessions ?? 1);
  return (
    <ul className="funnel">
      {stages.map((s) => (
        <li key={s.stage}>
          <div className="row"><span>{label(s.stage)}</span><b>{int(s.sessions)}</b></div>
          <div className="bar"><i style={{ width: `${(s.sessions / max) * 100}%` }} /></div>
          <small>{pct(s.overall_rate)} of start{s.step_rate != null && ` · ${pct(s.step_rate)} of previous`}</small>
        </li>
      ))}
    </ul>
  );
}

export function Hourly({ rows }: { rows: HourRow[] }) {
  const W = 600, H = 160, max = Math.max(1, ...rows.map((r) => r.total));
  const bw = W / rows.length;
  return (
    <svg viewBox={`0 0 ${W} ${H + 18}`} className="hourly" role="img" aria-label="Events per hour">
      {rows.map((r, i) => {
        const h = (r.total / max) * H;
        return (
          <rect key={r.hour} x={i * bw + 0.5} y={H - h} width={Math.max(bw - 1, 1)} height={h} rx={1}>
            <title>{`${r.hour}: ${int(r.total)} events`}</title>
          </rect>
        );
      })}
      <text x="0" y={H + 14}>{rows[0].hour.slice(0, 16)}</text>
      <text x={W} y={H + 14} textAnchor="end">{rows[rows.length - 1].hour.slice(0, 16)}</text>
      <text x={W} y="10" textAnchor="end">peak {int(max)}/h</text>
    </svg>
  );
}

export function SegmentTable({ rows }: { rows: SegmentRow[] }) {
  const max = Math.max(0.0001, ...rows.map((r) => r.rate ?? 0));
  return (
    <table>
      <thead><tr><th>Segment</th><th>Sessions</th><th>Conv.</th><th>Rate</th></tr></thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.key}>
            <td>{r.key}</td><td>{int(r.sessions)}</td><td>{int(r.conversions)}</td>
            <td className="rate">
              <span>{pct(r.rate)}</span>
              <div className="bar"><i style={{ width: `${((r.rate ?? 0) / max) * 100}%` }} /></div>
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
