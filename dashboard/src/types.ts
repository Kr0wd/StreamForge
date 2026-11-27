export interface Summary {
  received: number; stored: number; duplicate: number; rejected: number;
  event_rows: number; last_ingested_at: string | null; scored_sessions: number; snapshot_at: string | null;
}
export interface FunnelStage { stage: string; sessions: number; step_rate: number | null; overall_rate: number | null }
export interface HourRow { hour: string; total: number; [eventType: string]: number | string }
export interface SegmentRow { key: string; sessions: number; conversions: number; rate: number | null }
export type Segments = Record<"device" | "country" | "segment", SegmentRow[]>;
export interface ModelInfo { version: string; trained_at: string; approved: boolean; metrics: Record<string, number | string> }
export interface Model { latest: ModelInfo | null; history: ModelInfo[] }
export interface Drift {
  status: "ok" | "drift" | "insufficient_data"; n_reference: number; n_current: number;
  threshold: number; psi: Record<string, number>;
}
