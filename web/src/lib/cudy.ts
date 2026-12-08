/** Shared formatting and decoding helpers for the Cudy router tab. */

export const KB = 1024;
export const MB = KB * 1024;
export const GB = MB * 1024;
export const TB = GB * 1024;

export const fmtBytes = (value?: number | null): string => {
  if (value === undefined || value === null || !Number.isFinite(value)) return '--';
  const abs = Math.abs(value);
  if (abs >= TB) return `${(value / TB).toFixed(2)} TB`;
  if (abs >= GB) return `${(value / GB).toFixed(2)} GB`;
  if (abs >= MB) return `${(value / MB).toFixed(1)} MB`;
  if (abs >= KB) return `${(value / KB).toFixed(1)} KB`;
  return `${value.toFixed(0)} B`;
};

export const fmtGiB = (bytes?: number | null): string => {
  if (bytes == null || !Number.isFinite(bytes)) return '—';
  return `${(bytes / GB).toLocaleString(undefined, { maximumFractionDigits: 2 })} GiB`;
};

export const fmtRate = (value?: number | null): string => {
  if (value === undefined || value === null || !Number.isFinite(value)) return '--';
  return `${fmtBytes(value)}/s`;
};

export const fmtKbps = (value?: number | null): string => {
  if (value === undefined || value === null || !Number.isFinite(value)) return '--';
  if (value >= 1000) return `${(value / 1000).toFixed(2)} Mbps`;
  return `${value.toFixed(1)} kbps`;
};

export const fmtCount = (value?: number | null): string => {
  if (value === undefined || value === null || !Number.isFinite(value)) return '--';
  return value.toLocaleString();
};

export const fmtDuration = (seconds?: number | null): string => {
  if (!seconds || seconds <= 0) return '--';
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  if (days > 0) return `${days}d ${hours}h`;
  if (hours > 0) return `${hours}h ${minutes}m`;
  return `${minutes}m`;
};

export const fmtAgo = (ts?: number | null): string => {
  if (!ts) return '--';
  const seconds = Math.max(0, Math.floor(Date.now() / 1000) - ts);
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
};

export const clamp = (value: number, min: number, max: number): number =>
  Math.min(max, Math.max(min, value));

export interface SignalSpec {
  label: string;
  unit: string;
  min: number;
  max: number;
  /** Higher is better; values above these boundaries get the label. */
  excellent: number;
  good: number;
  fair: number;
}

export const RSRP_SPEC: SignalSpec = {
  label: 'RSRP', unit: 'dBm', min: -120, max: -60, excellent: -80, good: -90, fair: -100,
};
export const RSRQ_SPEC: SignalSpec = {
  label: 'RSRQ', unit: 'dB', min: -25, max: 0, excellent: -10, good: -15, fair: -20,
};
export const RSSI_SPEC: SignalSpec = {
  label: 'RSSI', unit: 'dBm', min: -115, max: -45, excellent: -65, good: -75, fair: -90,
};
export const RSSI_CSQ_SPEC: SignalSpec = {
  label: 'RSSI', unit: 'CSQ', min: 0, max: 31, excellent: 25, good: 20, fair: 12,
};
export const SINR_SPEC: SignalSpec = {
  label: 'SINR', unit: 'dB', min: -10, max: 30, excellent: 20, good: 13, fair: 0,
};

export interface SignalState {
  label: string;
  color: string;
  pct: number;
}

export const signalState = (value: number | null | undefined, spec: SignalSpec): SignalState => {
  if (value === undefined || value === null || !Number.isFinite(value)) {
    return { label: 'No data', color: '#64748b', pct: 0 };
  }
  let label = 'Poor';
  let color = '#f87171';
  if (value >= spec.excellent) {
    label = 'Excellent';
    color = '#34d399';
  } else if (value >= spec.good) {
    label = 'Good';
    color = '#38bdf8';
  } else if (value >= spec.fair) {
    label = 'Fair';
    color = '#fbbf24';
  }
  return { label, color, pct: clamp(((value - spec.min) / (spec.max - spec.min)) * 100, 0, 100) };
};

export interface DecodedCell {
  enb: number;
  sector: number;
}

/** Decode an LTE ECI (hex or numeric) into eNB and sector. */
export const decodeCellId = (cellId?: string, cellIdNum?: number): DecodedCell | null => {
  let value = cellIdNum;
  if ((value === undefined || value === null || !Number.isFinite(value)) && cellId) {
    // Cudy always renders the E-UTRAN Cell Identifier in hexadecimal, even
    // when every digit happens to be 0-9, so never guess base 10.
    value = parseInt(cellId.trim(), 16);
  }
  if (value === undefined || value === null || !Number.isFinite(value) || value <= 0) return null;
  return { enb: Math.floor(value / 256), sector: value % 256 };
};

/** Extract the MHz value from a Cudy carrier string ("LTE BAND 7 / 20MHz"). */
export const carrierMhz = (text?: string | null): number | null => {
  if (!text) return null;
  const match = /(\d+(?:\.\d+)?)\s*MHz/i.exec(text);
  return match ? Number(match[1]) : null;
};

/** Pearson correlation for two equal-length series. */
export const correlation = (xs: number[], ys: number[]): number | null => {
  const n = Math.min(xs.length, ys.length);
  if (n < 3) return null;
  let sx = 0;
  let sy = 0;
  for (let i = 0; i < n; i += 1) {
    sx += xs[i];
    sy += ys[i];
  }
  const mx = sx / n;
  const my = sy / n;
  let num = 0;
  let dx = 0;
  let dy = 0;
  for (let i = 0; i < n; i += 1) {
    const a = xs[i] - mx;
    const b = ys[i] - my;
    num += a * b;
    dx += a * a;
    dy += b * b;
  }
  if (dx === 0 || dy === 0) return null;
  return num / Math.sqrt(dx * dy);
};

/** Ordinary least-squares slope for y = a + b·x (returns b). */
export const linearSlope = (xs: number[], ys: number[]): number | null => {
  const n = Math.min(xs.length, ys.length);
  if (n < 2) return null;
  let sx = 0;
  let sy = 0;
  let sxx = 0;
  let sxy = 0;
  for (let i = 0; i < n; i += 1) {
    sx += xs[i];
    sy += ys[i];
    sxx += xs[i] * xs[i];
    sxy += xs[i] * ys[i];
  }
  const denom = n * sxx - sx * sx;
  if (denom === 0) return null;
  return (n * sxy - sx * sy) / denom;
};

export const readNumber = (value: unknown): number | null => {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  }
  return null;
};

export type WANUnit = 'GB' | 'GiB';

export const WAN_UNIT_BYTES: Record<WANUnit, number> = { GB: 1000 ** 3, GiB: 1024 ** 3 };

export const otherWANUnit = (unit: WANUnit): WANUnit => unit === 'GB' ? 'GiB' : 'GB';

export function formatWAN(bytes: number | null | undefined, unit: WANUnit): string {
  if (bytes == null || !Number.isFinite(bytes)) return '—';
  const amount = bytes / WAN_UNIT_BYTES[unit];
  if (amount > 0 && amount < 0.01) return `<0.01 ${unit}`;
  return `${amount.toLocaleString(undefined, { maximumFractionDigits: 2 })} ${unit}`;
}
