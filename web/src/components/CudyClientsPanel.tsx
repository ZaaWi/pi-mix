import React, { useEffect, useMemo, useState } from 'react';
import { Area, AreaChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { Flame, MonitorSmartphone } from 'lucide-react';
import { CudyClient, CudyClientHistory } from '../types';
import { fmtDuration, fmtKbps } from '../lib/cudy';

interface CudyClientsPanelProps {
  clients: CudyClient[];
  totalClients?: number;
  truncated?: boolean;
}

type RateField = 'down_kbps' | 'up_kbps';

interface HostInfo {
  key: string;
  /** Sanitized dataKey: recharts treats dots in a string key as a path. */
  chartKey: string;
  name: string;
  mac?: string;
  ip?: string;
  color: string;
  peak: number;
  combinedPeak: number;
  online: boolean;
  lastSeen: number;
}

const COLORS = ['#38bdf8', '#a78bfa', '#34d399', '#fbbf24', '#f472b6', '#22d3ee', '#fb7185', '#c084fc'];
const OTHER_KEY = '__other__';
const OTHER_CHART_KEY = 'other_clients';
const MAX_CHART_HOSTS = 7;
const HOG_WINDOW_SECONDS = 15 * 60;
const HOG_MIN_SAMPLES = 3;
const HOG_MIN_KBPS = 15_000; // 15 Mbps combined
const HOG_MIN_SHARE = 0.6;

const hostKey = (client: CudyClient): string => client.mac || client.ip || client.hostname || 'unknown';
const hostName = (client: CudyClient): string => client.hostname || client.ip || client.mac || 'Unknown';
const chartKey = (key: string): string => `host_${key.replace(/[^a-zA-Z0-9]/g, '_')}`;
const displayName = (host: HostInfo): string => (host.online ? host.name : `${host.name} (disconnected)`);

const chartTime = (ts: number, windowSeconds: number): string => {
  const date = new Date(ts * 1000);
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  if (windowSeconds > 24 * 3600) {
    return `${date.toLocaleDateString([], { month: 'short', day: 'numeric' })} ${time}`;
  }
  return time;
};

const rate = (client: CudyClient, field: RateField): number => {
  const value = client[field];
  return typeof value === 'number' && Number.isFinite(value) ? value : 0;
};

export const CudyClientsPanel: React.FC<CudyClientsPanelProps> = ({ clients, totalClients, truncated }) => {
  const [history, setHistory] = useState<CudyClientHistory>({});
  const [metric, setMetric] = useState<RateField>('down_kbps');
  const [error, setError] = useState('');

  useEffect(() => {
    const controller = new AbortController();
    const load = async () => {
      try {
        const res = await fetch('/api/cudy/clients/history', { signal: controller.signal });
        if (!res.ok) throw new Error(res.status === 503 ? 'Client history unavailable' : 'Client history request failed');
        const json: CudyClientHistory = await res.json();
        if (!controller.signal.aborted) {
          setHistory(json);
          setError('');
        }
      } catch (err) {
        if (!controller.signal.aborted) {
          setError(err instanceof Error ? err.message : 'Client history request failed');
        }
      }
    };
    load();
    const interval = setInterval(load, 30000);
    return () => {
      controller.abort();
      clearInterval(interval);
    };
  }, []);

  const samples = useMemo(() => history.samples || [], [history]);
  const windowSeconds = history.window_seconds || 24 * 3600;
  const nowTs = Math.floor(Date.now() / 1000);

  const hosts = useMemo<HostInfo[]>(() => {
    const active = new Set(clients.map(hostKey));
    const byKey = new Map<string, HostInfo>();

    const ensure = (client: CudyClient, ts: number): HostInfo => {
      const key = hostKey(client);
      let host = byKey.get(key);
      if (!host) {
        host = {
          key,
          chartKey: chartKey(key),
          name: hostName(client),
          mac: client.mac,
          ip: client.ip,
          color: COLORS[0],
          peak: 0,
          combinedPeak: 0,
          online: active.has(key),
          lastSeen: ts,
        };
        byKey.set(key, host);
      } else {
        if (!host.mac && client.mac) host.mac = client.mac;
        if (!host.ip && client.ip) host.ip = client.ip;
        if (client.hostname) host.name = client.hostname;
        host.lastSeen = Math.max(host.lastSeen, ts);
      }
      return host;
    };

    // Seed from the full 24h history so disconnected top talkers remain visible.
    for (const sample of samples) {
      const ts = typeof sample.ts === 'number' ? sample.ts : 0;
      for (const client of sample.clients || []) {
        const host = ensure(client, ts);
        host.peak = Math.max(host.peak, rate(client, metric));
        host.combinedPeak = Math.max(host.combinedPeak, rate(client, 'down_kbps') + rate(client, 'up_kbps'));
      }
    }

    // Overlay the live snapshot so newly connected hosts appear immediately.
    for (const client of clients) {
      const host = ensure(client, nowTs);
      host.online = true;
      host.lastSeen = nowTs;
      host.peak = Math.max(host.peak, rate(client, metric));
      host.combinedPeak = Math.max(host.combinedPeak, rate(client, 'down_kbps') + rate(client, 'up_kbps'));
    }

    const ordered = Array.from(byKey.values()).sort((a, b) => b.peak - a.peak || b.combinedPeak - a.combinedPeak);
    const top = ordered.slice(0, MAX_CHART_HOSTS);
    const rest = ordered.slice(MAX_CHART_HOSTS);
    top.forEach((host, index) => {
      host.color = COLORS[index % COLORS.length];
    });
    if (rest.length === 0) return top;

    const other: HostInfo = {
      key: OTHER_KEY,
      chartKey: OTHER_CHART_KEY,
      name: `Other clients (${rest.length})`,
      color: '#94a3b8',
      peak: rest.reduce((sum, host) => sum + host.peak, 0),
      combinedPeak: rest.reduce((sum, host) => sum + host.combinedPeak, 0),
      online: rest.some((host) => host.online),
      lastSeen: rest.reduce((latest, host) => Math.max(latest, host.lastSeen), 0),
    };
    return [...top, other];
  }, [clients, samples, metric, nowTs]);

  const chartData = useMemo(() => {
    const topHosts = hosts.filter((host) => host.key !== OTHER_KEY);
    const hasOther = hosts.some((host) => host.key === OTHER_KEY);
    const byKey = new Map(topHosts.map((host) => [host.key, host]));
    return samples.map((sample) => {
      const row: Record<string, number | string> = {
        ts: sample.ts,
        time: chartTime(sample.ts, windowSeconds),
      };
      for (const host of topHosts) row[host.chartKey] = 0;
      if (hasOther) row[OTHER_CHART_KEY] = 0;
      for (const client of sample.clients || []) {
        const key = hostKey(client);
        const host = byKey.get(key);
        if (host) row[host.chartKey] = rate(client, metric);
        else if (hasOther) row[OTHER_CHART_KEY] = Number(row[OTHER_CHART_KEY] || 0) + rate(client, metric);
      }
      return row;
    });
  }, [samples, hosts, metric, windowSeconds]);

  const totalDown = clients.reduce((sum, client) => sum + rate(client, 'down_kbps'), 0);
  const totalUp = clients.reduce((sum, client) => sum + rate(client, 'up_kbps'), 0);

  const hogKeys = useMemo(() => {
    const cutoff = nowTs - HOG_WINDOW_SECONDS;
    const recent = samples.filter((sample) => sample.ts >= cutoff);
    // Include the live snapshot if the history poll has not caught up yet.
    const latest = recent.reduce((max, sample) => Math.max(max, sample.ts), 0);
    if (clients.length > 0 && nowTs - latest >= 30) {
      recent.push({ ts: nowTs, clients });
    }

    const counts = new Map<string, number>();
    for (const sample of recent) {
      const entries = (sample.clients || []).map((client) => ({
        key: hostKey(client),
        kbps: rate(client, 'down_kbps') + rate(client, 'up_kbps'),
      }));
      const total = entries.reduce((sum, entry) => sum + entry.kbps, 0);
      if (total <= 0) continue;
      for (const entry of entries) {
        if (entry.kbps > HOG_MIN_KBPS && entry.kbps / total > HOG_MIN_SHARE) {
          counts.set(entry.key, (counts.get(entry.key) || 0) + 1);
        }
      }
    }
    return new Set(
      Array.from(counts.entries())
        .filter(([, count]) => count >= HOG_MIN_SAMPLES)
        .map(([key]) => key),
    );
  }, [samples, clients, nowTs]);

  const ranked = useMemo(() => {
    return clients
      .map((client) => {
        const down = rate(client, 'down_kbps');
        const up = rate(client, 'up_kbps');
        const share = totalDown > 0 ? down / totalDown : 0;
        return { client, down, up, share, hog: hogKeys.has(hostKey(client)) };
      })
      .sort((a, b) => b.down - a.down);
  }, [clients, totalDown, hogKeys]);

  return (
    <section className="glass glass-panel cudy-section">
      <div className="cudy-section-head">
        <div className="cudy-section-title">
          <MonitorSmartphone color="#f472b6" />
          Connected clients
          <span className="cudy-count">{clients.length}</span>
        </div>
        <div className="cudy-head-tools">
          <div className="segmented">
            <button
              type="button"
              className={`segmented-btn ${metric === 'down_kbps' ? 'active' : ''}`}
              onClick={() => setMetric('down_kbps')}
            >
              Download
            </button>
            <button
              type="button"
              className={`segmented-btn ${metric === 'up_kbps' ? 'active' : ''}`}
              onClick={() => setMetric('up_kbps')}
            >
              Upload
            </button>
          </div>
          {truncated && (
            <span className="cudy-muted">
              showing {clients.length} of {totalClients ?? clients.length} (payload capped)
            </span>
          )}
        </div>
      </div>

      <div className="client-summary">
        <span className="cudy-muted">
          Live total <strong>{fmtKbps(totalDown)}</strong> down · <strong>{fmtKbps(totalUp)}</strong> up
        </span>
        <span className="cudy-muted">per-host history: {samples.length} samples over 24h · top {MAX_CHART_HOSTS} + Other</span>
      </div>

      {error ? (
        <div className="cudy-empty">{error}</div>
      ) : chartData.length > 1 ? (
        <div className="client-chart">
          <ResponsiveContainer width="100%" height={240}>
            <AreaChart data={chartData} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.08)" />
              <XAxis dataKey="time" stroke="#94a3b8" tick={{ fontSize: 11 }} minTickGap={24} />
              <YAxis stroke="#94a3b8" tick={{ fontSize: 11 }} tickFormatter={(value) => fmtKbps(Number(value))} width={72} />
              <Tooltip
                contentStyle={{ backgroundColor: '#1e293b', border: 'none', borderRadius: '8px', color: '#f8fafc' }}
                formatter={(value: unknown) => fmtKbps(Number(value))}
              />
              <Legend wrapperStyle={{ fontSize: '0.78rem' }} />
              {hosts.map((host) => (
                <Area
                  key={host.key}
                  type="monotone"
                  dataKey={host.chartKey}
                  name={host.key === OTHER_KEY ? host.name : displayName(host)}
                  stackId="clients"
                  stroke={host.color}
                  fill={host.color}
                  fillOpacity={0.18}
                  strokeWidth={2}
                  dot={false}
                  isAnimationActive={false}
                />
              ))}
            </AreaChart>
          </ResponsiveContainer>
        </div>
      ) : (
        <div className="cudy-empty">Collecting per-host history — the chart appears after two polls.</div>
      )}

      {ranked.length > 0 ? (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Hostname</th>
                <th>IP</th>
                <th>MAC</th>
                <th>Connection</th>
                <th className="num">Signal</th>
                <th>Internet</th>
                <th className="num">Down</th>
                <th className="num">Up</th>
                <th className="num">Share</th>
                <th className="num">Online</th>
              </tr>
            </thead>
            <tbody>
              {ranked.map(({ client, down, up, share, hog }) => (
                <tr key={hostKey(client)}>
                  <td>
                    <span className="client-name">
                      {hostName(client)}
                      {hog && (
                        <span
                          className="badge badge-hog"
                          title="Sustained hog: combined up+down above 15 Mbps and 60% share for at least 3 samples in the last 15 minutes"
                        >
                          <Flame size={12} /> Hog
                        </span>
                      )}
                    </span>
                  </td>
                  <td className="mono">{client.ip || '--'}</td>
                  <td className="mono">{client.mac || '--'}</td>
                  <td>{client.conn_type || '--'}</td>
                  <td className="num">{typeof client.signal === 'number' ? `${client.signal} dB` : '--'}</td>
                  <td>
                    <span className={`badge ${client.internet ? 'badge-good' : 'badge-bad'}`}>
                      {client.internet ? 'Online' : 'Blocked'}
                    </span>
                  </td>
                  <td className="num">{fmtKbps(down)}</td>
                  <td className="num">{fmtKbps(up)}</td>
                  <td className="num">{totalDown > 0 ? `${(share * 100).toFixed(0)}%` : '--'}</td>
                  <td className="num">{fmtDuration(client.online_seconds)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="cudy-empty">No client snapshot yet.</div>
      )}
    </section>
  );
};
