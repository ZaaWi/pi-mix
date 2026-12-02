import React, { useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  Gauge,
  Globe,
  Router,
  Signal,
  Users,
} from 'lucide-react';
import { SensorCard } from './SensorCard';
import { HistoryCharts, MetricConfig } from './HistoryCharts';
import { CudyClientsPanel } from './CudyClientsPanel';
import { CudyCorrelation } from './CudyCorrelation';
import { CudyRadioPanel } from './CudyRadioPanel';
import { CudyTimeline } from './CudyTimeline';
import { CudyUsagePanel } from './CudyUsagePanel';
import { CudyDeviceUsagePanel } from './CudyDeviceUsagePanel';
import { CudyEvent, CudyEventSummary, CudyInterfaceStats, CudyState } from '../types';
import { fmtBytes, fmtCount, fmtDuration, fmtRate } from '../lib/cudy';

interface CudyTabProps {
  cudy?: CudyState;
  liveEvents?: CudyEvent[];
}

// Metric groups shown in the shared history chart. Counter series use
// agg="last" + rate so the chart plots bytes/s instead of a bucket average.
const CUDY_METRICS: Record<string, MetricConfig> = {
  'sensor_cudy_rsrp': { label: 'RSRP', color: '#38bdf8', unit: 'dBm', group: 'Signal' },
  'sensor_cudy_rsrq': { label: 'RSRQ', color: '#818cf8', unit: 'dB', group: 'Signal' },
  'sensor_cudy_sinr': { label: 'SINR', color: '#a78bfa', unit: 'dB', group: 'Signal' },
  'sensor_cudy_rssi': { label: 'RSSI', color: '#c084fc', unit: 'CSQ', group: 'Signal' },

  'sensor_cudy_band': { label: 'Band', color: '#fbbf24', agg: 'max', step: true, group: 'Link' },
  'sensor_cudy_connected': { label: 'Connected (1/0)', color: '#34d399', agg: 'max', step: true, group: 'Link' },
  'sensor_cudy_pcid': { label: 'PCI', color: '#f472b6', agg: 'last', step: true, group: 'Link' },
  'sensor_cudy_cell_id_num': { label: 'Cell ID', color: '#fb7185', agg: 'last', step: true, group: 'Link' },
  'sensor_cudy_ca_count': { label: 'Carrier aggregation count', color: '#22d3ee', agg: 'max', step: true, group: 'Link' },
  'sensor_cudy_scc_count': { label: 'SCC count', color: '#2dd4bf', agg: 'max', step: true, group: 'Link' },
  'sensor_cudy_dl_bandwidth': { label: 'Download bandwidth', color: '#22d3ee', unit: 'MHz', agg: 'max', group: 'Link' },
  'sensor_cudy_ul_bandwidth': { label: 'Upload bandwidth', color: '#2dd4bf', unit: 'MHz', agg: 'max', group: 'Link' },

  'sensor_cudy_clients_count': { label: 'Connected clients', color: '#f472b6', agg: 'max', group: 'Clients' },

  'sensor_cudy_cellular_rx_bytes': { label: 'Cellular download', color: '#38bdf8', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_cellular_tx_bytes': { label: 'Cellular upload', color: '#818cf8', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_lan_rx_bytes': { label: 'LAN download', color: '#34d399', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_lan_tx_bytes': { label: 'LAN upload', color: '#fbbf24', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_wlan24_rx_bytes': { label: 'WLAN 2.4G download', color: '#22d3ee', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_wlan24_tx_bytes': { label: 'WLAN 2.4G upload', color: '#f472b6', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_wlan5_rx_bytes': { label: 'WLAN 5G download', color: '#2dd4bf', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_wlan5_tx_bytes': { label: 'WLAN 5G upload', color: '#fb7185', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  // Legacy WLAN names retained so pre-canonical history stays selectable.
  'sensor_cudy_wn001_rx_bytes': { label: 'WLAN 2.4G download (legacy)', color: '#0e7490', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_wn001_tx_bytes': { label: 'WLAN 2.4G upload (legacy)', color: '#9d174d', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_1_rx_bytes': { label: 'WLAN 5G download (legacy)', color: '#0f766e', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },
  'sensor_cudy_1_tx_bytes': { label: 'WLAN 5G upload (legacy)', color: '#be123c', agg: 'last', rate: true, unit: 'B/s', format: fmtRate, group: 'Traffic' },

  'sensor_cudy_current_bytes': { label: 'Session traffic', color: '#fbbf24', agg: 'last', unit: 'B', format: fmtBytes, group: 'Usage' },
  'sensor_cudy_session_traffic_bytes': { label: 'Modem session traffic', color: '#fb7185', agg: 'last', unit: 'B', format: fmtBytes, group: 'Usage' },
  'sensor_cudy_monthly_bytes': { label: 'Router monthly counter', color: '#38bdf8', agg: 'last', unit: 'B', format: fmtBytes, group: 'Usage' },
  'sensor_cudy_total_bytes': { label: 'Total traffic', color: '#a78bfa', agg: 'last', unit: 'B', format: fmtBytes, group: 'Usage' },
};

const interfaceLabel = (name: string, stats?: CudyInterfaceStats): string => {
  // The collector now publishes canonical wlan24/wlan5 keys with a label.
  if (stats?.label) return stats.label;
  if (name === '~${WN001}' || name === 'wn001' || name === 'wlan24') return 'WLAN 2.4G';
  if (name === '1' || name === 'wlan5') return 'WLAN 5G';
  return name;
};

const cleanSsid = (value?: string | null): string => {
  const trimmed = (value || '').trim();
  // LuCI sometimes leaks the unexpanded firmware template token as the SSID.
  if (!trimmed || /^~?\$\{WN\d+\}$/i.test(trimmed)) return '--';
  return trimmed;
};

const eventKey = (event: CudyEvent): string =>
  event.id || `${event.kind || 'event'}-${event.ts || 0}`;

export const CudyTab: React.FC<CudyTabProps> = ({ cudy, liveEvents = [] }) => {
  const cellular = cudy?.cellular || {};
  const usage = cudy?.usage || {};
  const usageConfig = cudy?.usage_config || {};
  const clientsState = cudy?.clients;
  const clients = useMemo(() => clientsState?.clients || [], [clientsState]);
  const system = cudy?.system as { firmware?: string; local_time?: string; uptime_seconds?: number } | undefined;
  const mesh = cudy?.mesh as { device_name?: string; mesh_units?: string; role?: string } | undefined;
  const meshNodes = cudy?.mesh_nodes as { nodes?: unknown[]; count?: number } | undefined;
  const lan = cudy?.lan as { ip?: string; mac?: string } | undefined;
  const wireless = cudy?.wireless;
  const wan = cudy?.wan;
  const interfaces = cudy?.interfaces;

  const [storedEvents, setStoredEvents] = useState<CudyEvent[]>([]);
  const [eventSummary, setEventSummary] = useState<CudyEventSummary>({});

  useEffect(() => {
    const controller = new AbortController();
    const load = async () => {
      try {
        const since = Math.floor(Date.now() / 1000) - 30 * 24 * 3600;
        const res = await fetch(`/api/cudy/events?since=${since}&limit=1000`, { signal: controller.signal });
        if (!res.ok) return;
        const json: { events?: CudyEvent[]; summary?: CudyEventSummary } = await res.json();
        if (!controller.signal.aborted) {
          setStoredEvents(json.events || []);
          setEventSummary(json.summary || {});
        }
      } catch {
        /* the timeline is optional; SSE events still merge in */
      }
    };
    load();
    const interval = setInterval(load, 60000);
    return () => {
      controller.abort();
      clearInterval(interval);
    };
  }, []);

  const events = useMemo(() => {
    const byId = new Map<string, CudyEvent>();
    for (const event of storedEvents) byId.set(eventKey(event), event);
    for (const event of liveEvents) byId.set(eventKey(event), event);
    return Array.from(byId.values()).sort((a, b) => (b.ts || 0) - (a.ts || 0));
  }, [storedEvents, liveEvents]);

  const ifaceTs = typeof interfaces?.ts === 'number' ? interfaces.ts : 0;
  const ifaceEntries = useMemo(() => {
    const entries: [string, CudyInterfaceStats][] = [];
    if (interfaces) {
      for (const [name, stats] of Object.entries(interfaces)) {
        if (name === 'ts' || typeof stats !== 'object' || stats === null) continue;
        entries.push([name, stats as CudyInterfaceStats]);
      }
    }
    return entries.sort((a, b) => interfaceLabel(a[0], a[1]).localeCompare(interfaceLabel(b[0], b[1])));
  }, [interfaces]);

  // Live throughput derived from consecutive retained interface snapshots.
  const prevSnapshot = useRef<{ ts: number; stats: Record<string, CudyInterfaceStats> } | null>(null);
  const [ifaceRates, setIfaceRates] = useState<Record<string, { rx: number; tx: number }>>({});

  useEffect(() => {
    if (!ifaceTs || ifaceEntries.length === 0) return;
    const prev = prevSnapshot.current;
    if (prev && ifaceTs > prev.ts) {
      const dt = ifaceTs - prev.ts;
      const next: Record<string, { rx: number; tx: number }> = {};
      for (const [name, stats] of ifaceEntries) {
        const before = prev.stats[name];
        if (!before) continue;
        const rx = (stats.rxbytes ?? 0) - (before.rxbytes ?? 0);
        const tx = (stats.txbytes ?? 0) - (before.txbytes ?? 0);
        // A negative delta means the counter reset; report zero instead.
        next[name] = { rx: rx >= 0 ? rx / dt : 0, tx: tx >= 0 ? tx / dt : 0 };
      }
      setIfaceRates(next);
    }
    const snapshot: Record<string, CudyInterfaceStats> = {};
    for (const [name, stats] of ifaceEntries) snapshot[name] = stats;
    prevSnapshot.current = { ts: ifaceTs, stats: snapshot };
  }, [ifaceTs, ifaceEntries]);

  const wired = clients.filter(c => (c.conn_type || '').toLowerCase().includes('wired')).length;
  const wirelessClients = clients.length - wired;
  const clientTotal = clientsState?.total_clients ?? clientsState?.count ?? clients.length;
  const caCount = cellular.ca_count ?? (cellular.pcc ? 1 + (cellular.scc_count ?? 0) : 0);

  return (
    <div className="cudy-tab">
      <div className="grid">
        <SensorCard
          title="4G Link"
          icon={<Signal color={cellular.connected ? '#34d399' : '#f87171'} />}
          value={cellular.connected ? 'Online' : 'Offline'}
          unit=""
          isPulse={false}
          subText={[cellular.network_type, cellular.band ? `Band ${cellular.band}` : '', caCount > 0 ? `${caCount}CA` : ''].filter(Boolean).join(' · ') || 'Waiting for router state'}
        />
        <SensorCard
          title="Signal"
          icon={<Activity color="#38bdf8" />}
          value={cellular.rsrp ?? '--'}
          unit="dBm"
          isPulse={false}
          subText={`RSRQ ${cellular.rsrq ?? '--'} dB · SINR ${cellular.sinr ?? '--'} dB`}
        />
        <SensorCard
          title="Clients"
          icon={<Users color="#f472b6" />}
          value={fmtCount(clientTotal)}
          unit=""
          isPulse={false}
          subText={`${wired} wired · ${wirelessClients} Wi-Fi`}
        />
        <SensorCard
          title="Public IP"
          icon={<Globe color="#22d3ee" />}
          value={cellular.public_ip || '--'}
          unit=""
          isPulse={false}
          compact
          subText={lan?.ip ? `LAN ${lan.ip}` : `Mode ${cellular.mode ?? '--'}`}
        />
        <SensorCard
          title="PCC bandwidth"
          icon={<Gauge color="#fbbf24" />}
          value={cellular.dl_bandwidth_mhz ? `${cellular.dl_bandwidth_mhz} / ${cellular.ul_bandwidth_mhz ?? '--'}` : '--'}
          unit="MHz DL / UL"
          isPulse={false}
          subText={`Mode ${cellular.mode ?? '--'} · ${caCount > 0 ? `${caCount}CA` : 'no CA'} · PCC ${cellular.pcc ?? '--'}`}
        />
        <SensorCard
          title="Ethernet WAN"
          icon={<Router color="#22d3ee" />}
          value={wan ? (wan.connected ? 'Connected' : 'Standby') : '--'}
          unit=""
          isPulse={false}
          subText={wan ? [wan.protocol, wan.status_word].filter(Boolean).join(' · ') || 'WAN snapshot available' : 'Waiting for WAN state'}
        />
        <SensorCard
          title="Uptime"
          icon={<Router color="#a78bfa" />}
          value={fmtDuration(system?.uptime_seconds)}
          unit=""
          isPulse={false}
          subText={system?.firmware ? `Firmware ${system.firmware}` : 'Waiting for system state'}
        />
      </div>

      <CudyRadioPanel
        cellular={cellular}
        interfaces={interfaces}
        cellSinceTs={eventSummary.cell_since_ts}
        simSlot={usageConfig.sim_slot}
      />
      <CudyUsagePanel usage={usage} config={usageConfig} cellular={cellular} />
      <CudyDeviceUsagePanel />
      <CudyClientsPanel clients={clients} totalClients={clientTotal} truncated={clientsState?.truncated} />
      <CudyCorrelation />
      <CudyTimeline events={events} cellular={cellular} summary={eventSummary} />

      <section className="glass glass-panel cudy-section">
        <div className="cudy-section-head">
          <div className="cudy-section-title">
            <Router color="#a78bfa" />
            Network interfaces
          </div>
          <span className="cudy-muted">cumulative counters · live rate from consecutive snapshots</span>
        </div>
        {ifaceEntries.length > 0 ? (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Interface</th>
                  <th className="num">RX</th>
                  <th className="num">TX</th>
                  <th className="num">RX pkts</th>
                  <th className="num">TX pkts</th>
                  <th className="num">RX errs</th>
                  <th className="num">TX errs</th>
                  <th className="num">RX/s</th>
                  <th className="num">TX/s</th>
                </tr>
              </thead>
              <tbody>
                {ifaceEntries.map(([name, stats]) => (
                  <tr key={name}>
                    <td>{interfaceLabel(name, stats)}</td>
                    <td className="num">{fmtBytes(stats.rxbytes)}</td>
                    <td className="num">{fmtBytes(stats.txbytes)}</td>
                    <td className="num">{fmtCount(stats.rxpkts)}</td>
                    <td className="num">{fmtCount(stats.txpkts)}</td>
                    <td className="num" title={`RX drops: ${fmtCount(stats.rxdrop)}`}>{fmtCount(stats.rxerrs)}</td>
                    <td className="num" title={`TX drops: ${fmtCount(stats.txdrop)}`}>{fmtCount(stats.txerrs)}</td>
                    <td className="num">{fmtRate(ifaceRates[name]?.rx)}</td>
                    <td className="num">{fmtRate(ifaceRates[name]?.tx)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <div className="cudy-empty">No interface snapshot yet.</div>
        )}
      </section>

      <section className="glass glass-panel cudy-section">
        <div className="cudy-section-head">
          <div className="cudy-section-title">
            <Router color="#34d399" />
            Router details
          </div>
          {system?.local_time && <span className="cudy-muted">router time {system.local_time}</span>}
        </div>
        <dl className="info-grid">
          <div className="info-row"><dt>Device</dt><dd>{mesh?.device_name || '--'}</dd></div>
          <div className="info-row"><dt>Role</dt><dd>{mesh?.role || '--'}</dd></div>
          <div className="info-row"><dt>Mesh units</dt><dd>{mesh?.mesh_units || '--'}</dd></div>
          <div className="info-row"><dt>Mesh nodes</dt><dd>{fmtCount(meshNodes?.count ?? meshNodes?.nodes?.length)}</dd></div>
          <div className="info-row"><dt>SSID 2.4G</dt><dd>{cleanSsid(wireless?.wlan24?.ssid ?? wireless?.ssid)}</dd></div>
          <div className="info-row"><dt>SSID 5G</dt><dd>{cleanSsid(wireless?.wlan5?.ssid)}</dd></div>
          <div className="info-row"><dt>Wi-Fi channel</dt><dd>{[wireless?.wlan24?.channel, wireless?.wlan5?.channel].filter(Boolean).join(' · ') || wireless?.channel || '--'}</dd></div>
          <div className="info-row"><dt>LAN IP</dt><dd className="mono">{lan?.ip || '--'}</dd></div>
          <div className="info-row"><dt>LAN MAC</dt><dd className="mono">{lan?.mac || '--'}</dd></div>
          <div className="info-row"><dt>Firmware</dt><dd>{system?.firmware || '--'}</dd></div>
          <div className="info-row">
            <dt>Ethernet WAN</dt>
            <dd>
              {wan
                ? `${wan.connected ? 'Connected' : 'Standby'}${wan.status_word ? ` · ${wan.status_word}` : ''}${wan.protocol ? ` · ${wan.protocol}` : ''}`
                : '--'}
            </dd>
          </div>
          <div className="info-row"><dt>Mobile link</dt><dd>{cellular.network_type || '--'}</dd></div>
          <div className="info-row"><dt>SIM</dt><dd>{cellular.sim || (usageConfig.sim_slot ? `SIM ${usageConfig.sim_slot}` : '--')}</dd></div>
          <div className="info-row"><dt>Public IP</dt><dd className="mono">{cellular.public_ip || '--'}</dd></div>
        </dl>
      </section>

      <HistoryCharts
        metrics={CUDY_METRICS}
        defaultMetric="sensor_cudy_rsrp"
        title="Cudy Router History"
      />
    </div>
  );
};
