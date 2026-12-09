import { useEffect, useState } from 'react';
import { CudyCycleControls } from './CudyCycleEditor';
import type { CudyRouterTelemetry, EditableCudyCycle } from '../types';
import {
  formatWAN, fmtDuration, fmtRate, otherWANUnit, signalState, WAN_UNIT_BYTES,
  RSRP_SPEC, RSRQ_SPEC, RSSI_SPEC, RSSI_CSQ_SPEC, SINR_SPEC,
} from '../lib/cudy';
import type { WANUnit } from '../lib/cudy';
import './CudyV2Tab.css';

type AccountingView = 'billable' | 'wan' | 'night';
type Pace = { bytes_per_day?: number; night_bytes_per_day?: number; total_bytes_per_day?: number };

interface Day {
  start_ts: number;
  billable_bytes: number;
  night_bytes: number;
  total_bytes: number;
  missing_hours: number;
}

interface Device {
  mac: string;
  hostname: string;
  billable_bytes: number;
  night_bytes: number;
  total_wan_bytes: number;
  wan_share_pct: number;
  burn_bytes_day: number | null;
  billable_burn_bytes_day: number | null;
  night_burn_bytes_day: number | null;
}

interface Cycle extends EditableCudyCycle {
  billable_bytes: number | null;
  night_bytes: number | null;
  total_wan_bytes: number | null;
  remaining_bytes: number | null;
  projected_end_bytes: number | null;
  safe_daily_budget_bytes: number | null;
  cycle_average_bytes_day: number | null;
  forecast_status: 'collecting_baseline' | 'ready' | 'cap_reached';
  coverage_pct: number;
  burn: Pace;
  recent_24h: Pace;
  daily: Day[];
  device_usage?: { devices: Device[] };
}

interface Ledger {
  version: number;
  active_cycle: Cycle | null;
  cycles: Cycle[];
}

interface Diagnostics {
  total_bytes: number | null;
  current_bytes: number | null;
  monthly_bytes: number | null;
  firmware_counter_stalled: boolean | null;
}

const UNIT_KEY = 'pi-mix.cudy.v2.wan-unit';
const views: Record<AccountingView, string> = {
  billable: 'Billable Quota',
  wan: 'All Router WAN',
  night: 'Night Window Only',
};

function DataAmount({ bytes, unit, suffix = '' }: { bytes?: number | null; unit: WANUnit; suffix?: string }) {
  return <span className="wan-amount">
    <span>{formatWAN(bytes, unit)}{bytes != null && suffix}</span>
    {bytes != null && <small>{formatWAN(bytes, otherWANUnit(unit))}{suffix}</small>}
  </span>;
}

function quotaBar(label: string, used: number | null, allowance: number, unit: WANUnit) {
  const percentage = used == null ? null : used / allowance * 100;
  return <div className="wan-quota">
    <div className="wan-quota-label">{label}{percentage != null && <span>{percentage.toFixed(1)}%</span>}</div>
    <div className="wan-quota-values"><DataAmount bytes={used} unit={unit} /> / <DataAmount bytes={allowance} unit={unit} /></div>
    {percentage != null && <progress aria-label={label} className={percentage >= 100 ? 'wan-over' : ''} max={100} value={Math.min(100, percentage)} />}
  </div>;
}

function pace(p: Pace, view: AccountingView) {
  return view === 'wan' ? p.total_bytes_per_day : view === 'night' ? p.night_bytes_per_day : p.bytes_per_day;
}

function CycleKPIs({ cycle, unit, view }: { cycle: Cycle; unit: WANUnit; view: AccountingView }) {
  const night = cycle.night_window;
  const active = cycle.end_ts == null;
  return <div className="wan-kpis">
    <section className="glass glass-panel wan-kpi wan-plan">
      <h3>Used vs. Allowance</h3>
      {quotaBar('Billable quota', cycle.billable_bytes, cycle.allowance_bytes, unit)}
      {night.enabled && night.mode === 'separate_pool' && night.night_allowance_bytes != null &&
        quotaBar('Night allowance', cycle.night_bytes, night.night_allowance_bytes, unit)}
      {view !== 'billable' && <div className="wan-kpi-note">{views[view]} <DataAmount bytes={view === 'wan' ? cycle.total_wan_bytes : cycle.night_bytes} unit={unit} /></div>}
    </section>
    <section className="glass glass-panel wan-kpi">
      <h3>Remaining quota</h3>
      <DataAmount bytes={cycle.remaining_bytes} unit={unit} />
    </section>
    <section className="glass glass-panel wan-kpi">
      <h3>Cycle burn rate</h3>
      <DataAmount bytes={pace(cycle.burn, view)} unit={unit} suffix="/day" />
      <div className="wan-kpi-note">Target pace · Billable <DataAmount bytes={cycle.safe_daily_budget_bytes} unit={unit} suffix="/day" /></div>
      <div className="wan-kpi-note">Cycle average · Billable <DataAmount bytes={cycle.cycle_average_bytes_day} unit={unit} suffix="/day" /></div>
    </section>
    <section className="glass glass-panel wan-kpi">
      <h3>24h recent pace</h3>
      <DataAmount bytes={pace(cycle.recent_24h, view)} unit={unit} suffix="/day" />
    </section>
    <section className="glass glass-panel wan-kpi">
      <h3>{active ? 'Projected billable use' : 'Closing billable use'}</h3>
      {!active ? <DataAmount bytes={cycle.billable_bytes} unit={unit} /> :
        cycle.forecast_status === 'collecting_baseline' ? <p>Collecting baseline</p> :
        cycle.forecast_status === 'cap_reached' ? <p>Cap reached</p> :
        <DataAmount bytes={cycle.projected_end_bytes} unit={unit} />}
    </section>
    <section className="glass glass-panel wan-kpi">
      <h3>Telemetry coverage</h3>
      <span className="wan-coverage">{cycle.coverage_pct.toFixed(1)}%</span>
    </section>
  </div>;
}

function DailyChart({ cycle, unit, view }: { cycle: Cycle; unit: WANUnit; view: AccountingView }) {
  const date = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', timeZone: cycle.timezone || 'Africa/Tripoli' });
  const peak = Math.max(WAN_UNIT_BYTES[unit], ...cycle.daily.map(day => day.total_bytes));
  const scale = Math.ceil(peak / WAN_UNIT_BYTES[unit]) * WAN_UNIT_BYTES[unit];
  return <section className="glass glass-panel wan-section" aria-label="Daily WAN usage">
    <h2>Daily WAN usage</h2>
    <div className="wan-chart-legend">
      <span><i className="wan-billable" /> {view === 'billable' ? 'Billable usage' : 'Daytime usage'}</span>
      <span><i className="wan-night" /> {view === 'billable' ? 'Discounted night usage' : 'Night Window'}</span>
      <span><i className="wan-gap" /> Missing collector hours</span>
    </div>
    {cycle.daily.length ? <div className="wan-chart" data-accounting-view={view}>
      <div className="wan-axis" aria-hidden="true">{[1, .75, .5, .25, 0].map(tick =>
        <span key={tick}>{formatWAN(scale * tick, unit)}</span>)}</div>
      <div className="wan-chart-scroll">
        <div className="wan-chart-days">
          {cycle.daily.map((day, index) => {
            const label = date.format(day.start_ts * 1000);
            const summary = [
              label, `Billable ${formatWAN(day.billable_bytes, unit)}`, `Night ${formatWAN(day.night_bytes, unit)}`,
              `Total ${formatWAN(day.total_bytes, unit)} (${formatWAN(day.total_bytes, otherWANUnit(unit))})`,
              `${day.missing_hours.toFixed(2)} hours missing`,
            ].join(' · ');
            return <div key={day.start_ts} className="wan-chart-day" tabIndex={0} aria-label={summary} title={summary}>
              <div className="wan-bar">
                {day.missing_hours >= .01 && <div className="wan-gap wan-bar-gap" />}
                <div className="wan-billable" style={{ height: `${(view === 'billable' ? day.billable_bytes : day.total_bytes - day.night_bytes) * 100 / scale}%` }} />
                <div className="wan-night" style={{ height: `${(view === 'billable' ? day.total_bytes - day.billable_bytes : day.night_bytes) * 100 / scale}%` }} />
              </div>
              <span className="wan-day-label">{(cycle.daily.length <= 8 || index % 4 === 0) ? label : ''}</span>
            </div>;
          })}
        </div>
      </div>
    </div> : <p className="cudy-muted">No elapsed days in this cycle.</p>}
  </section>;
}

function DeviceTable({ cycle, unit, view }: { cycle: Cycle; unit: WANUnit; view: AccountingView }) {
  const bytes = (device: Device) => view === 'billable' ? device.billable_bytes :
    view === 'night' ? device.night_bytes : device.total_wan_bytes;
  const daily = (device: Device) => view === 'billable' ? device.billable_burn_bytes_day :
    view === 'night' ? device.night_burn_bytes_day : device.burn_bytes_day;
  const devices = [...(cycle.device_usage?.devices ?? [])].sort((a, b) => bytes(b) - bytes(a));
  return <section className="glass glass-panel wan-section">
    <h2>Per-device usage</h2>
    {devices.length > 0 ? <div className="table-wrap"><table className="data-table wan-device-table">
      <thead><tr><th>Device</th><th className="num">Billable</th><th className="num">Night Window</th>
        <th className="num">Total WAN</th><th className="num">WAN share</th><th className="num">Daily burn · {views[view]}</th></tr></thead>
      <tbody>{devices.map(device => <tr key={device.mac}>
        <th scope="row">{device.mac === 'UNATTRIBUTED' ? 'Unattributed WAN' : device.hostname || device.mac}
          {device.hostname != '' && <small>{device.mac}</small>}</th>
        <td className="num"><DataAmount bytes={device.billable_bytes} unit={unit} /></td>
        <td className="num"><DataAmount bytes={device.night_bytes} unit={unit} /></td>
        <td className="num"><DataAmount bytes={device.total_wan_bytes} unit={unit} /></td>
        <td className="num">{device.wan_share_pct.toFixed(1)}%</td>
        <td className="num"><DataAmount bytes={daily(device)} unit={unit} suffix="/day" /></td>
      </tr>)}</tbody>
    </table></div> : <p className="cudy-muted">No device usage recorded for this cycle.</p>}
  </section>;
}

type Router = CudyRouterTelemetry & { pcc?: string; scc?: string[] };

function RouterPanels({ router, diagnostics, unit }: { router?: Router; diagnostics?: Diagnostics; unit: WANUnit }) {
  const signals = [
    [RSRP_SPEC, router?.rsrp], [RSRQ_SPEC, router?.rsrq],
    [router?.rssi_unit === 'CSQ' ? RSSI_CSQ_SPEC : RSSI_SPEC, router?.rssi],
    [SINR_SPEC, router?.sinr],
  ] as const;
  const interfaces = [['cellular', 'Cellular WAN'], ['lan', 'LAN'], ['wlan24', '2.4 GHz Wi-Fi'], ['wlan5', '5 GHz Wi-Fi']];
  return <>
    <div className="wan-router">
      <section className="glass glass-panel wan-section">
        <h2>Cudy LT18 · RF &amp; modem</h2>
        <div className="wan-signals">{signals.map(([spec, value]) => {
          const signal = signalState(value, spec);
          return <div key={spec.label} className="wan-signal">
            <span>{spec.label}</span>
            <strong>{value == null ? '—' : `${value} ${spec.unit}`}</strong>
            <span className="wan-signal-badge" style={{ color: signal.color }}>{signal.label}</span>
          </div>;
        })}</div>
        <dl className="info-grid wan-rf-details">
          <div className="info-row"><dt>Band / CA</dt><dd>{[router?.band && `Band ${router.band}`, router?.ca_count && `${router.ca_count} carriers`].filter(Boolean).join(' · ') || '—'}</dd></div>
          <div className="info-row"><dt>Cell ID</dt><dd>{router?.cell_id || '—'}</dd></div>
          <div className="info-row"><dt>Modem uptime</dt><dd>{fmtDuration(router?.session_uptime)}</dd></div>
          {router?.pcc && <div className="info-row"><dt>Carriers</dt><dd>{[router.pcc, ...(router.scc ?? [])].join(' · ')}</dd></div>}
        </dl>
      </section>
      <section className="glass glass-panel wan-section">
        <h2>Interface traffic</h2>
        <div className="table-wrap"><table className="data-table wan-interface-table">
          <thead><tr><th>Interface</th><th className="num">RX counter / rate</th><th className="num">TX counter / rate</th></tr></thead>
          <tbody>{interfaces.map(([id, label]) => {
            const iface = router?.interfaces[id];
            return <tr key={id}><th scope="row">{label}</th>
              <td className="num"><DataAmount bytes={iface?.rx_bytes} unit={unit} /><small>{fmtRate(iface?.rx_bytes_per_second)}</small></td>
              <td className="num"><DataAmount bytes={iface?.tx_bytes} unit={unit} /><small>{fmtRate(iface?.tx_bytes_per_second)}</small></td>
            </tr>;
          })}</tbody>
        </table></div>
      </section>
    </div>
    <details className="glass glass-panel wan-section wan-diagnostics">
      <summary>Router firmware diagnostics</summary>
      <p className="cudy-muted">{diagnostics?.firmware_counter_stalled === true ?
        'Firmware total counter stalled while cellular WAN grew.' :
        diagnostics?.firmware_counter_stalled === false ? 'Firmware counter stall not detected.' : 'Waiting for counter observations.'}</p>
      <dl className="info-grid">{([
        ['Lifetime counter', diagnostics?.total_bytes], ['Monthly counter', diagnostics?.monthly_bytes],
        ['Current session counter', diagnostics?.current_bytes],
      ] as const).map(([label, bytes]) => <div className="info-row" key={label}>
        <dt>{label}</dt><dd><DataAmount bytes={bytes} unit={unit} /></dd>
      </div>)}</dl>
    </details>
  </>;
}

export function CudyV2Tab() {
  const [unit, setUnit] = useState<WANUnit>(() => localStorage.getItem(UNIT_KEY) === 'GB' ? 'GB' : 'GiB');
  const [view, setView] = useState<AccountingView>('billable');
  const [selection, setSelection] = useState('');
  const [ledger, setLedger] = useState<Ledger>();
  const [router, setRouter] = useState<Router>();
  const [diagnostics, setDiagnostics] = useState<Diagnostics>();
  const [error, setError] = useState(false);
  const [cycleRevision, setCycleRevision] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    async function get<T>(path: string): Promise<T> {
      const response = await fetch(path, { signal: controller.signal, cache: 'no-store' });
      if (!response.ok) throw new Error(path);
      return response.json();
    }
    const load = () => {
      void get<Ledger>('/api/cudy/cycles')
        .then(data => { if (!controller.signal.aborted) { setLedger(data); setError(false); } })
        .catch(() => { if (!controller.signal.aborted) setError(true); });
      void get<Router>('/api/cudy/router')
        .then(data => { if (!controller.signal.aborted) setRouter(data); }).catch(() => {});
      void get<{ firmware_diagnostics: Diagnostics }>('/api/cudy/usage')
        .then(data => { if (!controller.signal.aborted) setDiagnostics(data.firmware_diagnostics); }).catch(() => {});
    };
    load();
    const timer = setInterval(load, 60_000);
    return () => { controller.abort(); clearInterval(timer); };
  }, [cycleRevision]);

  const cycle = selection ? ledger?.cycles.find(item => item.id === selection) : ledger?.active_cycle;
  const night = cycle?.night_window;
  const switchUnit = (value: WANUnit) => { setUnit(value); localStorage.setItem(UNIT_KEY, value); };

  return <div className="cudy-v2">
    <section className="glass glass-panel wan-section wan-toolbar" aria-label="WAN accounting controls">
      <h2>Router &amp; billing cycles</h2>
      <div className="wan-controls">
        <label>Cycle<select value={selection} onChange={event => setSelection(event.target.value)}>
          <option value="">Active{ledger?.active_cycle ? ` · ${ledger.active_cycle.label}` : ''}</option>
          {ledger?.cycles.filter(item => item.end_ts != null).map(item =>
            <option key={item.id} value={item.id}>{item.label}</option>)}
        </select></label>
        <label>Accounting view<select value={view} onChange={event => setView(event.target.value as AccountingView)}>
          {Object.entries(views).map(([id, name]) => <option key={id} value={id}>{name}</option>)}
        </select></label>
        <div className="wan-unit-toggle" role="group" aria-label="WAN units">
          <button type="button" aria-pressed={unit === 'GB'} onClick={() => switchUnit('GB')}>GB (1000³)</button>
          <button type="button" aria-pressed={unit === 'GiB'} onClick={() => switchUnit('GiB')}>GiB (1024³)</button>
        </div>
      </div>
      {ledger && <CudyCycleControls cycle={cycle} active={ledger.active_cycle} version={ledger.version} unit={unit}
        onSaved={(id, isActive) => { setSelection(isActive ? '' : id); setCycleRevision(revision => revision + 1); }} />}
    </section>
    {error && <p role="status" className="cudy-muted">Unable to refresh billing cycles.</p>}
    {cycle ? <>
      {night?.enabled && <p className="cudy-muted wan-night-label">Night Window {night.start_time}–{night.end_time} {cycle.timezone || 'Africa/Tripoli'} · {night.mode === 'separate_pool' ? 'Separate pool' : `${night.discount_pct ?? 100}% discount`}</p>}
      <CycleKPIs cycle={cycle} unit={unit} view={view} />
      <DailyChart cycle={cycle} unit={unit} view={view} />
      <DeviceTable cycle={cycle} unit={unit} view={view} />
    </> : !error && <p role="status" className="cudy-muted">{ledger ? 'No cycle selected.' : 'Loading billing cycles…'}</p>}
    <RouterPanels router={router} diagnostics={diagnostics} unit={unit} />
  </div>;
}
