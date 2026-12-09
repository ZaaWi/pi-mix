import { useEffect, useState } from 'react';
import { Database } from 'lucide-react';
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { CudyCycleControls } from './CudyCycleEditor';
import type { CudyCellular, CudyCycle, CudyCycleLedger, CudyUsage, CudyUsageConfig } from '../types';
import { fmtGiB, GB, readNumber } from '../lib/cudy';
import { CudyDeviceUsagePanel } from './CudyDeviceUsagePanel';

function cycleDate(ts: number, timezone: string, options: Intl.DateTimeFormatOptions) {
  return new Intl.DateTimeFormat(undefined, { ...options, timeZone: timezone }).format(ts * 1000);
}

function CycleChart({ cycle }: { cycle: CudyCycle }) {
  if (!cycle.daily.length) return <p className="cudy-empty">No daily WAN observations are retained for this cycle.</p>;
  const first = cycle.daily[0].start_ts;
  const dayIndex = (ts: number) => Math.round((ts - first) / 86400);
  const usageByDay = new Map(cycle.daily.map(day => [dayIndex(day.start_ts), day.used_bytes / GB]));
  const days = Array.from({ length: dayIndex(cycle.daily[cycle.daily.length - 1].start_ts) + 1 }, (_, index) => ({
    label: cycleDate(first + index * 86400 + 43200, cycle.timezone, { month: 'short', day: 'numeric' }),
    gib: usageByDay.get(index),
  }));
  return (
    <div className="cudy-cycle-chart" role="img" aria-label={`Daily WAN usage in GiB for ${cycle.label}`}>
      <ResponsiveContainer key={cycle.id} width="100%" height={205}>
        <BarChart data={days} margin={{ top: 8, right: 10, bottom: 0, left: 0 }}>
          <CartesianGrid vertical={false} stroke="rgba(148, 163, 184, .2)" />
          <XAxis dataKey="label" minTickGap={18} tick={{ fill: '#94a3b8', fontSize: 11 }} />
          <YAxis width={38} tick={{ fill: '#94a3b8', fontSize: 11 }} />
          <Tooltip formatter={value => [`${Number(value).toFixed(2)} GiB`, 'WAN usage']}
            contentStyle={{ background: '#101b2d', borderColor: '#475569', borderRadius: '.5rem' }}
            cursor={{ fill: 'rgba(56, 189, 248, .1)' }} />
          <Bar dataKey="gib" name="WAN usage" fill="#38bdf8" maxBarSize={28} radius={[3, 3, 0, 0]} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}

function CycleStats({ cycle }: { cycle: CudyCycle }) {
  const { used_bytes: used, allowance_bytes: allowance } = cycle;
  const closed = cycle.end_ts != null;
  const percent = used == null ? null : 100 * used / allowance;
  const rate = cycle.burn.bytes_per_day;
  const remaining = cycle.days_remaining;
  const status = cycle.forecast_status;
  const forecast = closed ? fmtGiB(used) : status === 'cap_reached' ? 'Cap reached' :
    status === 'warming_up' ? 'Warming up' : fmtGiB(cycle.projected_end_bytes);
  return <>
    <div className="cycle-usage">
      <div><span className="usage-label">Used / allowance</span><strong>{fmtGiB(used)} / {fmtGiB(allowance)}</strong></div>
      <span className="cycle-percent">{percent == null ? 'Awaiting usage' : `${percent.toFixed(1)}%`}</span>
    </div>
    {percent != null && <progress className={percent >= 100 ? 'cycle-progress is-over' : 'cycle-progress'}
      max={100} value={Math.min(100, percent)} aria-label="Cycle allowance used" />}
    <p className="cudy-muted cycle-period">
      {cycleDate(cycle.start_ts, cycle.timezone, { dateStyle: 'medium', timeStyle: 'short' })}
      {closed && cycle.end_ts != null && <> to {cycleDate(cycle.end_ts, cycle.timezone, { dateStyle: 'medium', timeStyle: 'short' })}</>}
      {' · '}{cycle.timezone} · {cycle.coverage_pct.toFixed(1)}% measured coverage
    </p>
    <div className="usage-grid">
      <div className="usage-item"><span className="usage-label">Cycle-scoped burn rate</span>
        <span className="usage-value">{rate == null ? '—' : `${fmtGiB(rate)}/day`}</span>
        <span className="usage-hint">Last {Math.min(7, (cycle.burn.end - cycle.burn.start) / 86400).toFixed(1)} days of the cycle</span>
      </div>
      <div className="usage-item"><span className="usage-label">{closed ? 'Closing usage' : 'Projected end-of-cycle usage'}</span>
        <span className="usage-value">{forecast}</span>
        <span className="usage-hint">{closed ? (cycle.usage_source ? `Source ${cycle.usage_source}` : 'Closing total unavailable') :
          status === 'warming_up' ? 'Forecast needs 4 measured hours' :
            status === 'cap_reached' ? 'The allowance was used' : 'At the measured burn rate'}</span>
      </div>
      <div className="usage-item"><span className="usage-label">Days remaining</span>
        <span className="usage-value">{closed ? 'Closed' : `${remaining.toFixed(1)} days`}</span>
        {!closed && cycle.estimated_end_ts != null && <span className="usage-hint">
          Estimated end {cycleDate(cycle.estimated_end_ts, cycle.timezone, { month: 'short', day: 'numeric' })}
        </span>}
      </div>
    </div>
    <div className="cudy-subsection">
      <h3 className="cudy-subtitle">Daily WAN usage (GiB)</h3>
      <CycleChart cycle={cycle} />
      {cycle.daily_unallocated_bytes > 0 && <p className="cudy-muted">
        {fmtGiB(cycle.daily_unallocated_bytes)} spans gaps in telemetry and is included only in the cycle total.
      </p>}
    </div>
  </>;
}

export function CudyUsagePanel({ usage, config, cellular }: {
  usage?: CudyUsage;
  config?: CudyUsageConfig;
  cellular?: CudyCellular;
}) {
  const [ledger, setLedger] = useState<CudyCycleLedger>();
  const [selectedID, setSelectedID] = useState('');
  const [error, setError] = useState('');
  const [cycleRevision, setCycleRevision] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      try {
        const response = await fetch('/api/cudy/cycles', { signal: controller.signal, cache: 'no-store' });
        if (!response.ok) throw new Error('Billing cycle history is unavailable.');
        const data: CudyCycleLedger = await response.json();
        if (!controller.signal.aborted) {
          setLedger(data);
          setError('');
        }
      } catch {
        if (!controller.signal.aborted) setError('Billing cycle history is unavailable.');
      }
    }
    void load();
    const timer = setInterval(load, 60000);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, [cycleRevision]);

  const active = ledger?.active_cycle;
  const historical = ledger?.cycles.filter(cycle => cycle.end_ts != null) ?? [];
  const selected = historical.find(cycle => cycle.id === selectedID);
  const cycle = selected ?? active;
  const shortLabel = (label: string) => label.replace(/ · [\d.]+ GiB$/, '');
  const firmware = [
    ['Modem session', readNumber(cellular?.session_traffic_bytes) ?? readNumber(usage?.current_bytes)],
    ['Router monthly counter', readNumber(config?.monthly_used_bytes) ?? readNumber(usage?.monthly_bytes)],
    ['Router lifetime counter', readNumber(config?.total_used_bytes) ?? readNumber(usage?.total_bytes)],
    ['Router monthly allowance', readNumber(config?.monthly_allowance_bytes)],
    ['Router monthly limit', readNumber(config?.monthly_limit_bytes)],
  ] as const;

  return <>
    <section className="glass glass-panel cudy-section" aria-labelledby="cudy-cycle-title">
      <div className="cudy-section-head cudy-cycle-header">
        <h2 className="cudy-section-title" id="cudy-cycle-title"><Database color="#38bdf8" aria-hidden="true" />Plan &amp; Billing Cycle</h2>
        {ledger && <CudyCycleControls cycle={cycle} active={active} version={ledger.version} unit="GiB"
          onSaved={(id, isActive) => { setSelectedID(isActive ? '' : id); setCycleRevision(revision => revision + 1); }} />}
      </div>
      {(active || historical.length > 0) && <label className="cudy-cycle-picker">
        <span>Billing cycle</span>
        <select value={selected?.id ?? ''} onChange={event => setSelectedID(event.target.value)}>
          <option value="">{active ? `Current Cycle · ${shortLabel(active.label)}` : 'Choose a cycle'}</option>
          {historical.map(item => <option key={item.id} value={item.id}>{shortLabel(item.label)}</option>)}
        </select>
      </label>}
      {error && <p className="cudy-empty" role="status">{error}</p>}
      {!cycle && !error && <p className="cudy-empty">{ledger ? 'No cycle selected.' : 'Loading billing cycles…'}</p>}
      {cycle && <CycleStats cycle={cycle} />}
      <details className="cudy-firmware">
        <summary>Live router firmware counters</summary>
        <dl className="info-grid">
          {firmware.map(([name, value]) => <div className="info-row" key={name}><dt>{name}</dt><dd>{fmtGiB(value)}</dd></div>)}
        </dl>
      </details>
    </section>
    {cycle && <CudyDeviceUsagePanel cycle={cycle} />}
  </>;
}
