import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { AlertTriangle, Database } from 'lucide-react';
import { CudyCellular, CudyConfig, CudyUsage, CudyUsageConfig, CudyUsageSummary } from '../types';
import { cycleStartTs, fmtBytes, fmtDuration, GB, readNumber } from '../lib/cudy';

interface CudyUsagePanelProps {
  usage?: CudyUsage;
  config?: CudyUsageConfig;
  cellular?: CudyCellular;
}

const CAP_STORAGE_KEY = 'pi-mix.cudy.planCapGb';
const RESET_STORAGE_KEY = 'pi-mix.cudy.resetDay';

const readStored = (key: string): string => {
  try {
    return window.localStorage.getItem(key) || '';
  } catch {
    return '';
  }
};

const writeStored = (key: string, value: string) => {
  try {
    if (value.trim() === '') window.localStorage.removeItem(key);
    else window.localStorage.setItem(key, value);
  } catch {
    /* localStorage may be unavailable in private mode */
  }
};

export const CudyUsagePanel: React.FC<CudyUsagePanelProps> = ({ usage, config, cellular }) => {
  const [summary, setSummary] = useState<CudyUsageSummary>({});
  const [serverConfig, setServerConfig] = useState<CudyConfig>({});
  const [capInput, setCapInput] = useState<string>(() => readStored(CAP_STORAGE_KEY));
  const [resetInput, setResetInput] = useState<string>(() => readStored(RESET_STORAGE_KEY));
  const [configLoaded, setConfigLoaded] = useState(false);
  const [error, setError] = useState('');
  const [configError, setConfigError] = useState('');

  const putConfig = useCallback(async (body: { plan_cap_gb?: number; reset_day?: number }) => {
    const res = await fetch('/api/cudy/config', {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!res.ok) throw new Error(res.status === 503 ? 'Config storage is unavailable' : 'Config save failed');
    const cfg: CudyConfig = await res.json();
    setServerConfig(cfg);
    setConfigError('');
    return cfg;
  }, []);

  // Load the durable quota config. A browser-local cap from the old UI is
  // migrated to Redis on first load when the backend has no override.
  useEffect(() => {
    const controller = new AbortController();
    let initial = true;
    const load = async () => {
      try {
        const res = await fetch('/api/cudy/config', { cache: 'no-store', signal: controller.signal });
        if (!res.ok) throw new Error(res.status === 503 ? 'Config storage is unavailable' : 'Config request failed');
        const cfg: CudyConfig = await res.json();
        if (controller.signal.aborted) return;
        setServerConfig(cfg);
        setConfigError('');
        if (!initial) return;
        initial = false;
        if (typeof cfg.plan_cap_gb === 'number' && cfg.plan_cap_gb > 0) {
          setCapInput(String(cfg.plan_cap_gb));
        } else {
          const stored = readStored(CAP_STORAGE_KEY);
          if (stored.trim() !== '') setCapInput(stored);
        }
        if (typeof cfg.reset_day === 'number' && cfg.reset_day >= 1) {
          setResetInput(String(cfg.reset_day));
        } else {
          const stored = readStored(RESET_STORAGE_KEY);
          if (stored.trim() !== '') setResetInput(stored);
        }
        setConfigError('');
      } catch (err) {
        if (!controller.signal.aborted) {
          setConfigError(err instanceof Error ? err.message : 'Config request failed');
        }
      } finally {
        if (!controller.signal.aborted) setConfigLoaded(true);
      }
    };
    load();
    const interval = setInterval(load, 60000);
    return () => {
      controller.abort();
      clearInterval(interval);
    };
  }, []);

  useEffect(() => {
    if (!configLoaded || configError || serverConfig.active_cycle) return;
    const gb = Number(capInput);
    if (!Number.isFinite(gb) || gb <= 0) return;
    if (serverConfig.plan_cap_gb === gb) return;
    const timer = setTimeout(() => {
      putConfig({ plan_cap_gb: gb }).catch((err) => {
        setConfigError(err instanceof Error ? err.message : 'Config save failed');
      });
    }, 600);
    return () => clearTimeout(timer);
  }, [capInput, configLoaded, configError, serverConfig.plan_cap_gb, serverConfig.active_cycle, putConfig]);

  useEffect(() => {
    if (!configLoaded || configError || serverConfig.active_cycle) return;
    const day = Number(resetInput);
    if (!Number.isInteger(day) || day < 1 || day > 31) return;
    if (serverConfig.reset_day === day) return;
    const timer = setTimeout(() => {
      putConfig({ reset_day: day }).catch((err) => {
        setConfigError(err instanceof Error ? err.message : 'Config save failed');
      });
    }, 600);
    return () => clearTimeout(timer);
  }, [resetInput, configLoaded, configError, serverConfig.reset_day, serverConfig.active_cycle, putConfig]);

  const startDay = useMemo(() => {
    const configured = serverConfig.reset_day;
    if (typeof configured === 'number' && configured >= 1 && configured <= 31) return configured;
    const value = readNumber(config?.start_date);
    return value && value >= 1 && value <= 31 ? value : 1;
  }, [serverConfig.reset_day, config?.start_date]);
  const activeCycle = serverConfig.active_cycle;
  const ledgerStart = activeCycle?.start_ts;
  const cycleStart = ledgerStart ?? cycleStartTs(startDay);

  useEffect(() => {
    const controller = new AbortController();
    const load = async () => {
      try {
        const url = ledgerStart ? '/api/cudy/usage?days=7' : `/api/cudy/usage?days=7&since=${cycleStart}`;
        const res = await fetch(url, { cache: 'no-store', signal: controller.signal });
        if (!res.ok) throw new Error(res.status === 503 ? 'Usage history unavailable' : 'Usage request failed');
        const json: CudyUsageSummary = await res.json();
        if (!controller.signal.aborted) {
          setSummary(json);
          setError('');
        }
      } catch (err) {
        if (!controller.signal.aborted) {
          setError(err instanceof Error ? err.message : 'Usage request failed');
        }
      }
    };
    load();
    const interval = setInterval(load, 60000);
    return () => {
      controller.abort();
      clearInterval(interval);
    };
  }, [cycleStart, ledgerStart]);

  const saveCap = (value: string) => {
    setCapInput(value);
    writeStored(CAP_STORAGE_KEY, value);
  };

  const saveReset = (value: string) => {
    setResetInput(value);
    writeStored(RESET_STORAGE_KEY, value);
  };

  const capGb = Number(capInput);
  const typedCapBytes = Number.isFinite(capGb) && capGb > 0 ? capGb * GB : 0;
  // The config API already falls back to the router's own limit/allowance.
  const routerCapBytes = readNumber(config?.total_limit_bytes) ?? readNumber(config?.total_allowance_bytes) ?? 0;
  const capBytes = activeCycle?.allowance_bytes ?? (typedCapBytes > 0 ? typedCapBytes : routerCapBytes);
  const cycle = summary.cycle?.start === cycleStart ? summary.cycle : undefined;
  const burn = summary.burn;
  const drift = summary.drift;

  const currentTotal = readNumber(usage?.total_bytes) ?? 0;
  const monthlyBytes = readNumber(usage?.monthly_bytes) ?? 0;
  const sessionBytes = readNumber(cellular?.session_traffic_bytes) ?? readNumber(usage?.current_bytes) ?? 0;
  const cycleBytes = cycle?.available ? cycle.delta_bytes ?? 0 : 0;
  const usageBytes = cycle?.available ? cycleBytes : activeCycle ? null : monthlyBytes;
  const pct = capBytes > 0 && usageBytes != null ? (usageBytes / capBytes) * 100 : 0;
  const cycleIncomplete = !!cycle?.available && !!cycle?.start_ts && cycle.start_ts > cycleStart + 3600;
  const perDay = burn?.bytes_per_day ?? 0;
  const projected30d = burn?.projected_30d_bytes ?? 0;

  const alert = pct >= 100 ? 100 : pct >= 90 ? 90 : pct >= 80 ? 80 : 0;
  const remaining = capBytes > 0 && usageBytes != null ? capBytes - usageBytes : 0;
  const daysToCap = capBytes > 0 && perDay > 0 && usageBytes != null ? remaining / perDay : null;

  const monthlyLimitBytes = readNumber(config?.monthly_limit_bytes) ?? readNumber(config?.monthly_limit) ?? 0;
  const allowanceBytes = readNumber(config?.monthly_allowance_bytes);
  const allowanceLabel = allowanceBytes && allowanceBytes > 0
    ? fmtBytes(allowanceBytes)
    : config?.monthly_allowance
      ? `${config.monthly_allowance} ${config.monthly_allowance_unit || ''}`.trim()
      : '--';

  return (
    <section className="glass glass-panel cudy-section">
      <div className="cudy-section-head">
        <div className="cudy-section-title">
          <Database color="#38bdf8" />
          Data usage & burn rate
        </div>
        <span className="cudy-muted">
          {usage?.ts ? `updated ${new Date(usage.ts * 1000).toLocaleTimeString()}` : 'waiting for usage state'}
        </span>
      </div>

      {alert > 0 && (
        <div className={`usage-alert usage-alert-${alert}`}>
          <AlertTriangle size={16} />
          {alert >= 100
            ? 'Plan cap reached for this cycle.'
            : `${alert}% of the dashboard plan cap used this cycle.`}
        </div>
      )}

      <div className="usage-grid">
        <div className="usage-item">
          <span className="usage-label">Since modem connection</span>
          <span className="usage-value">{fmtBytes(sessionBytes)}</span>
          <span className="usage-hint">cellular upload + download since the PDP connection was established</span>
        </div>
        <div className="usage-item">
          <span className="usage-label">Router monthly counter</span>
          <span className="usage-value">{fmtBytes(monthlyBytes)}</span>
          <span className="usage-hint">“Monthly Traffic” on the router statistics page</span>
        </div>
        <div className="usage-item">
          <span className="usage-label">Router total</span>
          <span className="usage-value">{fmtBytes(currentTotal)}</span>
          <span className="usage-hint">lifetime counter</span>
        </div>
        <div className="usage-item">
          <span className="usage-label">This cycle (tracked)</span>
          <span className="usage-value">{cycle?.available ? fmtBytes(cycleBytes) : '--'}</span>
          <span className="usage-hint">
            {cycle?.available
              ? `${cycle.reset ? 'counter reset · ' : ''}since ${new Date((cycle.start_ts || cycleStart) * 1000).toLocaleDateString()}${cycleIncomplete ? ' (history starts late)' : ''}`
              : 'history not available yet'}
          </span>
        </div>
        <div className="usage-item">
          <span className="usage-label">Burn rate (7d)</span>
          <span className="usage-value">{perDay > 0 ? `${fmtBytes(perDay)}/day` : '--'}</span>
          <span className="usage-hint">{burn?.available ? `${burn.samples ?? 0} points · ${burn.source ?? ''}` : 'waiting for history'}</span>
        </div>
        <div className="usage-item">
          <span className="usage-label">Projected 30 days</span>
          <span className="usage-value">{projected30d > 0 ? fmtBytes(projected30d) : '--'}</span>
          <span className="usage-hint">from the same observed delta</span>
        </div>
        <div className="usage-item">
          <span className="usage-label">Router limit</span>
          <span className="usage-value">{monthlyLimitBytes > 0 ? fmtBytes(monthlyLimitBytes) : 'No enforced limit'}</span>
          <span className="usage-hint">
            stats {config?.monthly_stats_enabled ? 'enabled' : 'disabled'} · allowance {allowanceLabel} {!config?.monthly_stats_enabled ? '(inactive)' : ''}
          </span>
        </div>
      </div>

      {activeCycle ? <div className="plan-cap">
        <strong>{activeCycle.label}</strong>
        <span>Started {new Date(cycleStart * 1000).toLocaleString(undefined, { timeZone: activeCycle.timezone })} ({activeCycle.timezone})</span>
        <span className="cudy-muted">Managed in LabOps</span>
      </div> : <div className="plan-cap">
        <label className="plan-cap-label" htmlFor="plan-cap-input">
          Dashboard plan cap
          <input
            id="plan-cap-input"
            type="number"
            min="1"
            step="1"
            inputMode="decimal"
            placeholder="e.g. 1024"
            value={capInput}
            onChange={(event) => saveCap(event.target.value)}
          />
          GB
        </label>
        <label className="plan-cap-label" htmlFor="reset-day-input">
          Cycle start day
          <input
            id="reset-day-input"
            type="number"
            min="1"
            max="31"
            step="1"
            inputMode="numeric"
            placeholder="1"
            value={resetInput}
            onChange={(event) => saveReset(event.target.value)}
          />
        </label>
        <span className="cudy-muted">
          saved to the API (Redis){serverConfig.source ? ` · source ${serverConfig.source}` : ''} · localStorage fallback
        </span>
      </div>}

      {capBytes > 0 && usageBytes != null && (
        <div className="cap-progress-wrap">
          <div className="cap-progress">
            <div
              className={`cap-progress-fill ${pct >= 100 ? 'over' : pct >= 90 ? 'warn' : ''}`}
              style={{ width: `${Math.min(100, Math.max(0, pct))}%` }}
            />
          </div>
          <div className="cap-progress-meta">
            <span>
              {fmtBytes(usageBytes)} of {fmtBytes(capBytes)} ({pct.toFixed(1)}%)
            </span>
            <span>
              {daysToCap === null
                ? 'projection unavailable'
                : daysToCap <= 0
                  ? 'cap already reached'
                  : `cap reached in ~${fmtDuration(daysToCap * 86400)} at the 7d burn rate`}
            </span>
          </div>
        </div>
      )}

      {drift?.available && (
        <div className={`usage-drift${drift.within_tolerance === false ? ' usage-drift-warn' : ''}`}>
          <span className="cudy-muted">
            {drift.within_tolerance === false
              ? 'Counter drift exceeds poll/rounding tolerance'
              : 'Counter drift within poll/rounding tolerance'}
            : router total {fmtBytes(drift.router_total_bytes)} vs telemetry {fmtBytes(drift.telemetry_total_bytes)}
            {' '}({drift.pct !== undefined ? `${drift.pct.toFixed(2)}%` : '--'})
            {drift.skew_seconds !== undefined ? ` · ${drift.skew_seconds}s poll skew` : ''}
          </span>
        </div>
      )}

      {(error || configError) && <div className="cudy-empty">{error || configError}</div>}
    </section>
  );
};
