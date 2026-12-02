import React, { useEffect, useState } from 'react';
import { Gauge } from 'lucide-react';

interface DeviceUsage {
  mac: string;
  hostname: string;
  conn_type: string;
  online: boolean;
  today_gb: number;
  cycle_gb: number;
  burn_rate_gb_day: number | null;
  wan_share_pct: number;
}

interface UsageSummary {
  burn_hours: number;
  cycle_hours: number;
  today_hours: number;
  latest_bucket_ts: number;
  wan_bytes: number;
  devices: DeviceUsage[];
}

const format = (value: number | null): string => {
  if (value === null) return '—';
  return value > 0 && value < 0.01 ? '<0.01' : value.toFixed(2);
};

export const CudyDeviceUsagePanel: React.FC = () => {
  const [usage, setUsage] = useState<UsageSummary>();
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    const load = async () => {
      try {
        const response = await fetch('/api/cudy/devices/usage', { signal: controller.signal });
        if (!response.ok) throw new Error('Device usage unavailable');
        const summary: UsageSummary = await response.json();
        if (!controller.signal.aborted) {
          setUsage(summary);
          setFailed(false);
        }
      } catch {
        if (!controller.signal.aborted) setFailed(true);
      }
    };
    void load();
    const timer = setInterval(load, 60000);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, []);

  return (
    <section className="glass glass-panel cudy-section" aria-labelledby="cudy-device-usage-title">
      <div className="cudy-section-head">
        <h2 className="cudy-section-title" id="cudy-device-usage-title">
          <Gauge color="#38bdf8" aria-hidden="true" />
          Per-Device Data Usage &amp; Burn Rate
        </h2>
        {!!usage?.latest_bucket_ts && (
          <span className="cudy-muted">
            {usage.cycle_hours} measured cycle hours · {usage.burn_hours} hours in burn rate
          </span>
        )}
      </div>
      {failed && <p className="cudy-empty" role="status">Device usage could not be refreshed.</p>}
      {!usage && !failed && <p className="cudy-empty">Loading device usage…</p>}
      {usage && !usage.latest_bucket_ts && <p className="cudy-empty">Waiting for the first reconciled WAN hour.</p>}
      {!!usage?.latest_bucket_ts && (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th scope="col">Device</th>
                <th scope="col">Connection</th>
                <th scope="col" className="num">Today GB</th>
                <th scope="col" className="num">Cycle GB</th>
                <th scope="col" className="num">Burn Rate (GB/day)</th>
                <th scope="col" className="num">Share % of WAN</th>
              </tr>
            </thead>
            <tbody>
              {usage.devices.map((device) => {
                const residual = device.mac === 'UNATTRIBUTED';
                return (
                  <tr key={device.mac}>
                    <td>
                      {residual ? 'Unattributed WAN traffic' : device.hostname || device.mac}
                      {!residual && device.hostname && <div className="mono cudy-muted">{device.mac}</div>}
                    </td>
                    <td>
                      {residual ? '—' : (
                        <span className={`cudy-device-connection${device.online ? ' is-online' : ''}`}>
                          {device.conn_type || (device.online ? 'Online' : 'Offline')}
                          {!device.online && device.conn_type && ' · offline'}
                        </span>
                      )}
                    </td>
                    <td className="num">{format(usage.today_hours ? device.today_gb : null)}</td>
                    <td className="num">{format(usage.cycle_hours ? device.cycle_gb : null)}</td>
                    <td className="num">{format(device.burn_rate_gb_day)}</td>
                    <td className="num">{usage.wan_bytes ? `${format(device.wan_share_pct)}%` : '—'}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
};
