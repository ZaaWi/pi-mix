import { Gauge } from 'lucide-react';
import type { CudyCycle } from '../types';

const format = (value: number | null): string => {
  if (value === null) return '—';
  return value > 0 && value < 0.01 ? '<0.01' : value.toFixed(2);
};

export function CudyDeviceUsagePanel({ cycle }: { cycle: CudyCycle }) {
  const usage = cycle.device_usage;
  const closed = cycle.end_ts != null;
  return (
    <section className="glass glass-panel cudy-section" aria-labelledby="cudy-device-usage-title">
      <div className="cudy-section-head">
        <h2 className="cudy-section-title" id="cudy-device-usage-title">
          <Gauge color="#38bdf8" aria-hidden="true" />Per-Device Data Usage &amp; Burn Rate
        </h2>
        {usage && <span className="cudy-muted">{usage.cycle_hours} measured cycle hours · {usage.burn_hours} hours in burn rate</span>}
      </div>
      {!usage ? <p className="cudy-empty">
        {closed ? 'No reconciled device history is retained for this cycle.' : 'Waiting for the first reconciled WAN hour in this cycle.'}
      </p> : (
        <div className="table-wrap">
          <table className="data-table">
            <thead><tr>
              <th scope="col">Device</th>
              <th scope="col">Connection</th>
              {!closed && <th scope="col" className="num">Today (GiB)</th>}
              <th scope="col" className="num">Cycle (GiB)</th>
              <th scope="col" className="num">Burn rate (GiB/day)</th>
              <th scope="col" className="num">WAN share</th>
            </tr></thead>
            <tbody>{usage.devices.map(device => {
              const residual = device.mac === 'UNATTRIBUTED';
              return <tr key={device.mac}>
                <td>
                  {residual ? 'Unattributed WAN traffic' : device.hostname || device.mac}
                  {!residual && device.hostname && <div className="mono cudy-muted">{device.mac}</div>}
                </td>
                <td>{residual ? '—' : <span className={`cudy-device-connection${!closed && device.online ? ' is-online' : ''}`}>
                  {device.conn_type || (closed ? '—' : device.online ? 'Online' : 'Offline')}
                  {!closed && !device.online && device.conn_type && ' · offline'}
                </span>}</td>
                {!closed && <td className="num">{format(usage.today_hours ? device.today_gb : null)}</td>}
                <td className="num">{format(device.cycle_gb)}</td>
                <td className="num">{format(device.burn_rate_gb_day)}</td>
                <td className="num">{usage.wan_bytes ? `${format(device.wan_share_pct)}%` : '—'}</td>
              </tr>;
            })}</tbody>
          </table>
        </div>
      )}
    </section>
  );
}
