import React, { useEffect, useMemo, useState } from 'react';
import { Layers, Radio, Signal } from 'lucide-react';
import { CudyCellular, CudyInterfaceStats, CudyRouterTelemetry } from '../types';
import {
  RSRP_SPEC,
  RSRQ_SPEC,
  RSSI_SPEC,
  RSSI_CSQ_SPEC,
  SINR_SPEC,
  SignalSpec,
  carrierMhz,
  clamp,
  decodeCellId,
  fmtDuration,
  fmtGiB,
  fmtRate,
  fmtAgo,
  signalState,
} from '../lib/cudy';

interface CudyRadioPanelProps {
  cellular?: CudyCellular;
  interfaces?: { ts?: number; [name: string]: CudyInterfaceStats | number | undefined };
  /** Server-side cell-change timestamp from the event summary. */
  cellSinceTs?: number;
  /** Router usage-config SIM slot, used when cellular.sim is absent. */
  simSlot?: string;
}

const SignalGauge: React.FC<{ spec: SignalSpec; value?: number | null }> = ({ spec, value }) => {
  const state = signalState(value, spec);
  return (
    <div className="signal-gauge">
      <div className="signal-gauge-head">
        <span className="usage-label">{spec.label}</span>
        <span className="signal-quality" style={{ color: state.color }}>{state.label}</span>
      </div>
      <div className="signal-value">
        {value ?? '--'} <span>{spec.unit}</span>
      </div>
      <div className="signal-bar">
        <div className="signal-fill" style={{ width: `${state.pct}%`, background: state.color }} />
      </div>
      <div className="signal-scale">
        <span>{spec.min}</span>
        <span>{spec.max}</span>
      </div>
    </div>
  );
};

const normalizeCarrier = (text?: string | null): string => (text || '').replace(/\s+/g, ' ').trim();

export const CudyRadioPanel: React.FC<CudyRadioPanelProps> = ({ cellular, interfaces, cellSinceTs, simSlot }) => {
  const [router, setRouter] = useState<CudyRouterTelemetry>();
  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      try {
        const response = await fetch('/api/cudy/router', { signal: controller.signal, cache: 'no-store' });
        if (response.ok) {
          const snapshot: CudyRouterTelemetry = await response.json();
          if (!controller.signal.aborted) setRouter(snapshot);
        }
      } catch {
        // The retained cellular state still supplies the RF readings.
      }
    }
    void load();
    const timer = setInterval(load, 15000);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, []);

  const interfaceNames = { cellular: 'Cellular WAN', lan: 'LAN', wlan24: '2.4 GHz Wi-Fi', wlan5: '5 GHz Wi-Fi' };
  const interfaceFresh = !!router?.interfaces_ts && Date.now() / 1000 - router.interfaces_ts <= 180;
  const rssi = router ? router.rssi : cellular?.rssi === 99 ? null : cellular?.rssi;
  const rssiSpec = router?.rssi_unit === 'CSQ' || (!router && rssi != null && rssi >= 0) ? RSSI_CSQ_SPEC : RSSI_SPEC;
  const decoded = decodeCellId(cellular?.cell_id, cellular?.cell_id_num);
  const sccList = useMemo(() => {
    const list = cellular?.scc_list?.length ? cellular.scc_list : cellular?.scc ? [cellular.scc] : [];
    return list.map(normalizeCarrier).filter(Boolean);
  }, [cellular?.scc, cellular?.scc_list]);

  const carriers = useMemo(
    () => [normalizeCarrier(cellular?.pcc), ...sccList].filter(Boolean),
    [cellular?.pcc, sccList],
  );
  const bandwidth = useMemo(
    () => carriers.reduce((sum, carrier) => sum + (carrierMhz(carrier) ?? 0), 0),
    [carriers],
  );
  const caCount = cellular?.ca_count ?? (carriers.length > 0 ? carriers.length : 0);

  const cellSince = useMemo(() => {
    if (cellSinceTs) return cellSinceTs;
    if (cellular?.connected_seconds) return Math.floor(Date.now() / 1000) - cellular.connected_seconds;
    return 0;
  }, [cellSinceTs, cellular?.connected_seconds]);

  const health = useMemo(() => {
    let penalty = 0;
    const rsrp = cellular?.rsrp;
    const rsrq = cellular?.rsrq;
    const sinr = cellular?.sinr;
    if (rsrp !== undefined) penalty += rsrp >= -80 ? 0 : rsrp >= -90 ? 10 : rsrp >= -100 ? 20 : rsrp >= -110 ? 35 : 50;
    if (rsrq !== undefined) penalty += rsrq >= -10 ? 0 : rsrq >= -15 ? 5 : rsrq >= -20 ? 10 : 20;
    if (sinr !== undefined) penalty += sinr >= 20 ? 0 : sinr >= 13 ? 5 : sinr >= 0 ? 15 : 30;
    penalty += caCount >= 2 ? 0 : caCount === 1 ? 10 : 20;

    const cellStats = interfaces?.Cellular;
    if (cellStats && typeof cellStats === 'object') {
      const rxpkts = cellStats.rxpkts ?? 0;
      const drops = cellStats.rxdrop ?? 0;
      if (rxpkts > 0) {
        const pct = (drops / rxpkts) * 100;
        penalty += pct > 0.1 ? 20 : pct > 0.01 ? 10 : 0;
      }
    }

    const score = clamp(100 - penalty, 0, 100);
    const label = score >= 85 ? 'Excellent' : score >= 70 ? 'Good' : score >= 50 ? 'Fair' : 'Poor';
    const color = score >= 85 ? '#34d399' : score >= 70 ? '#38bdf8' : score >= 50 ? '#fbbf24' : '#f87171';
    return { score, label, color };
  }, [cellular?.rsrp, cellular?.rsrq, cellular?.sinr, caCount, interfaces?.Cellular]);

  return (
    <section className="glass glass-panel cudy-section">
      <div className="cudy-section-head">
        <div className="cudy-section-title">
          <Signal color="#38bdf8" />
          Cudy LT18 Router Health &amp; Link
        </div>
        <div className="health-badge" style={{ borderColor: health.color, color: health.color }}>
          Link health {health.score}/100 · {health.label}
        </div>
      </div>

      <div className="signal-grid">
        <SignalGauge spec={RSRP_SPEC} value={router?.rsrp ?? cellular?.rsrp} />
        <SignalGauge spec={RSRQ_SPEC} value={router?.rsrq ?? cellular?.rsrq} />
        <SignalGauge spec={rssiSpec} value={rssi} />
        <SignalGauge spec={SINR_SPEC} value={router?.sinr ?? cellular?.sinr} />
      </div>

      <div className="cudy-subsection">
        <div className="cudy-section-head">
          <div className="cudy-section-title cudy-subtitle">
            <Radio color="#a78bfa" />
            Serving cell & carrier aggregation
          </div>
          <div className="cell-badges">
            <span className="badge badge-ca"><Layers size={12} /> {caCount > 0 ? `${caCount}CA` : 'CA --'}</span>
            {bandwidth > 0 && <span className="badge">{bandwidth} MHz</span>}
            <span className={`badge ${cellular?.connected ? 'badge-good' : 'badge-bad'}`}>
              {cellular?.connected ? 'Connected' : 'Offline'}
            </span>
          </div>
        </div>

        <dl className="info-grid">
          <div className="info-row"><dt>Serving cell</dt><dd className="mono">{cellular?.cell_id || '--'}</dd></div>
          <div className="info-row">
            <dt>Decoded eNB / sector</dt>
            <dd className="mono">{decoded ? `${decoded.enb} / ${decoded.sector}` : '--'}</dd>
          </div>
          <div className="info-row"><dt>PCI</dt><dd>{cellular?.pcid ?? '--'}</dd></div>
          <div className="info-row"><dt>Band</dt><dd>{cellular?.band ? `LTE Band ${cellular.band}` : '--'}</dd></div>
          <div className="info-row">
            <dt>PCC bandwidth (DL / UL)</dt>
            <dd>{cellular?.dl_bandwidth_mhz ? `${cellular.dl_bandwidth_mhz} / ${cellular.ul_bandwidth_mhz ?? '--'} MHz` : '--'}</dd>
          </div>
          <div className="info-row">
            <dt>CA bandwidth</dt>
            <dd>
              {bandwidth > 0
                ? `${bandwidth} MHz${caCount > 1 ? ` (${caCount} carriers aggregated)` : ' (PCC only)'}`
                : '--'}
            </dd>
          </div>
          <div className="info-row"><dt>MCC / MNC</dt><dd>{cellular?.mcc || '--'} / {cellular?.mnc || '--'}</dd></div>
          <div className="info-row">
            <dt>MCCMNC</dt>
            <dd>{cellular?.mccmnc || [cellular?.mcc, cellular?.mnc].filter(Boolean).join('') || '--'}</dd>
          </div>
          <div className="info-row"><dt>SIM</dt><dd>{cellular?.sim || (simSlot ? `SIM ${simSlot}` : '--')}</dd></div>
          <div className="info-row"><dt>Modem firmware</dt><dd className="mono">{cellular?.modem_version || '--'}</dd></div>
          <div className="info-row"><dt>Carrier</dt><dd>{router?.carrier || cellular?.network_type || '—'}</dd></div>
          <div className="info-row"><dt>Network mode</dt><dd>{router?.network_mode || cellular?.mode || '—'}</dd></div>
          <div className="info-row"><dt>WAN link</dt><dd>{router?.wan_connected == null ? '—' : router.wan_connected ? 'Connected' : 'Offline'}</dd></div>
          <div className="info-row"><dt>Modem session uptime</dt><dd>{fmtDuration(router?.session_uptime ?? cellular?.connected_seconds)}</dd></div>
          <div className="info-row">
            <dt>Time on current cell</dt>
            <dd>{cellSince ? fmtDuration(Math.floor(Date.now() / 1000) - cellSince) : '--'}</dd>
          </div>
          <div className="info-row"><dt>PCC</dt><dd className="mono">{normalizeCarrier(cellular?.pcc) || '--'}</dd></div>
          <div className="info-row">
            <dt>SCC</dt>
            <dd className="mono">{sccList.length > 0 ? sccList.join(' · ') : 'None'}</dd>
          </div>
        </dl>
      </div>
      <div className="cudy-subsection">
        <div className="cudy-section-head">
          <h3 className="cudy-subtitle">Interface traffic</h3>
          {router?.interfaces_ts ? <span className="cudy-muted">Sampled {fmtAgo(router.interfaces_ts)}</span> : null}
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead><tr>
              <th scope="col">Interface</th>
              <th scope="col" className="num">Received</th>
              <th scope="col" className="num">Sent</th>
              <th scope="col" className="num">RX rate</th>
              <th scope="col" className="num">TX rate</th>
            </tr></thead>
            <tbody>{Object.entries(interfaceNames).map(([key, name]) => {
              const sample = router?.interfaces[key];
              return <tr key={key}>
                <th scope="row">{name}</th>
                <td className="num">{fmtGiB(sample?.rx_bytes)}</td>
                <td className="num">{fmtGiB(sample?.tx_bytes)}</td>
                <td className="num">{interfaceFresh ? fmtRate(sample?.rx_bytes_per_second) : '—'}</td>
                <td className="num">{interfaceFresh ? fmtRate(sample?.tx_bytes_per_second) : '—'}</td>
              </tr>;
            })}</tbody>
          </table>
        </div>
      </div>
    </section>
  );
};
