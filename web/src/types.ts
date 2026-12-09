export interface Message {
  title: string;
  message: string;
  desc: string;
  color?: string;
  timestamp: number;
}

export interface CudyClient {
  hostname?: string;
  conn_type?: string;
  ip?: string;
  mac?: string;
  up_kbps?: number;
  down_kbps?: number;
  signal?: number | null;
  online_seconds?: number | null;
  internet?: boolean;
}

export interface CudyCellular {
  ts?: number;
  connected?: boolean;
  network_type?: string;
  public_ip?: string;
  ip_address?: string;
  mode?: string;
  sim?: string;
  mccmnc?: string;
  modem_version?: string;
  mcc?: string;
  mnc?: string;
  cell_id?: string;
  cell_id_num?: number;
  pcid?: number;
  band?: number;
  ul_bandwidth_mhz?: number;
  dl_bandwidth_mhz?: number;
  rsrp?: number;
  rsrq?: number;
  sinr?: number;
  rssi?: number;
  pcc?: string;
  scc?: string;
  scc_list?: string[];
  scc_count?: number;
  ca_count?: number;
  ca_active?: boolean;
  connected_seconds?: number | null;
  session_traffic_bytes?: number;
  session_rx_bytes?: number;
  session_tx_bytes?: number;
  upload_bytes?: number;
  download_bytes?: number;
}

/** Dashboard-facing quota configuration from GET/PUT /api/cudy/config. */
export interface CudyConfig {
  active_cycle?: {
    label: string;
    start_ts: number;
    timezone: string;
    allowance_bytes: number;
  };
  plan_cap_gb?: number;
  reset_day?: number;
  plan_cap_bytes?: number;
  source?: string;
  configured?: boolean;
}

export interface CudyUsage {
  ts?: number;
  current_bytes?: number;
  monthly_bytes?: number;
  total_bytes?: number;
  upload_bytes?: number;
  download_bytes?: number;
}

export interface CudyUsageConfig {
  ts?: number;
  sim_slot?: string;
  monthly_stats?: string;
  monthly_stats_enabled?: boolean;
  start_date?: string;
  total_used?: string;
  monthly_used?: string;
  total_limit?: string;
  monthly_limit?: string;
  total_used_bytes?: number | null;
  monthly_used_bytes?: number | null;
  total_limit_bytes?: number | null;
  monthly_limit_bytes?: number | null;
  total_allowance?: string;
  monthly_allowance?: string;
  total_allowance_bytes?: number | null;
  monthly_allowance_bytes?: number | null;
  total_allowance_unit?: string;
  monthly_allowance_unit?: string;
  alert_pct?: string;
}

/** A flattened cudy/events/<kind> payload persisted by the API. */
export interface CudyEvent {
  id?: string;
  ts?: number;
  kind?: string;
  derived?: boolean;
  [field: string]: unknown;
}

export interface CudyClientSample {
  ts: number;
  clients: CudyClient[];
}

export interface CudyClientHistory {
  window_seconds?: number;
  samples?: CudyClientSample[];
}

export interface CudyBurnSummary {
  available?: boolean;
  window_seconds?: number;
  start?: number;
  end?: number;
  source?: string;
  samples?: number;
  start_ts?: number;
  end_ts?: number;
  start_bytes?: number;
  end_bytes?: number;
  delta_bytes?: number;
  reset?: boolean;
  bytes_per_day?: number;
  projected_30d_bytes?: number;
}

export interface CudyDriftSummary {
  available?: boolean;
  router_total_bytes?: number;
  telemetry_total_bytes?: number;
  delta_bytes?: number;
  pct?: number;
  within_tolerance?: boolean;
  usage_ts?: number;
  config_ts?: number;
  skew_seconds?: number;
  tolerance_bytes?: number;
}

/** Server-side link timers over the full 90-day event ZSET. */
export interface CudyEventSummary {
  reconnects_24h?: number;
  reconnects_7d?: number;
  reconnects_30d?: number;
  last_reconnect_ts?: number;
  cell_since_ts?: number;
  ip_since_ts?: number;
  last_reboot_ts?: number;
}

export interface CudyEventsResponse {
  events?: CudyEvent[];
  summary?: CudyEventSummary;
}

export interface CudyUsageSummary {
  ts?: number;
  usage?: CudyUsage;
  config?: CudyUsageConfig;
  enforced?: boolean;
  burn?: CudyBurnSummary;
  cycle?: CudyBurnSummary;
  drift?: CudyDriftSummary;
}

export interface CudyInterfaceStats {
  /** Collector-provided display metadata (canonical WLAN keys). */
  name?: string;
  label?: string;
  section?: string;
  idx?: number;
  txbytes?: number;
  rxbytes?: number;
  txpkts?: number;
  rxpkts?: number;
  txerrs?: number;
  txdrop?: number;
  rxerrs?: number;
  rxdrop?: number;
}

export interface CudyRadioInfo {
  iface?: string;
  ssid?: string | null;
  channel?: string | null;
}

export interface CudyWireless {
  wlan24?: CudyRadioInfo;
  wlan5?: CudyRadioInfo;
  radios?: CudyRadioInfo[];
  ssid?: string | null;
  channel?: string | null;
}

export interface CudyWan {
  ts?: number;
  protocol?: string | null;
  connected?: boolean;
  status_word?: string | null;
  ip?: string | null;
  gateway?: string | null;
  dns?: string | null;
  mac?: string | null;
  connected_seconds?: number | null;
  rx_bytes?: number | null;
  tx_bytes?: number | null;
}

export interface CudyClientsState {
  ts?: number;
  clients?: CudyClient[];
  count?: number;
  total_clients?: number;
  truncated?: boolean;
}

export interface CudyState {
  cellular?: CudyCellular;
  usage?: CudyUsage;
  usage_config?: CudyUsageConfig;
  interfaces?: { ts?: number; [name: string]: CudyInterfaceStats | number | undefined };
  clients?: CudyClientsState;
  mesh?: Record<string, unknown>;
  mesh_nodes?: Record<string, unknown>;
  wan?: CudyWan;
  lan?: Record<string, unknown>;
  wireless?: CudyWireless;
  system?: Record<string, unknown>;
  [area: string]: unknown;
}

export interface SensorData {
  dht11?: {
    temp_c: number;
    humidity_pct: number;
  };
  ldr?: {
    analog: number;
  };
  scale?: {
    weight_kg: number;
    status: string;
  };
  ir?: {
    code: string;
    protocol: string;
    bits: number;
  };
  cudy?: CudyState;
}

export interface EditableCudyCycle {
  id: string;
  label: string;
  start_ts: number;
  end_ts: number | null;
  timezone: string;
  allowance_bytes: number;
  notes: string;
  night_window: {
    enabled: boolean;
    mode: 'zero_rated' | 'separate_pool';
    start_time: string;
    end_time: string;
    discount_pct?: number;
    night_allowance_bytes?: number;
  };
}

export interface CudyCycle extends EditableCudyCycle {
  used_bytes: number | null;
  coverage_pct: number;
  usage_source?: string;
  daily: { start_ts: number; used_bytes: number }[];
  daily_unallocated_bytes: number;
  burn: { start: number; end: number; bytes_per_day?: number; coverage_seconds: number };
  forecast_status: 'ready' | 'warming_up' | 'cap_reached';
  estimated_end_ts: number | null;
  projected_end_bytes: number | null;
  days_remaining: number;
  device_usage?: {
    cycle_hours: number;
    today_hours: number;
    burn_hours: number;
    wan_bytes: number;
    devices: {
      mac: string;
      hostname: string;
      conn_type: string;
      online: boolean;
      cycle_gb: number;
      today_gb: number;
      burn_rate_gb_day: number | null;
      wan_share_pct: number;
    }[];
  };
}

export interface CudyCycleLedger {
  version: number;
  active_cycle: CudyCycle | null;
  cycles: CudyCycle[];
}

export interface CudyRouterTelemetry {
  model: string;
  ts: number;
  interfaces_ts: number;
  rssi: number | null;
  rssi_unit?: 'CSQ' | 'dBm';
  rsrp: number | null;
  rsrq: number | null;
  sinr: number | null;
  carrier: string;
  network_mode: string;
  band: number | null;
  ca_active: boolean | null;
  ca_count: number | null;
  pci: number | null;
  cell_id: string;
  session_uptime: number | null;
  wan_connected: boolean | null;
  interfaces: Record<string, {
    rx_bytes: number | null;
    tx_bytes: number | null;
    rx_bytes_per_second: number | null;
    tx_bytes_per_second: number | null;
  }>;
}
