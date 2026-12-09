// Ingestor aggregates telemetry into Redis (the primary history store) and
// archives closed hours to PostgreSQL (durable, cold-boot backfill source).
//
// Two data domains are ingested:
//
//  1. pi/*  — per-sensor flat JSON ({event, sensor, <metric>: value}) published
//     by the dht11/ldr/scale/ir agents. One "event" carries several metrics
//     (e.g. dht11 => temp_c + humidity_pct), deduplicated by event_id.
//  2. cudy/* — scalar telemetry from the Cudy LT18 router collector, one
//     message per metric on cudy/telemetry/<metric> ({ts, value, unit}).
//     Event id is deterministic (cudy:<metric>:<ts>) so a QoS1 redelivery of
//     the same sample can never be double-applied.
//
// Key layout (per metric, sorted sets / hashes / sets / marker):
//
//	pi-mix:raw:sensor_<metric>   raw samples, member "<ts>:<value>", score=ts
//	pi-mix:15m:sensor_<metric>   agg JSON member per 15m bucket, score=bucket_ts
//	pi-mix:1h:sensor_<metric>    agg JSON member per hour, score=hour_ts
//	pi-mix:dirty:sensor_<metric> hash hour_ts -> sample count (roll-up needs)
//	pi-mix:seen:YYYYMMDD         set of ingested event ids (at-least-once dedup)
//	pi-mix:initialized           marker; absent => backfill Redis from PG
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/redis/go-redis/v9"
)

// bucketSecs is the live aggregation resolution (15m). The raw tail keeps
// individual samples; every sample also merges into its 15m bucket.
const bucketSecs = 900

var (
	piMetrics = []string{"temp_c", "humidity_pct", "analog", "weight_kg", "bits"}

	// cudyMetricNames mirrors the cudy-collector topic contract
	// (cudy/telemetry/<name>) — one scalar series per topic segment.
	cudyMetricNames = []string{
		"rssi", "rsrp", "rsrq", "sinr",
		"band", "ul_bandwidth", "dl_bandwidth", "connected",
		"pcid", "cell_id_num", "ca_count", "scc_count",
		"session_traffic_bytes", "current_bytes", "monthly_bytes", "total_bytes",
		"wn001_rx_bytes", "wn001_tx_bytes", "wn001_rx_pkts", "wn001_tx_pkts",
		"1_rx_bytes", "1_tx_bytes", "1_rx_pkts", "1_tx_pkts",
		"wlan24_rx_bytes", "wlan24_tx_bytes", "wlan24_rx_pkts", "wlan24_tx_pkts",
		"wlan5_rx_bytes", "wlan5_tx_bytes", "wlan5_rx_pkts", "wlan5_tx_pkts",
		"lan_rx_bytes", "lan_tx_bytes", "lan_rx_pkts", "lan_tx_pkts",
		"cellular_rx_bytes", "cellular_tx_bytes", "cellular_rx_pkts", "cellular_tx_pkts",
		"clients_count",
	}

	// cudyMetrics are the stored series names: each topic metric is namespaced with
	// the cudy_ prefix so the series never collide with the pi sensors.
	cudyMetrics = func() []string {
		out := make([]string, 0, len(cudyMetricNames))
		for _, m := range cudyMetricNames {
			out = append(out, "cudy_"+m)
		}
		return out
	}()

	// metrics drives retention trim and closed-hour roll-up for every series.
	metrics = append(append([]string{}, piMetrics...), cudyMetrics...)

	// metricSensor maps a metric back to its owning sensor for PG row labels and
	// cold-boot backfill filtering.
	metricSensor = metricSensorMap()

	// cudyMetricSet is the parse-time allowlist for cudy/telemetry/<metric>.
	cudyMetricSet = func() map[string]struct{} {
		s := make(map[string]struct{}, len(cudyMetricNames))
		for _, m := range cudyMetricNames {
			s[m] = struct{}{}
		}
		return s
	}()

	plainKeys = []string{"raw", "15m", "1h"}
)

func metricSensorMap() map[string]string {
	m := map[string]string{
		"temp_c": "dht11", "humidity_pct": "dht11",
		"analog": "ldr", "weight_kg": "scale", "bits": "ir",
	}
	for _, metric := range cudyMetrics {
		m[metric] = "cudy"
	}
	return m
}

// luaMerge dedups by event id, keeps the per-sample raw tail and merges the
// sample into its 15m Bucket and marks the owning hour dirty. Atomic so a
// redelivered QoS1 message can never be applied twice.
//
//	KEYS[1]  seen set (pi-mix:seen:YYYYMMDD)
//	KEYS[1+3i]   raw, KEYS[2+3i] b15, KEYS[3+3i] dirty  (i >= 1)
//	ARGV[1]  event id
//	ARGV[2]  sample ts (unix seconds)
//	ARGV[2+i] sample value (one per metric, aligned with KEYS)
var luaMerge = `
local used = redis.call('SADD', KEYS[1], ARGV[1])
if used == 0 then return 0 end
redis.call('EXPIRE', KEYS[1], 259200)
local n = (#KEYS - 1) / 3
local ts = tonumber(ARGV[2])
local bucket = math.floor(ts / ` + strconv.Itoa(bucketSecs) + `) * ` + strconv.Itoa(bucketSecs) + `
local hour = math.floor(bucket / 3600) * 3600
for i = 1, n do
  local val = tonumber(ARGV[2 + i])
  local raw = KEYS[1 + 3 * (i - 1) + 1]
  local b15 = KEYS[1 + 3 * (i - 1) + 2]
  local dirty = KEYS[1 + 3 * (i - 1) + 3]
  redis.call('ZADD', raw, ts, tostring(ts) .. ':' .. tostring(val))
  local cur = redis.call('ZRANGEBYSCORE', b15, tostring(bucket), tostring(bucket))
  local agg = nil
  local bestc = -1
  for _, m in ipairs(cur) do
    local ok, a = pcall(cjson.decode, m)
    if ok and type(a) == 'table' then
      local c = tonumber(a.c) or 0
      if agg == nil or c > bestc then agg = a; bestc = c end
    end
  end
  if agg == nil then agg = {c=0,s=0,mn=val,mx=val,l=val,lt=ts} end
  agg.c = agg.c + 1
  agg.s = agg.s + val
  if val < agg.mn then agg.mn = val end
  if val > agg.mx then agg.mx = val end
  if ts >= agg.lt then agg.l = val; agg.lt = ts end
  for _, m in ipairs(cur) do redis.call('ZREM', b15, m) end
  redis.call('ZADD', b15, bucket, cjson.encode(agg))
  redis.call('HINCRBY', dirty, tostring(hour), 1)
end
return 1
`

// luaBackfill restores PostgreSQL aggregates into a Redis ZSET without ever
// creating a second member at the same score. If a live/partial member already
// exists, the aggregate with the most samples (then the newest last_ts) wins.
// This makes a backfill that races a reconnecting MQTT session safe.
//
//	KEYS[1]  destination ZSET
//	ARGV     score, member, score, member, ...
var luaBackfill = `
local key = KEYS[1]
local changed = 0
for i = 1, #ARGV, 2 do
  local score = ARGV[i]
  local incoming = ARGV[i + 1]
  local cur = redis.call('ZRANGEBYSCORE', key, score, score)
  local best = incoming
  local bestc, bestlt = -1, -1
  local ok, obj = pcall(cjson.decode, incoming)
  if ok and type(obj) == 'table' then
    bestc = tonumber(obj.c) or -1
    bestlt = tonumber(obj.lt) or -1
  end
  for _, m in ipairs(cur) do
    local ok2, o2 = pcall(cjson.decode, m)
    if ok2 and type(o2) == 'table' then
      local c = tonumber(o2.c) or -1
      local lt = tonumber(o2.lt) or -1
      if c > bestc or (c == bestc and lt > bestlt) then
        best, bestc, bestlt = m, c, lt
      end
    end
  end
  if #cur == 1 and cur[1] == best then
    -- Already the best single member; no write needed.
  else
    for _, m in ipairs(cur) do redis.call('ZREM', key, m) end
    redis.call('ZADD', key, score, best)
    changed = changed + 1
  end
end
return changed
`

// agg is the member stored in the 15m/1h ZSETs; avg is derived as sum/count.
type agg struct {
	C  int64   `json:"c"`
	S  float64 `json:"s"`
	Mn float64 `json:"mn"`
	Mx float64 `json:"mx"`
	L  float64 `json:"l"`
	Lt int64   `json:"lt"`
}

// pgRow is one row of pi_sensor_data produced by a complete-hour roll-up.
type pgRow struct {
	sensor, metric, interval string
	ts, count                int64
	avg, min, max, last      float64
	sum                      float64
	lastTS                   int64
}

func (a agg) avg() float64 {
	if a.C == 0 {
		return 0
	}
	return a.S / float64(a.C)
}

// addAgg folds b into a. Intended for merging the four 15m buckets of a closed
// hour into its 1h aggregate.
func addAgg(a *agg, b agg) {
	a.C += b.C
	a.S += b.S
	if b.Mn < a.Mn {
		a.Mn = b.Mn
	}
	if b.Mx > a.Mx {
		a.Mx = b.Mx
	}
	if b.Lt >= a.Lt {
		a.L = b.L
		a.Lt = b.Lt
	}
}

func seriesKey(series, metric string) string {
	return fmt.Sprintf("pi-mix:%s:sensor_%s", series, metric)
}
func dirtyKey(metric string) string { return "pi-mix:dirty:sensor_" + metric }
func seenKey(now time.Time) string  { return "pi-mix:seen:" + now.Format("20060102") }

const markerKey = "pi-mix:initialized"

func publishRollupMetrics(ctx context.Context, rdb *redis.Client) {
	if err := rdb.Set(ctx, "pi-mix:rollup:metrics", strings.Join(metrics, " "), 0).Err(); err != nil {
		log.Printf("publish rollup metrics: %v", err)
	}
}

type config struct {
	rawHours float64
	d15mDays float64
	d1hDays  float64
}

func defaultConfig() config {
	return config{rawHours: envFloat("REDIS_RAW_HOURS", 6), d15mDays: envFloat("REDIS_15M_DAYS", 30), d1hDays: envFloat("REDIS_1H_DAYS", 90)}
}

type event struct {
	ID     string             `json:"event_id"`
	Sensor string             `json:"sensor"`
	TS     int64              `json:"ts"`
	Values map[string]float64 `json:"values"`
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envFloat(k string, d float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			return f
		}
	}
	return d
}

func newID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func parseEvent(raw []byte, now time.Time) (event, error) {
	if len(raw) > 4096 {
		return event{}, fmt.Errorf("payload too large")
	}
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil {
		return event{}, err
	}
	sensor, _ := p["sensor"].(string)
	allowed := map[string][]string{"dht11": {"temp_c", "humidity_pct"}, "ldr": {"analog"}, "scale": {"weight_kg"}, "ir": {"bits"}}
	keys, ok := allowed[sensor]
	if !ok {
		return event{}, fmt.Errorf("unknown sensor %q", sensor)
	}
	ts, ok := p["ts"].(float64)
	if !ok {
		ts = float64(now.Unix())
	}
	if ts < float64(now.Add(-7*24*time.Hour).Unix()) || ts > float64(now.Add(5*time.Minute).Unix()) {
		return event{}, fmt.Errorf("timestamp out of range")
	}
	id, _ := p["event_id"].(string)
	if id == "" {
		id = newID()
	}
	e := event{ID: id, Sensor: sensor, TS: int64(ts), Values: map[string]float64{}}
	for _, key := range keys {
		if v, ok := p[key].(float64); ok && !math.IsInf(v, 0) && !math.IsNaN(v) {
			e.Values[key] = v
		}
	}
	if len(e.Values) == 0 {
		return event{}, fmt.Errorf("no sensor values")
	}
	return e, nil
}

// parseCudyEvent maps one cudy/telemetry/<metric> message ({ts, value, unit})
// onto the shared event shape. The metric name is taken from the topic (never
// from the payload) so a malformed or mismatched payload cannot pollute the
// series namespace; it is stored as cudy_<metric>. The event id is
// deterministic per (metric, ts) so a QoS1 redelivery of the same sample is
// deduplicated, exactly like pi events.
func parseCudyEvent(raw []byte, topic string, now time.Time) (event, error) {
	if len(raw) > 4096 {
		return event{}, fmt.Errorf("payload too large")
	}
	parts := strings.Split(topic, "/")
	if len(parts) != 3 || parts[0] != "cudy" || parts[1] != "telemetry" {
		return event{}, fmt.Errorf("unexpected cudy topic %q", topic)
	}
	metric := parts[2]
	if _, ok := cudyMetricSet[metric]; !ok {
		return event{}, fmt.Errorf("unknown cudy metric %q", metric)
	}
	var p struct {
		TS    float64 `json:"ts"`
		Value float64 `json:"value"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return event{}, err
	}
	if math.IsNaN(p.Value) || math.IsInf(p.Value, 0) {
		return event{}, fmt.Errorf("invalid cudy value")
	}
	ts := int64(p.TS)
	if p.TS == 0 {
		ts = now.Unix()
	}
	if ts < now.Add(-7*24*time.Hour).Unix() || ts > now.Add(5*time.Minute).Unix() {
		return event{}, fmt.Errorf("timestamp out of range")
	}
	return event{
		ID:     fmt.Sprintf("cudy:%s:%d", metric, ts),
		Sensor: "cudy",
		TS:     ts,
		Values: map[string]float64{"cudy_" + metric: p.Value},
	}, nil
}

var redisErrMu sync.Mutex
var redisErrTimes = map[string]time.Time{}

// logRedisError rate-limits Redis failure logs. Redis is the primary history
// store: losing it must be visible (AUD-07) without spamming rotated logs.
func logRedisError(msg string, err error) {
	if err == nil {
		return
	}
	now := time.Now()
	redisErrMu.Lock()
	defer redisErrMu.Unlock()
	if last, ok := redisErrTimes[msg]; ok && now.Sub(last) < 30*time.Second {
		return
	}
	redisErrTimes[msg] = now
	if len(redisErrTimes) > 64 {
		for k := range redisErrTimes {
			if len(redisErrTimes) <= 64 {
				break
			}
			delete(redisErrTimes, k)
		}
	}
	log.Printf("redis %s: %v", msg, err)
}

// ingestSample merges one event into Redis: dedup, raw tail, 15m bucket, dirty
// hour marker, all in a single atomic script call.
func ingestSample(ctx context.Context, rdb *redis.Client, e event, now time.Time) error {
	keys := []string{seenKey(now)}
	args := []any{e.ID, e.TS}
	for metric, value := range e.Values {
		keys = append(keys, seriesKey("raw", metric), seriesKey("15m", metric), dirtyKey(metric))
		args = append(args, value)
	}
	return rdb.Eval(ctx, luaMerge, keys, args...).Err()
}

// mergeStallAckAfter bounds how long a single un-merged QoS1 message may hold
// the subscription queue. Mosquitto (persistence false) only redelivers an
// un-acked in-flight publish on RECONNECT, so a message that failed to merge
// while Redis was down would otherwise wedge the whole session forever: no
// further messages are ever delivered, on any topic. After the grace period we
// ack it instead; losses stay bounded to the outage window and the queue
// advances as soon as Redis is writable again.
const mergeStallAckAfter = 60 * time.Second

var (
	stuckMu    sync.Mutex
	stuckMsg   mqtt.Message
	stuckSince time.Time
)

// markMergeStall parks the message that just failed to merge so a watchdog can
// ack it later if Redis stays down. Only the first stalled message is parked;
// the broker blocks all later deliveries until it is acked.
func markMergeStall(m mqtt.Message) {
	stuckMu.Lock()
	defer stuckMu.Unlock()
	if stuckMsg != nil {
		return
	}
	stuckMsg = m
	stuckSince = time.Now()
	time.AfterFunc(mergeStallAckAfter, releaseMergeStall)
}

// releaseMergeStall acks the parked message (from the watchdog timer, any
// goroutine) so the QoS1 queue can advance after a prolonged Redis outage.
func releaseMergeStall() {
	stuckMu.Lock()
	m := stuckMsg
	stuckMsg = nil
	stuckSince = time.Time{}
	stuckMu.Unlock()
	if m != nil {
		logRedisError("merge stall", fmt.Errorf("acking message blocking the subscription after %s", mergeStallAckAfter))
		m.Ack()
	}
}

// clearMergeStall drops any parked reference once a merge finally succeeds.
func clearMergeStall() {
	stuckMu.Lock()
	stuckMsg = nil
	stuckSince = time.Time{}
	stuckMu.Unlock()
}

// routeHandler returns the MQTT message handler for a subscribed topic. cudy/*
// topics map one scalar per message (metric from the topic); every other topic
// is the legacy pi/sensor flat-event format.
func routeHandler(topic string, rdb *redis.Client) func(mqtt.Client, mqtt.Message) {
	if strings.HasPrefix(topic, "cudy/") {
		return func(_ mqtt.Client, m mqtt.Message) {
			e, err := parseCudyEvent(m.Payload(), m.Topic(), time.Now())
			ingest(m, rdb, e, err)
		}
	}
	return func(_ mqtt.Client, m mqtt.Message) {
		e, err := parseEvent(m.Payload(), time.Now())
		ingest(m, rdb, e, err)
	}
}

// ingest applies one parsed event to Redis exactly once. On failure the message
// is intentionally left un-acked so a redelivery re-applies it once Redis
// recovers, but it is parked so the watchdog acks it if Redis stays down (one
// stuck message would otherwise wedge the whole QoS1 session forever).
func ingest(m mqtt.Message, rdb *redis.Client, e event, err error) {
	if err != nil {
		m.Ack()
		return
	}
	mctx, mcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer mcancel()
	if err := ingestSample(mctx, rdb, e, time.Now()); err != nil {
		logRedisError("merge", err)
		markMergeStall(m)
		return
	}
	m.Ack()
	clearMergeStall()
}

// trimAll drops samples older than the retention windows for every metric.
func trimAll(ctx context.Context, rdb *redis.Client, now time.Time, cfg config) {
	seconds := func(f float64) float64 { return f * float64(time.Hour) / float64(time.Second) }
	cutoffs := map[string]int64{
		"raw": int64(seconds(cfg.rawHours)),
		"15m": int64(seconds(cfg.d15mDays * 24)),
		"1h":  int64(seconds(cfg.d1hDays * 24)),
	}
	pipe := rdb.Pipeline()
	base := now.Unix()
	pipe.ZRemRangeByScore(ctx, wanKey, "-inf", "("+strconv.FormatInt(now.Add(-wanRetention).Truncate(time.Hour).Unix(), 10))
	pipe.ZRemRangeByScore(ctx, deviceUsageKey, "-inf", "("+strconv.FormatInt(now.Add(-deviceUsageRetention).Unix(), 10))
	for _, series := range plainKeys {
		cutoff := strconv.FormatInt(base-cutoffs[series], 10)
		for _, m := range metrics {
			pipe.ZRemRangeByScore(ctx, seriesKey(series, m), "-inf", cutoff)
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		logRedisError("trim", err)
	}
}

// ensureBackfill rebuilds Redis aggregates from PostgreSQL whenever Redis is
// fresh (pod restart or full flush); `pi-mix:initialized` marks the rebuild.
func ensureBackfill(ctx context.Context, rdb *redis.Client, db *sql.DB, cfg config) error {
	ok, err := rdb.Exists(ctx, markerKey).Result()
	if err != nil {
		return fmt.Errorf("redis exists: %w", err)
	}
	wanReady, err := rdb.Exists(ctx, wanReadyKey).Result()
	if err != nil {
		return fmt.Errorf("WAN ledger backfill marker: %w", err)
	}
	if ok == 0 || wanReady == 0 {
		if err := backfillWAN(ctx, db, rdb, time.Now()); err != nil {
			return fmt.Errorf("backfill WAN ledger: %w", err)
		}
	}
	deviceReady, err := rdb.Exists(ctx, deviceUsageCursorKey).Result()
	if err != nil {
		return fmt.Errorf("device usage backfill marker: %w", err)
	}
	if ok == 0 || deviceReady == 0 {
		if err := backfillDeviceUsage(ctx, db, rdb, time.Now()); err != nil {
			return fmt.Errorf("backfill device usage: %w", err)
		}
	}
	if ok == 1 {
		return nil
	}
	log.Print("redis empty; backfilling aggregates from postgres")
	for interval, days := range map[string]float64{"15m": cfg.d15mDays, "1h": cfg.d1hDays} {
		if err := backfillInterval(ctx, db, rdb, interval, days); err != nil {
			return fmt.Errorf("backfill %s: %w", interval, err)
		}
	}
	if err := rdb.Set(ctx, markerKey, "1", 0).Err(); err != nil {
		return fmt.Errorf("redis marker: %w", err)
	}
	log.Print("redis backfill complete")
	return nil
}

func backfillInterval(ctx context.Context, db *sql.DB, rdb *redis.Client, interval string, days float64) error {
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
SELECT metric, extract(epoch from ts)::bigint, count, sum, min, max, last, extract(epoch from last_ts)::bigint
FROM pi_sensor_data
WHERE interval=$1 AND ts >= now() - make_interval(days => $2)
ORDER BY metric, ts ASC`, interval, int(days))
	if err != nil {
		return err
	}
	defer rows.Close()

	type zsetEntry struct {
		score  int64
		member string
	}
	bulk := make(map[string][]zsetEntry)
	for rows.Next() {
		var metric string
		var ts, count, lastTS int64
		var sum, min, max, last float64
		if err := rows.Scan(&metric, &ts, &count, &sum, &min, &max, &last, &lastTS); err != nil {
			return err
		}
		if _, known := metricSensor[metric]; !known {
			continue
		}
		mb, _ := json.Marshal(agg{C: count, S: sum, Mn: min, Mx: max, L: last, Lt: lastTS})
		key := seriesKey(interval, metric)
		bulk[key] = append(bulk[key], zsetEntry{ts, string(mb)})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for key, entries := range bulk {
		for i := 0; i < len(entries); i += 500 {
			chunk := entries[i:]
			if len(chunk) > 500 {
				chunk = chunk[:500]
			}
			args := make([]any, 0, len(chunk)*2)
			for _, e := range chunk {
				args = append(args, e.score, e.member)
			}
			if err := rdb.Eval(ctx, luaBackfill, []string{key}, args...).Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

// rollupClosedHours aggregates every dirty hour whose buckets are complete
// (ended at least fifteen minutes ago) into the 1h series and appends the
// closed hour (4x15m + 1h rows) to PostgreSQL. Failures keep the dirty mark so
// the next maintenance pass retries.
func rollupClosedHours(ctx context.Context, rdb *redis.Client, db *sql.DB, now time.Time, rawHours float64) {
	if err := rollupWAN(ctx, rdb, db, now, rawHours); err != nil {
		log.Printf("rollup cudy WAN usage: %v", err)
	} else if err := rollupDeviceUsage(ctx, rdb, db, now); err != nil {
		log.Printf("rollup cudy device usage: %v", err)
	}
	cutoff := now.Add(-15 * time.Minute).Unix()
	for _, metric := range metrics {
		fields, err := rdb.HGetAll(ctx, dirtyKey(metric)).Result()
		if err != nil {
			logRedisError("hgetall "+dirtyKey(metric), err)
			continue
		}
		for hourStr := range fields {
			hour, err := strconv.ParseInt(hourStr, 10, 64)
			if err != nil || hour <= 0 || hour+3600 > cutoff {
				continue
			}
			if err := rollupHour(ctx, rdb, db, metric, hour); err != nil {
				log.Printf("rollup %s hour=%d: %v (retrying next pass)", metric, hour, err)
				continue
			}
			if err := rdb.HDel(ctx, dirtyKey(metric), hourStr).Err(); err != nil {
				logRedisError("hdel "+dirtyKey(metric), err)
			}
		}
	}
}

// rollupHour reads the four 15m buckets of a closed hour from Redis, computes
// the 1h aggregate, and writes the authoritative rows to PostgreSQL.
func rollupHour(ctx context.Context, rdb *redis.Client, db *sql.DB, metric string, hour int64) error {
	items, err := rdb.ZRangeByScoreWithScores(ctx, seriesKey("15m", metric), &redis.ZRangeBy{
		Min: strconv.FormatInt(hour, 10),
		Max: strconv.FormatInt(hour+3599, 10),
	}).Result()
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	// A bucket may still have legacy duplicate members from an old backfill
	// race. Collapse them before building the multi-row upsert: PostgreSQL
	// rejects a single INSERT ... ON CONFLICT statement that hits the same
	// conflict target twice.
	byScore := make(map[int64]agg, len(items))
	for _, z := range items {
		member, _ := z.Member.(string)
		var a agg
		if err := json.Unmarshal([]byte(member), &a); err != nil || a.C == 0 {
			continue
		}
		ts := int64(z.Score)
		if prev, ok := byScore[ts]; !ok || betterAgg(a, prev) {
			byScore[ts] = a
		}
	}
	if len(byScore) == 0 {
		return nil
	}
	scores := make([]int64, 0, len(byScore))
	for ts := range byScore {
		scores = append(scores, ts)
	}
	sort.Slice(scores, func(i, j int) bool { return scores[i] < scores[j] })

	sensor := metricSensor[metric]
	total := agg{Mn: math.Inf(1), Mx: math.Inf(-1)}
	rows := make([]pgRow, 0, len(scores)+1)
	for _, ts := range scores {
		a := byScore[ts]
		rows = append(rows, pgRow{sensor: sensor, metric: metric, interval: "15m",
			ts: ts, count: a.C, avg: a.avg(), min: a.Mn, max: a.Mx, last: a.L, sum: a.S, lastTS: a.Lt})
		addAgg(&total, a)
	}
	if total.C == 0 {
		return nil
	}
	rows = append(rows, pgRow{sensor: sensor, metric: metric, interval: "1h",
		ts: hour, count: total.C, avg: total.avg(), min: total.Mn, max: total.Mx, last: total.L, sum: total.S, lastTS: total.Lt})
	if err := flushRows(ctx, db, rows); err != nil {
		return err
	}

	// The API reads the 1h Redis series for windows wider than the 15m
	// retention. Keep it in sync with the authoritative row just written.
	hmember, err := json.Marshal(total)
	if err != nil {
		return err
	}
	hkey := seriesKey("1h", metric)
	hourStr := strconv.FormatInt(hour, 10)
	// Plain pipeline: the pi-mix Redis ACL does not grant MULTI/EXEC, so a
	// TxPipelined transaction aborts here. Removing the old score first keeps
	// the ZSET free of duplicate members.
	pipe := rdb.Pipeline()
	pipe.ZRemRangeByScore(ctx, hkey, hourStr, hourStr)
	pipe.ZAdd(ctx, hkey, redis.Z{Score: float64(hour), Member: string(hmember)})
	_, err = pipe.Exec(ctx)
	return err
}

// betterAgg reports whether a is a more complete bucket aggregate than b.
func betterAgg(a, b agg) bool {
	if a.C != b.C {
		return a.C > b.C
	}
	return a.Lt > b.Lt
}

// betterRow reports whether a is a more complete PostgreSQL row than b.
func betterRow(a, b pgRow) bool {
	if a.count != b.count {
		return a.count > b.count
	}
	return a.lastTS > b.lastTS
}

// flushRows is a single multi-row upsert. Rows are authoritative snapshots
// (overwrite), not additive, because Redis is the source of truth.
func flushRows(ctx context.Context, db *sql.DB, rows []pgRow) error {
	if len(rows) == 0 {
		return nil
	}
	type rowKey struct {
		sensor, metric, interval string
		ts                       int64
	}
	seen := make(map[rowKey]int, len(rows))
	unique := make([]pgRow, 0, len(rows))
	for _, r := range rows {
		k := rowKey{r.sensor, r.metric, r.interval, r.ts}
		if i, ok := seen[k]; ok {
			if betterRow(r, unique[i]) {
				unique[i] = r
			}
			continue
		}
		seen[k] = len(unique)
		unique = append(unique, r)
	}
	rows = unique
	var sb strings.Builder
	sb.WriteString("INSERT INTO pi_sensor_data(sensor,metric,interval,ts,count,avg,min,max,last,sum,last_ts) VALUES ")
	args := make([]any, 0, len(rows)*10)
	for i, r := range rows {
		if i > 0 {
			sb.WriteString(",")
		}
		b := i*10 + 1
		fmt.Fprintf(&sb, "($%d,$%d,'%s',to_timestamp($%d),$%d,$%d,$%d,$%d,$%d,$%d,to_timestamp($%d))",
			b, b+1, r.interval, b+2, b+3, b+4, b+5, b+6, b+7, b+8, b+9)
		args = append(args, r.sensor, r.metric, r.ts, r.count, r.avg, r.min, r.max, r.last, r.sum, r.lastTS)
	}
	sb.WriteString(" ON CONFLICT(sensor,metric,interval,ts) DO UPDATE SET count=EXCLUDED.count,avg=EXCLUDED.avg,min=EXCLUDED.min,max=EXCLUDED.max,last=EXCLUDED.last,sum=EXCLUDED.sum,last_ts=EXCLUDED.last_ts")
	_, err := db.ExecContext(ctx, sb.String(), args...)
	return err
}

var lastPruneUnix atomic.Int64

// prunePGAtMostDaily removes PostgreSQL rows that can no longer be backfilled
// into Redis, keeping durable storage aligned with the retention windows. The
// ten-minute maintenance cadence is throttled to once per day to protect the
// spinner HDD.
func prunePGAtMostDaily(ctx context.Context, db *sql.DB, cfg config) {
	if time.Since(time.Unix(lastPruneUnix.Load(), 0)) < 24*time.Hour {
		return
	}
	queries := []string{
		fmt.Sprintf("DELETE FROM pi_sensor_data WHERE interval='15m' AND ts < now() - make_interval(days => %d)", int(cfg.d15mDays)),
		fmt.Sprintf("DELETE FROM pi_sensor_data WHERE interval='1h' AND ts < now() - make_interval(days => %d)", int(cfg.d1hDays)),
	}
	for _, q := range queries {
		if _, err := db.ExecContext(ctx, q); err != nil {
			log.Printf("postgres prune: %v", err)
			return
		}
	}
	lastPruneUnix.Store(time.Now().Unix())
	log.Printf("postgres history pruned to retention windows")
}

func runMaintenance(ctx context.Context, rdb *redis.Client, db *sql.DB, cfg config, now time.Time) {
	trimAll(ctx, rdb, now, cfg)
	if err := ensureBackfill(ctx, rdb, db, cfg); err != nil {
		log.Printf("backfill: %v", err)
	}
	rollupClosedHours(ctx, rdb, db, now, cfg.rawHours)
	prunePGAtMostDaily(ctx, db, cfg)
}

func main() {
	cfg := defaultConfig()
	rdb := redis.NewClient(&redis.Options{
		Addr:            env("REDIS_ADDR", "redis.database.svc.cluster.local:6379"),
		Username:        os.Getenv("REDIS_USERNAME"),
		Password:        os.Getenv("REDIS_PASSWORD"),
		Protocol:        2,
		DisableIdentity: true,
	})
	defer rdb.Close()

	u := url.URL{Scheme: "postgres", Host: env("PG_HOST", "postgres.database.svc.cluster.local") + ":" + env("PG_PORT", "5432"), Path: env("PG_DB", "pi_mix"), User: url.UserPassword(env("PG_USER", "pi_mix_writer"), os.Getenv("PG_PASSWORD"))}
	q := u.Query()
	q.Set("sslmode", env("PG_SSLMODE", "disable"))
	q.Set("connect_timeout", "5")
	u.RawQuery = q.Encode()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	db.SetConnMaxLifetime(10 * time.Minute)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	cycles := cycleStore{db: db, rdb: rdb}
	cycleCtx, cancelCycles := context.WithTimeout(ctx, 8*time.Second)
	publishRollupMetrics(cycleCtx, rdb)
	cycles.sync(cycleCtx)
	cancelCycles()

	// Rebuild Redis from PostgreSQL before consuming MQTT. Doing this first
	// removes the startup race where a QoS1 backlog replay and the backfill
	// write the same 15m bucket at the same time. The maintenance loop keeps a
	// safe retry (luaBackfill) for a Redis flush that happens while running.
	backfillCtx, cancelBackfill := context.WithTimeout(ctx, 4*time.Minute)
	if err := ensureBackfill(backfillCtx, rdb, db, cfg); err != nil {
		log.Printf("backfill: %v (continuing; maintenance will retry)", err)
	}
	cancelBackfill()

	opts := mqtt.NewClientOptions().AddBroker(env("MQTT_BROKER", "tcp://mosquitto.iot.svc.cluster.local:1883")).SetClientID(env("MQTT_CLIENT_ID", "pi-mix-ingestor"))
	// A clean session avoids replaying a broker-queued QoS1 message before
	// OnConnect has registered the subscription. Such a replay is never acked
	// and wedges the whole session (no further messages are delivered). The
	// broker has persistence disabled, so a resumed session only holds an
	// in-memory backlog; losing that backlog across a short outage is far
	// better than a permanently stalled ingestor.
	opts.SetCleanSession(true).SetAutoAckDisabled(true).SetConnectRetry(true).SetConnectTimeout(5 * time.Second).SetConnectRetryInterval(3 * time.Second)
	opts.SetUsername(os.Getenv("MQTT_USERNAME")).SetPassword(os.Getenv("MQTT_PASSWORD"))
	opts.OnConnect = func(c mqtt.Client) {
		ok := true
		for _, topic := range strings.Split(env("MQTT_TOPIC", "pi/dht11,pi/ldr,pi/scale,cudy/telemetry/+"), ",") {
			t := c.Subscribe(strings.TrimSpace(topic), 1, routeHandler(strings.TrimSpace(topic), rdb))
			if !t.WaitTimeout(5*time.Second) || t.Error() != nil {
				log.Print("MQTT subscription failed")
				ok = false
			}
		}
		if ok {
			log.Print("MQTT connected and subscribed")
		}
	}
	client := mqtt.NewClient(opts)
	client.Connect()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/cudy/cycles", cycles.handleChange)
	mux.HandleFunc("PUT /internal/cudy/cycles/{id}", cycles.handleChange)
	mux.HandleFunc("PUT /internal/cudy/config", cycles.handleChange)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if !client.IsConnected() {
			http.Error(w, "mqtt unavailable", 503)
			return
		}
		if err := rdb.Ping(ctx).Err(); err != nil {
			http.Error(w, "redis unavailable", 503)
			return
		}
		if err := db.PingContext(ctx); err != nil {
			http.Error(w, "postgres unavailable", 503)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	server := &http.Server{Addr: env("HTTP_ADDR", ":8090"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Print(err)
			cancel()
		}
	}()

	maintCtx, stopMaint := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var maintBusy atomic.Bool
	run := func() {
		if !maintBusy.CompareAndSwap(false, true) {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer maintBusy.Store(false)
			mctx, mcancel := context.WithTimeout(maintCtx, 4*time.Minute)
			defer mcancel()
			cycleCtx, done := context.WithTimeout(mctx, 8*time.Second)
			publishRollupMetrics(cycleCtx, rdb)
			cycles.sync(cycleCtx)
			done()
			runMaintenance(mctx, rdb, db, cfg, time.Now())
		}()
	}
	go func() {
		time.Sleep(30 * time.Second)
		run()
	}()
	maintenance := time.NewTicker(10 * time.Minute)
	defer maintenance.Stop()

run:
	for {
		select {
		case <-maintenance.C:
			run()
		case <-ctx.Done():
			break run
		}
	}

	stopMaint()
	client.Disconnect(250)
	wg.Wait()
	shutdown, done := context.WithTimeout(context.Background(), 3*time.Second)
	defer done()
	server.Shutdown(shutdown)
}
