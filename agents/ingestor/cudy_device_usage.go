package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

const (
	deviceUsageKey       = "pi-mix:cudy:device_usage:1h"
	deviceUsageCursorKey = "pi-mix:cudy:device_usage:cursor"
	deviceClientsKey     = "pi-mix:cudy:clients"
	deviceUsageRetention = 90 * 24 * time.Hour
	deviceSnapshotWindow = 24 * time.Hour
	maxDeviceSampleGap   = 180
	hourSeconds          = 3600
	unattributedMAC      = "UNATTRIBUTED"
)

// Advancing the cursor and replacing a bucket are atomic. A failure after
// PostgreSQL commits leaves the cursor unchanged, so the hour can be retried.
const luaDeviceUsage = `
for i = 2, #ARGV, 2 do
  redis.call('ZREMRANGEBYSCORE', KEYS[1], ARGV[i], ARGV[i])
  redis.call('ZADD', KEYS[1], ARGV[i], ARGV[i + 1])
end
if ARGV[1] ~= '' then redis.call('SET', KEYS[2], ARGV[1]) end
return 1
`

type deviceSnapshot struct {
	TS      int64           `json:"ts"`
	Clients []deviceReading `json:"clients"`
}

type deviceReading struct {
	MAC      string  `json:"mac"`
	Hostname string  `json:"hostname"`
	ConnType string  `json:"conn_type"`
	Online   *bool   `json:"online"`
	UpKbps   float64 `json:"up_kbps"`
	DownKbps float64 `json:"down_kbps"`
}

type deviceUsageRow struct {
	MAC             string `json:"mac"`
	Hostname        string `json:"hostname"`
	ConnType        string `json:"conn_type"`
	RawBytes        int64  `json:"raw_bytes"`
	ReconciledBytes int64  `json:"reconciled_bytes"`
	SampleCount     int    `json:"sample_count"`
}

type deviceUsageBucket struct {
	BucketTS int64            `json:"bucket_ts"`
	WANBytes int64            `json:"wan_bytes"`
	Devices  []deviceUsageRow `json:"devices"`
}

func integrateDeviceUsage(hour int64, snapshots []deviceSnapshot) []deviceUsageRow {
	type estimate struct {
		row   deviceUsageRow
		bytes float64
	}
	devices := make(map[string]*estimate)
	for i := 1; i < len(snapshots); i++ {
		prev, next := snapshots[i-1], snapshots[i]
		end := min(next.TS, prev.TS+maxDeviceSampleGap, hour+hourSeconds)
		dt := end - max(prev.TS, hour)
		if dt <= 0 {
			continue
		}
		seen := make(map[string]bool, len(prev.Clients))
		for _, client := range prev.Clients {
			if client.Online != nil && !*client.Online {
				continue
			}
			addr, err := net.ParseMAC(strings.TrimSpace(client.MAC))
			if err != nil || len(addr) != 6 {
				continue
			}
			mac := strings.ToUpper(addr.String())
			if seen[mac] {
				continue
			}
			seen[mac] = true
			device := devices[mac]
			if device == nil {
				device = &estimate{row: deviceUsageRow{MAC: mac}}
				devices[mac] = device
			}
			if client.Hostname != "" {
				device.row.Hostname = client.Hostname
			}
			if client.ConnType != "" {
				device.row.ConnType = client.ConnType
			}
			device.bytes += (max(client.UpKbps, 0) + max(client.DownKbps, 0)) * 125 * float64(dt)
			device.row.SampleCount++
		}
	}
	rows := make([]deviceUsageRow, 0, len(devices))
	for _, device := range devices {
		device.row.RawBytes = int64(math.Round(device.bytes))
		rows = append(rows, device.row)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].MAC < rows[j].MAC })
	return rows
}

func reconcileDeviceUsage(rows []deviceUsageRow, wan int64) []deviceUsageRow {
	var raw uint64
	for _, row := range rows {
		raw += uint64(row.RawBytes)
	}
	if raw <= uint64(wan) {
		for i := range rows {
			rows[i].ReconciledBytes = rows[i].RawBytes
		}
		// Keep a row even for a measured zero-traffic hour with no clients.
		if residual := wan - int64(raw); residual > 0 || len(rows) == 0 {
			rows = append(rows, deviceUsageRow{MAC: unattributedMAC, ReconciledBytes: residual})
		}
		return rows
	}

	// Allocate exact integer bytes with largest remainders and a stable MAC
	// tie break. A rounded result must sum to the measured WAN total.
	type remainder struct {
		index int
		value uint64
	}
	remainders := make([]remainder, len(rows))
	left := wan
	for i := range rows {
		high, low := bits.Mul64(uint64(rows[i].RawBytes), uint64(wan))
		whole, fraction := bits.Div64(high, low, raw)
		rows[i].ReconciledBytes = int64(whole)
		left -= int64(whole)
		remainders[i] = remainder{i, fraction}
	}
	sort.Slice(remainders, func(i, j int) bool {
		a, b := remainders[i], remainders[j]
		if a.value != b.value {
			return a.value > b.value
		}
		return rows[a.index].MAC < rows[b.index].MAC
	})
	for _, extra := range remainders[:left] {
		rows[extra.index].ReconciledBytes++
	}
	return rows
}

func readDeviceSnapshots(ctx context.Context, rdb *redis.Client, hour int64) ([]deviceSnapshot, error) {
	// A preceding sample older than the integration cap cannot overlap the hour.
	items, err := rdb.ZRangeByScoreWithScores(ctx, deviceClientsKey, &redis.ZRangeBy{
		Min: strconv.FormatInt(hour-maxDeviceSampleGap, 10),
		Max: "(" + strconv.FormatInt(hour+hourSeconds, 10),
	}).Result()
	if err != nil {
		return nil, err
	}
	snapshots := make([]deviceSnapshot, 0, len(items))
	for _, item := range items {
		var snapshot deviceSnapshot
		if err := json.Unmarshal([]byte(item.Member.(string)), &snapshot); err != nil || snapshot.Clients == nil {
			continue
		}
		snapshot.TS = int64(item.Score)
		n := len(snapshots)
		if n > 0 && (snapshot.TS < hour || snapshots[n-1].TS == snapshot.TS) {
			snapshots[n-1] = snapshot
		} else {
			snapshots = append(snapshots, snapshot)
		}
	}
	return snapshots, nil
}

// Each quarter's last cumulative counter is a boundary reading. Start with
// the preceding quarter so traffic in the first quarter is included.
func wanCounterDelta(items []redis.Z, hour int64) (int64, bool) {
	var quarters [5]agg
	for _, item := range items {
		var reading agg
		if err := json.Unmarshal([]byte(item.Member.(string)), &reading); err != nil || reading.C <= 0 || reading.L < 0 {
			continue
		}
		index := (int64(item.Score) - (hour - bucketSecs)) / bucketSecs
		if index >= 0 && index < int64(len(quarters)) && betterAgg(reading, quarters[index]) {
			quarters[index] = reading
		}
	}
	var delta float64
	for i, reading := range quarters {
		if reading.C == 0 {
			return 0, false
		}
		if i > 0 {
			step := reading.L - quarters[i-1].L
			if step < 0 {
				step = reading.L // Counter reset within this quarter.
			}
			delta += step
		}
	}
	return int64(math.Round(delta)), true
}

func readHourlyWAN(ctx context.Context, rdb *redis.Client, hour int64) (int64, bool, error) {
	window := &redis.ZRangeBy{
		Min: strconv.FormatInt(hour-bucketSecs, 10),
		Max: "(" + strconv.FormatInt(hour+hourSeconds, 10),
	}
	pipe := rdb.Pipeline()
	rx := pipe.ZRangeByScoreWithScores(ctx, seriesKey("15m", "cudy_cellular_rx_bytes"), window)
	tx := pipe.ZRangeByScoreWithScores(ctx, seriesKey("15m", "cudy_cellular_tx_bytes"), window)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, false, err
	}
	down, downOK := wanCounterDelta(rx.Val(), hour)
	up, upOK := wanCounterDelta(tx.Val(), hour)
	if downOK && upOK {
		return down + up, true, nil
	}
	items, err := rdb.ZRangeByScoreWithScores(ctx, seriesKey("15m", "cudy_total_bytes"), window).Result()
	if err != nil {
		return 0, false, err
	}
	total, ok := wanCounterDelta(items, hour)
	return total, ok, nil
}

func persistDeviceUsage(ctx context.Context, db *sql.DB, bucket deviceUsageBucket) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	body, err := json.Marshal(bucket.Devices)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO cudy_device_usage_hourly (bucket_ts, mac, hostname, conn_type, raw_bytes, reconciled_bytes, wan_bytes, sample_count)
SELECT $1, mac, hostname, conn_type, raw_bytes, reconciled_bytes, $2, sample_count
FROM jsonb_to_recordset($3::jsonb) AS d(mac text, hostname text, conn_type text, raw_bytes bigint, reconciled_bytes bigint, sample_count integer)
ON CONFLICT (bucket_ts, mac) DO UPDATE SET hostname=EXCLUDED.hostname, conn_type=EXCLUDED.conn_type,
  raw_bytes=EXCLUDED.raw_bytes, reconciled_bytes=EXCLUDED.reconciled_bytes, wan_bytes=EXCLUDED.wan_bytes,
  sample_count=EXCLUDED.sample_count`, bucket.BucketTS, bucket.WANBytes, string(body))
	if err != nil {
		return err
	}
	macs := make([]string, 0, len(bucket.Devices))
	for _, row := range bucket.Devices {
		macs = append(macs, row.MAC)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM cudy_device_usage_hourly WHERE bucket_ts=$1 AND NOT (mac=ANY($2))`, bucket.BucketTS, pq.Array(macs)); err != nil {
		return err
	}
	return tx.Commit()
}

func mirrorDeviceUsage(ctx context.Context, rdb *redis.Client, cursor string, buckets []deviceUsageBucket) error {
	args := make([]any, 1, 1+len(buckets)*2)
	args[0] = cursor
	for _, bucket := range buckets {
		body, err := json.Marshal(bucket)
		if err != nil {
			return err
		}
		args = append(args, bucket.BucketTS, string(body))
	}
	return rdb.Eval(ctx, luaDeviceUsage, []string{deviceUsageKey, deviceUsageCursorKey}, args...).Err()
}

func backfillDeviceUsage(ctx context.Context, db *sql.DB, rdb *redis.Client, now time.Time) error {
	rows, err := db.QueryContext(ctx, `
SELECT bucket_ts, mac, hostname, conn_type, raw_bytes, reconciled_bytes, wan_bytes, sample_count
FROM cudy_device_usage_hourly WHERE bucket_ts >= $1 ORDER BY bucket_ts, mac`, now.Add(-deviceUsageRetention).Unix())
	if err != nil {
		return err
	}
	defer rows.Close()

	batch := make([]deviceUsageBucket, 0, 100)
	var latest int64
	for rows.Next() {
		var ts, wan int64
		var row deviceUsageRow
		if err := rows.Scan(&ts, &row.MAC, &row.Hostname, &row.ConnType, &row.RawBytes, &row.ReconciledBytes, &wan, &row.SampleCount); err != nil {
			return err
		}
		if len(batch) == 0 || latest != ts {
			if len(batch) == cap(batch) {
				if err := mirrorDeviceUsage(ctx, rdb, "", batch); err != nil {
					return err
				}
				batch = batch[:0]
			}
			batch = append(batch, deviceUsageBucket{BucketTS: ts, WANBytes: wan})
			latest = ts
		}
		bucket := &batch[len(batch)-1]
		bucket.Devices = append(bucket.Devices, row)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return mirrorDeviceUsage(ctx, rdb, strconv.FormatInt(latest, 10), batch)
}

func rollupDeviceUsage(ctx context.Context, rdb *redis.Client, db *sql.DB, now time.Time) error {
	cursor, err := rdb.Get(ctx, deviceUsageCursorKey).Int64()
	if err != nil {
		return err
	}
	// The initial run and post-outage catch-up use the retained client window.
	start := now.Add(-deviceSnapshotWindow).Truncate(time.Hour).Add(time.Hour).Unix()
	closedThrough := now.Add(-15 * time.Minute).Truncate(time.Hour).Unix()
	for hour := max(start, cursor+hourSeconds); hour < closedThrough; hour += hourSeconds {
		wan, available, err := readHourlyWAN(ctx, rdb, hour)
		if err != nil {
			return fmt.Errorf("hour %d WAN counters: %w", hour, err)
		}
		var buckets []deviceUsageBucket
		if available {
			snapshots, err := readDeviceSnapshots(ctx, rdb, hour)
			if err != nil {
				return fmt.Errorf("hour %d client snapshots: %w", hour, err)
			}
			bucket := deviceUsageBucket{BucketTS: hour, WANBytes: wan, Devices: reconcileDeviceUsage(integrateDeviceUsage(hour, snapshots), wan)}
			if err := persistDeviceUsage(ctx, db, bucket); err != nil {
				return fmt.Errorf("hour %d PostgreSQL: %w", hour, err)
			}
			buckets = append(buckets, bucket)
		}
		if err := mirrorDeviceUsage(ctx, rdb, strconv.FormatInt(hour, 10), buckets); err != nil {
			return fmt.Errorf("hour %d Redis mirror: %w", hour, err)
		}
	}
	return nil
}
