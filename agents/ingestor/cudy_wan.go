package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

const (
	wanKey              = "pi-mix:cudy:wan:1h"
	wanReadyKey         = "pi-mix:cudy:wan:initialized"
	wanRetention        = 90 * 24 * time.Hour
	wanQuarterRetention = 30 * 24 * time.Hour
)

var wanMetrics = []string{"cudy_cellular_rx_bytes", "cudy_cellular_tx_bytes", "cudy_total_bytes"}

type wanReading struct {
	ts, bytes, samples int64
}

type wanSpan struct {
	Start   int64 `json:"start_ts"`
	End     int64 `json:"end_ts"`
	Total   int64 `json:"total_bytes"`
	Covered int64 `json:"coverage_seconds"`
}

type wanHour struct {
	Hour     int64     `json:"hour_ts"`
	RX       int64     `json:"rx_bytes"`
	TX       int64     `json:"tx_bytes"`
	Total    int64     `json:"total_bytes"`
	Samples  int64     `json:"sample_count"`
	Resets   int64     `json:"reset_count"`
	Firmware *int64    `json:"firmware_total_delta_bytes"`
	Covered  int64     `json:"coverage_seconds"`
	Quarters []wanSpan `json:"quarters,omitempty"`
	Source   string    `json:"source"`
}

// Integrate each interface counter independently: a TX reset can coincide
// with a growing RX counter, and their scalar MQTT publications can straddle
// a second. The last sample before a bucket seeds its opening delta.
func integrateWAN(series [3][]wanReading, start, end, width, cadence int64, source string) []wanHour {
	type segment struct {
		bytes, samples, covered, resets [3]int64
	}
	slots := map[int64]*segment{}
	for metric, points := range series {
		for i := 1; i < len(points); i++ {
			prev, next := points[i-1], points[i]
			if next.ts <= prev.ts || next.ts < start || next.ts >= end {
				continue
			}
			slot := next.ts - next.ts%width
			part := slots[slot]
			if part == nil {
				part = &segment{}
				slots[slot] = part
			}
			delta := next.bytes - prev.bytes
			if delta < 0 {
				delta = next.bytes
				part.resets[metric]++
			}
			part.bytes[metric] += delta
			part.samples[metric] += next.samples
			part.covered[metric] += min(next.ts-prev.ts, cadence)
		}
	}

	hours := make([]wanHour, 0, (end-start)/hourSeconds+1)
	for hour := start; hour < end; hour += hourSeconds {
		bucket := wanHour{Hour: hour, Source: source}
		var rxSamples, txSamples, rxCovered, txCovered int64
		for slot := hour; slot < min(hour+hourSeconds, end); slot += width {
			p := slots[slot]
			if p == nil {
				continue
			}
			spanEnd := min(slot+width, end)
			bucket.RX += p.bytes[0]
			bucket.TX += p.bytes[1]
			rxSamples += p.samples[0]
			txSamples += p.samples[1]
			rxCovered += p.covered[0]
			txCovered += p.covered[1]
			bucket.Resets += p.resets[0] + p.resets[1]
			if p.samples[2] > 0 {
				if bucket.Firmware == nil {
					bucket.Firmware = new(int64)
				}
				*bucket.Firmware += p.bytes[2]
			}
			if width < hourSeconds && (p.samples[0] > 0 || p.samples[1] > 0) {
				bucket.Quarters = append(bucket.Quarters, wanSpan{
					Start: slot, End: spanEnd, Total: p.bytes[0] + p.bytes[1],
					Covered: min(spanEnd-slot, p.covered[0], p.covered[1]),
				})
			}
		}
		bucket.Samples = min(rxSamples, txSamples)
		bucket.Covered = min(hourSeconds, rxCovered, txCovered)
		if width < hourSeconds {
			bucket.Covered = 0
			for _, span := range bucket.Quarters {
				bucket.Covered += span.Covered
			}
		}
		if rxSamples+txSamples > 0 {
			bucket.Total = bucket.RX + bucket.TX
			hours = append(hours, bucket)
		}
	}
	return hours
}

func historicalWAN(ctx context.Context, db *sql.DB, start, end int64) ([]wanHour, error) {
	rows, err := db.QueryContext(ctx, `
SELECT metric, interval, extract(epoch FROM ts)::bigint, count, last
FROM pi_sensor_data
WHERE sensor='cudy' AND metric=ANY($1) AND ts >= to_timestamp($2) AND ts < to_timestamp($3)
ORDER BY ts`, pq.Array(wanMetrics), start-hourSeconds, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Choose one resolution per hour for all counters. A partially retained
	// quarter set must not replace a more complete hourly rollup.
	type hourReadings struct {
		quarters, hourly [3][]wanReading
	}
	history := map[int64]*hourReadings{}
	for rows.Next() {
		var metric, interval string
		var ts, count int64
		var value float64
		if err := rows.Scan(&metric, &interval, &ts, &count, &value); err != nil {
			return nil, err
		}
		if count <= 0 || value < 0 || math.IsNaN(value) || value >= float64(math.MaxInt64) {
			continue
		}
		index := 0
		for wanMetrics[index] != metric {
			index++
		}
		hour := ts - ts%hourSeconds
		h := history[hour]
		if h == nil {
			h = &hourReadings{}
			history[hour] = h
		}
		reading := wanReading{ts, int64(math.Round(value)), count}
		if interval == "15m" {
			h.quarters[index] = append(h.quarters[index], reading)
		} else {
			h.hourly[index] = append(h.hourly[index], reading)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var previous [3]wanReading
	var buckets []wanHour
	for hour := start - hourSeconds; hour < end; hour += hourSeconds {
		h := history[hour]
		if h == nil {
			continue
		}
		readings, width, source := h.quarters, int64(bucketSecs), "15m"
		for metric := range 2 {
			var count int64
			for _, p := range h.quarters[metric] {
				count += p.samples
			}
			if len(h.hourly[metric]) > 0 && count < h.hourly[metric][0].samples {
				readings, width, source = h.hourly, hourSeconds, "1h"
				break
			}
		}
		for i, points := range readings {
			if len(points) > 0 {
				if previous[i].samples > 0 {
					readings[i] = append([]wanReading{previous[i]}, points...)
				}
				previous[i] = points[len(points)-1]
			}
		}
		if hour >= start {
			buckets = append(buckets, integrateWAN(readings, hour, hour+hourSeconds, width, width, source)...)
		}
	}
	return buckets, nil
}

func mirrorWAN(ctx context.Context, rdb *redis.Client, buckets []wanHour, now time.Time) error {
	for i := 0; i < len(buckets); i += 100 {
		args := make([]any, 0, 201)
		args = append(args, "") // Reuse atomic score replacement without advancing a cursor.
		for _, bucket := range buckets[i:min(i+100, len(buckets))] {
			if bucket.Hour < now.Add(-wanQuarterRetention).Unix() {
				bucket.Quarters = nil
			}
			body, err := json.Marshal(bucket)
			if err != nil {
				return err
			}
			args = append(args, bucket.Hour, string(body))
		}
		if err := rdb.Eval(ctx, luaDeviceUsage, []string{wanKey, wanReadyKey}, args...).Err(); err != nil {
			return err
		}
	}
	return nil
}

func persistWAN(ctx context.Context, db *sql.DB, buckets []wanHour, live bool) error {
	if len(buckets) == 0 {
		return nil
	}
	body, err := json.Marshal(buckets)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
INSERT INTO cudy_wan_usage_hourly (hour_ts, rx_bytes, tx_bytes, sample_count, reset_count, firmware_total_delta_bytes, details)
SELECT (j->>'hour_ts')::bigint, (j->>'rx_bytes')::bigint, (j->>'tx_bytes')::bigint,
       (j->>'sample_count')::integer, (j->>'reset_count')::integer, (j->>'firmware_total_delta_bytes')::bigint, j
FROM jsonb_array_elements($1::jsonb) AS j
ON CONFLICT (hour_ts) DO UPDATE SET rx_bytes=EXCLUDED.rx_bytes, tx_bytes=EXCLUDED.tx_bytes,
  sample_count=EXCLUDED.sample_count, reset_count=EXCLUDED.reset_count,
  firmware_total_delta_bytes=EXCLUDED.firmware_total_delta_bytes, details=EXCLUDED.details
WHERE $2 AND cudy_wan_usage_hourly.details IS DISTINCT FROM EXCLUDED.details`, string(body), live)
	return err
}

func backfillWAN(ctx context.Context, db *sql.DB, rdb *redis.Client, now time.Time) error {
	start := now.Add(-wanRetention).Truncate(time.Hour).Unix()
	end := now.Add(-15 * time.Minute).Truncate(time.Hour).Unix()
	buckets, err := historicalWAN(ctx, db, start, end)
	if err != nil {
		return err
	}
	if err := persistWAN(ctx, db, buckets, false); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `SELECT details FROM cudy_wan_usage_hourly WHERE hour_ts >= $1 ORDER BY hour_ts`, start)
	if err != nil {
		return err
	}
	defer rows.Close()
	buckets = buckets[:0]
	for rows.Next() {
		var body []byte
		var b wanHour
		if err := rows.Scan(&body); err != nil {
			return err
		}
		if err := json.Unmarshal(body, &b); err != nil {
			return err
		}
		buckets = append(buckets, b)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := mirrorWAN(ctx, rdb, buckets, now); err != nil {
		return err
	}
	return rdb.Set(ctx, wanReadyKey, "1", 0).Err()
}

func rollupWAN(ctx context.Context, rdb *redis.Client, db *sql.DB, now time.Time, rawHours float64) error {
	// Keep a complete hour plus a predecessor inside the retained raw tail.
	cut := now.Unix() - int64(rawHours*hourSeconds)
	start := (cut/hourSeconds + 2) * hourSeconds
	var series [3][]wanReading
	pipe := rdb.Pipeline()
	queries := make([]*redis.StringSliceCmd, len(wanMetrics))
	for i, metric := range wanMetrics {
		queries[i] = pipe.ZRangeByScore(ctx, seriesKey("raw", metric), &redis.ZRangeBy{
			Min: strconv.FormatInt(cut, 10), Max: strconv.FormatInt(now.Unix()-1, 10),
		})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	for i, query := range queries {
		for _, member := range query.Val() {
			stamp, value, _ := strings.Cut(member, ":")
			ts, tsErr := strconv.ParseInt(stamp, 10, 64)
			bytes, valueErr := strconv.ParseFloat(value, 64)
			if tsErr == nil && valueErr == nil && bytes >= 0 && bytes < float64(math.MaxInt64) {
				series[i] = append(series[i], wanReading{ts, int64(math.Round(bytes)), 1})
			}
		}
	}
	if start >= now.Unix() {
		return fmt.Errorf("raw retention %.2f hours is too short for WAN rollup", rawHours)
	}
	buckets := integrateWAN(series, start, now.Unix(), bucketSecs, 120, "raw")
	// Wait out the same late-sample window as the sensor rollup. Redis may
	// show the current hour while PostgreSQL stores completed hours only.
	closed := now.Add(-15 * time.Minute).Truncate(time.Hour).Unix()
	n := sort.Search(len(buckets), func(i int) bool { return buckets[i].Hour >= closed })
	if err := persistWAN(ctx, db, buckets[:n], true); err != nil {
		return err
	}
	return mirrorWAN(ctx, rdb, buckets, now)
}

func readHourlyWAN(ctx context.Context, rdb *redis.Client, hour int64) (int64, bool, error) {
	ts := strconv.FormatInt(hour, 10)
	members, err := rdb.ZRangeByScore(ctx, wanKey, &redis.ZRangeBy{Min: ts, Max: ts}).Result()
	if err != nil || len(members) == 0 {
		return 0, false, err
	}
	var bucket wanHour
	if err := json.Unmarshal([]byte(members[0]), &bucket); err != nil {
		return 0, false, err
	}
	return bucket.Total, true, nil
}
