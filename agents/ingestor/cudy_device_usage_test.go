package main

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestReconcileDeviceUsage(t *testing.T) {
	tests := []struct {
		name string
		raw  []int64
		wan  int64
		want []int64
	}{
		{"proportional scaling", []int64{9, 3}, 8, []int64{6, 2}},
		{"exact rounding with MAC tie break", []int64{1, 1, 1}, 2, []int64{1, 1, 0}},
		{"residual", []int64{3, 4}, 11, []int64{3, 4, 4}},
		{"empty clients", nil, 11, []int64{11}},
		{"empty zero-traffic hour", nil, 0, []int64{0}},
		{"measured WAN zero", []int64{3}, 0, []int64{0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rows []deviceUsageRow
			for i, raw := range tt.raw {
				rows = append(rows, deviceUsageRow{MAC: fmt.Sprintf("AA:BB:CC:DD:EE:%02X", i), RawBytes: raw})
			}
			got := reconcileDeviceUsage(rows, tt.wan)
			var amounts []int64
			var sum int64
			for i, row := range got {
				sum += row.ReconciledBytes
				amounts = append(amounts, row.ReconciledBytes)
				if i < len(tt.raw) && row.RawBytes != tt.raw[i] {
					t.Fatalf("raw estimate changed: %+v", row)
				}
			}
			if sum != tt.wan || !reflect.DeepEqual(amounts, tt.want) {
				t.Fatalf("allocations = %v (sum %d), want %v (sum %d)", amounts, sum, tt.want, tt.wan)
			}
			if len(got) > len(tt.raw) && got[len(got)-1].MAC != unattributedMAC {
				t.Fatalf("expected residual row: %+v", got[len(got)-1])
			}
		})
	}
}

func TestIntegrateDeviceUsageClipsAndClamps(t *testing.T) {
	const hour = int64(3600)
	first := deviceReading{MAC: " aa-bb-cc-dd-ee-ff ", Hostname: "Laptop", ConnType: "WiFi", UpKbps: 3.5, DownKbps: 4.5}
	next := deviceReading{MAC: "AA:BB:CC:DD:EE:FF", Hostname: "New name", UpKbps: 8}
	offline := false
	snapshots := []deviceSnapshot{
		{TS: hour - 30, Clients: []deviceReading{first, first}},
		{TS: hour + 30, Clients: []deviceReading{next, {MAC: "11:22:33:44:55:66", UpKbps: 100, Online: &offline}}},
		{TS: hour + 900},
	}
	got := integrateDeviceUsage(hour, snapshots)
	want := []deviceUsageRow{{MAC: "AA:BB:CC:DD:EE:FF", Hostname: "New name", ConnType: "WiFi", RawBytes: 210000, SampleCount: 2}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("device integration = %+v, want %+v", got, want)
	}
}

func TestWANCounterDelta(t *testing.T) {
	const hour = int64(3600)
	var items []redis.Z
	for i, value := range []float64{100, 200, 25, 50, 90} {
		body := mustJSON(t, agg{C: 1, L: value, Lt: hour + int64(i)*bucketSecs - 1})
		items = append(items, redis.Z{Score: float64(hour + int64(i-1)*bucketSecs), Member: string(body)})
	}
	if delta, ok := wanCounterDelta(items, hour); !ok || delta != 190 {
		t.Fatalf("WAN delta = %d, %v, want 190, true", delta, ok)
	}
	if _, ok := wanCounterDelta(items[1:], hour); ok {
		t.Fatal("WAN hour without a baseline was marked complete")
	}
}

func TestDeviceUsageRollupAndBackfill(t *testing.T) {
	rdb := testRedis(t)
	db := testPG(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Hour).Add(20 * time.Minute)
	hour := now.Truncate(time.Hour).Add(-time.Hour).Unix()
	rx := seriesKey("15m", "cudy_cellular_rx_bytes")
	tx := seriesKey("15m", "cudy_cellular_tx_bytes")
	keys := []string{deviceUsageKey, deviceUsageCursorKey, deviceClientsKey, rx, tx}
	t.Cleanup(func() {
		rdb.Del(context.Background(), keys...)
		db.ExecContext(context.Background(), `DELETE FROM cudy_device_usage_hourly WHERE bucket_ts=$1`, hour)
	})
	if err := rdb.Set(ctx, deviceUsageCursorKey, hour-hourSeconds, 0).Err(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{rx, tx} {
		for i := 0; i < 5; i++ {
			ts := hour + int64(i-1)*bucketSecs
			member := mustJSON(t, agg{C: 1, L: float64(i * 50000), Lt: ts + bucketSecs - 1})
			if err := rdb.ZAdd(ctx, key, redis.Z{Score: float64(ts), Member: string(member)}).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, ts := range []int64{hour - 10, hour + 50} {
		snapshot := deviceSnapshot{TS: ts, Clients: []deviceReading{{MAC: "AA:BB:CC:DD:EE:FF", UpKbps: 8}}}
		if err := rdb.ZAdd(ctx, deviceClientsKey, redis.Z{Score: float64(ts), Member: string(mustJSON(t, snapshot))}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	readBucket := func() deviceUsageBucket {
		t.Helper()
		score := strconv.FormatInt(hour, 10)
		items, err := rdb.ZRangeByScore(ctx, deviceUsageKey, &redis.ZRangeBy{Min: score, Max: score}).Result()
		if err != nil || len(items) != 1 {
			t.Fatalf("Redis bucket count = %d, error = %v", len(items), err)
		}
		var bucket deviceUsageBucket
		if err := json.Unmarshal([]byte(items[0]), &bucket); err != nil {
			t.Fatal(err)
		}
		return bucket
	}
	if err := rollupDeviceUsage(ctx, rdb, db, now); err != nil {
		t.Fatal(err)
	}
	want := deviceUsageBucket{BucketTS: hour, WANBytes: 400000, Devices: []deviceUsageRow{
		{MAC: "AA:BB:CC:DD:EE:FF", RawBytes: 50000, ReconciledBytes: 50000, SampleCount: 1},
		{MAC: unattributedMAC, ReconciledBytes: 350000},
	}}
	if got := readBucket(); !reflect.DeepEqual(got, want) {
		t.Fatalf("rollup bucket = %+v, want %+v", got, want)
	}
	rdb.Del(ctx, deviceUsageKey, deviceUsageCursorKey)
	if err := ensureBackfill(ctx, rdb, db, defaultConfig()); err != nil {
		t.Fatal(err)
	}
	if got := readBucket(); !reflect.DeepEqual(got, want) {
		t.Fatalf("backfilled device bucket = %+v, want %+v", got, want)
	}
}
