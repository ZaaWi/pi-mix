package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type cudyTestHistory struct {
	raw map[string][]redis.Z
}

func (h cudyTestHistory) rangeByScore(key string, spec *redis.ZRangeBy) []redis.Z {
	lo, _ := strconv.ParseFloat(strings.TrimPrefix(spec.Min, "("), 64)
	hi, _ := strconv.ParseFloat(strings.TrimPrefix(spec.Max, "("), 64)
	var values []redis.Z
	for _, value := range h.raw[key] {
		if value.Score >= lo && value.Score <= hi && !(strings.HasPrefix(spec.Max, "(") && value.Score == hi) {
			values = append(values, value)
		}
	}
	return values
}

func (h cudyTestHistory) ZRangeByScore(_ context.Context, key string, spec *redis.ZRangeBy) *redis.StringSliceCmd {
	var items []string
	for _, value := range h.rangeByScore(key, spec) {
		items = append(items, value.Member.(string))
	}
	return redis.NewStringSliceResult(items, nil)
}

func (h cudyTestHistory) ZRangeByScoreWithScores(_ context.Context, key string, spec *redis.ZRangeBy) *redis.ZSliceCmd {
	return redis.NewZSliceCmdResult(h.rangeByScore(key, spec), nil)
}

func testCudyRollups(start, end int64, step int64) []redis.Z {
	var buckets []redis.Z
	for ts := start - start%900; ts < end+900; ts += 900 {
		payload := fmt.Sprintf(`{"c":1,"l":%d,"lt":%d}`, ((ts-start)/900+10)*step, ts+898)
		buckets = append(buckets, redis.Z{Score: float64(ts), Member: payload})
	}
	return buckets
}

func testCudyDeviceBuckets(start, end int64, bytes int64) []redis.Z {
	var buckets []redis.Z
	for ts := start - start%3600; ts <= end; ts += 3600 {
		payload := fmt.Sprintf(`{"bucket_ts":%d,"wan_bytes":%d,"devices":[{"mac":"AA:BB:CC:DD:EE:FF","reconciled_bytes":%d}]}`, ts, bytes, bytes)
		buckets = append(buckets, redis.Z{Score: float64(ts), Member: payload})
	}
	return buckets
}

func TestCudyForecastUsesMeasuredCycleCoverage(t *testing.T) {
	now := time.Now().Truncate(time.Hour).Unix()
	start := now - 3*3600 + 60
	cache := cudyTestHistory{raw: map[string][]redis.Z{
		seriesKey("15m", "cudy_total_bytes"): testCudyRollups(now-8*cudyDay, now, 1024),
		cudyDeviceUsageKey:                   testCudyDeviceBuckets(now-8*cudyDay, now, 20),
	}}
	ctx := context.Background()
	cycle := cudyActiveCycle{ID: "new-plan", StartTS: start, AllowanceBytes: 100000}
	usage, measured, err := collectCudyCycleUsage(ctx, cache, cycle, now)
	if err != nil || usage.Burn.Start != start || measured.StartTS < start || measured.EndTS >= now {
		t.Fatalf("WAN window crossed renewal: %+v, %+v, %v", usage, measured, err)
	}
	if usage.ForecastStatus != "warming_up" || usage.ProjectedEndBytes != nil || usage.DaysToCap != nil {
		t.Fatalf("forecast before four measured hours: %+v", usage)
	}
	devices, err := collectCudyDeviceUsage(ctx, cache, cycle, time.Unix(now, 0), 7)
	if err != nil || devices.WindowStart != start || devices.CycleHours != 1 ||
		devices.BurnHours != 1 || devices.WANBytes != 20 || devices.ForecastStatus != "warming_up" {
		t.Fatalf("device window included prior-cycle buckets: %+v, %v", devices, err)
	}

	cycle.AllowanceBytes = 20
	usage, _, err = collectCudyCycleUsage(ctx, cache, cycle, now)
	if err != nil || usage.ForecastStatus != "cap_reached" || usage.DaysToCap != nil || usage.DaysRemaining < 0 {
		t.Fatalf("cap reached forecast: %+v, %v", usage, err)
	}
	devices, err = collectCudyDeviceUsage(ctx, cache, cycle, time.Unix(now, 0), 7)
	if err != nil || devices.ForecastStatus != "cap_reached" {
		t.Fatalf("device cap reached forecast: %+v, %v", devices, err)
	}

	cycle.StartTS, cycle.AllowanceBytes = now-8*cudyDay, 10000000
	usage, _, err = collectCudyCycleUsage(ctx, cache, cycle, now)
	if err != nil || usage.ForecastStatus != "ready" || usage.Burn.Start != now-7*cudyDay ||
		usage.ProjectedEndBytes == nil || usage.DaysToCap == nil || *usage.DaysToCap < 0 {
		t.Fatalf("expected seven-day ready forecast: %+v, %v", usage, err)
	}
}

func TestCudyCycleIDRoutesAndHistory(t *testing.T) {
	now := time.Now().Truncate(time.Hour).Unix()
	renewed := now - 8*3600 + 60
	closedStart := renewed - cudyDay
	store := newFakeCudyStore()
	store.vals[cudyCyclesKey] = fmt.Sprintf(`{"version":3,"payload":{"cycles":[{"id":"active","start_ts":%d,"end_ts":null,"allowance_bytes":2000000},
		{"id":"previous","start_ts":%d,"end_ts":%d,"allowance_bytes":2000000}]}}`, renewed, closedStart, renewed)
	cudyStoreOverride, cudyHistoryOverride = store, cudyTestHistory{raw: map[string][]redis.Z{
		seriesKey("15m", "cudy_total_bytes"): testCudyRollups(closedStart, now, 1000),
		cudyDeviceUsageKey:                   testCudyDeviceBuckets(closedStart, now, 100),
	}}
	t.Cleanup(func() { cudyStoreOverride, cudyHistoryOverride = nil, nil })

	for _, tc := range []struct {
		path    string
		handler http.HandlerFunc
	}{
		{"/api/cudy/usage", handleCudyUsage},
		{"/api/cudy/devices/usage", handleCudyDeviceUsage},
	} {
		for _, query := range []struct {
			value  string
			status int
		}{
			{"?cycle_id=unknown", 404},
			{"?cycle_id=previous&since=5", 400},
			{"?cycle_id=", 400},
			{"?cycle_id=previous", 200},
			{"", 200},
		} {
			rec := httptest.NewRecorder()
			tc.handler(rec, httptest.NewRequest("GET", tc.path+query.value, nil))
			if rec.Code != query.status {
				t.Fatalf("%s%s status %d: %s", tc.path, query.value, rec.Code, rec.Body)
			}
			if rec.Code != 200 {
				continue
			}
			want := "active"
			if query.value != "" {
				want = "previous"
			}
			if tc.path == "/api/cudy/usage" {
				var response struct {
					Selected    cudyCycleUsage     `json:"selected_cycle"`
					Measurement cudyWANMeasurement `json:"cycle"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || response.Selected.ID != want ||
					(want == "previous" && (response.Measurement.End != renewed || response.Measurement.EndTS >= renewed)) {
					t.Fatalf("unexpected selected WAN cycle: %s", rec.Body)
				}
			} else {
				var response cudyDeviceUsageResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || response.CycleID != want ||
					(want == "previous" && (response.End != renewed || response.CycleHours != 23 || response.TodayHours != 0)) {
					t.Fatalf("unexpected selected device cycle: %s", rec.Body)
				}
			}
		}
	}
	rec := httptest.NewRecorder()
	handleCudyCycles(rec, httptest.NewRequest("GET", "/api/cudy/cycles", nil))
	type enriched struct {
		cudyCycleUsage
		DeviceUsage *cudyDeviceUsageResponse `json:"device_usage"`
	}
	var response struct {
		Version int64      `json:"version"`
		Cycles  []enriched `json:"cycles"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || rec.Code != 200 || response.Version != 3 || len(response.Cycles) != 2 {
		t.Fatalf("unexpected cycle ledger: %s", rec.Body)
	}
	for _, cycle := range response.Cycles {
		if cycle.UsedBytes == nil || cycle.CoveragePct <= 0 || len(cycle.Daily) == 0 || cycle.DeviceUsage == nil {
			t.Fatalf("cycle is missing retained data: %+v", cycle)
		}
		var dailyTotal int64
		for _, day := range cycle.Daily {
			dailyTotal += day.UsedBytes
		}
		if dailyTotal != *cycle.UsedBytes {
			t.Fatalf("day buckets total %d, expected %d", dailyTotal, *cycle.UsedBytes)
		}
	}
}

func TestCudyRouterUsesRedisSnapshot(t *testing.T) {
	store := newFakeCudyStore()
	cudyStoreOverride = store
	resetCudyState()
	t.Cleanup(func() { cudyStoreOverride = nil; resetCudyState() })
	handleCudyState("cudy/state/cellular", []byte(`{"ts":1000,"connected":true,"rssi":31,"rsrp":-74,"rsrq":-9,"sinr":23,"pcid":276,"ca_count":2,"connected_seconds":210,"carrier":"LTT","cell_id":"123"}`))
	handleCudyState("cudy/state/interfaces", []byte(`{"ts":1000,"Cellular":{"rxbytes":1000,"txbytes":1000}}`))
	handleCudyState("cudy/state/interfaces", []byte(`{"ts":1060,"Cellular":{"rxbytes":1600,"txbytes":50},"wlan24":{"rxbytes":150,"txbytes":300}}`))
	rec := httptest.NewRecorder()
	handleCudyRouter(rec, httptest.NewRequest("GET", "/api/cudy/router", nil))
	var router cudyRouter
	err := json.Unmarshal(rec.Body.Bytes(), &router)
	cell := router.Interfaces["cellular"]
	if err != nil || rec.Code != 200 || router.RSSIUnit != "CSQ" || router.PCI == nil || *router.PCI != 276 ||
		router.WANConnected == nil || !*router.WANConnected || router.CAActive == nil || !*router.CAActive ||
		len(router.Interfaces) != 4 || cell.RXBytesPerSecond == nil || *cell.RXBytesPerSecond != 10 || cell.TXBytesPerSecond != nil {
		t.Fatalf("unexpected Redis router snapshot: %s", rec.Body)
	}
}

func TestCudyDailyUsageLeavesMultiDayTelemetryGapUnallocated(t *testing.T) {
	midnight := time.Date(2026, 11, 8, 0, 0, 0, 0, cudyBillingLocation).Unix()
	points := []point{{ts: midnight + 60, val: 100}, {ts: midnight + 120, val: 200},
		{ts: midnight + 2*cudyDay, val: 600}, {ts: midnight + 2*cudyDay + 60, val: 700}}
	result := measureCudyWAN(points, "raw", midnight, midnight+3*cudyDay, cudyBillingLocation, true)
	if result.DeltaBytes == nil || *result.DeltaBytes != 600 || result.DailyUnallocatedBytes != 400 ||
		result.CoverageSeconds != 240 || len(result.Daily) != 2 || result.Daily[0].UsedBytes != 100 || result.Daily[1].UsedBytes != 100 {
		t.Fatalf("gap distribution: %+v", result)
	}
}

func TestCudyLedgerWithoutActiveCycle(t *testing.T) {
	now := time.Now().Unix()
	// Use an expired historical cycle to verify the stored summary works
	// without trying to reconstruct telemetry that is no longer retained.
	start := now - 100*cudyDay
	end := start + cudyDay
	store := newFakeCudyStore()
	cudyStoreOverride, cudyHistoryOverride = store, cudyTestHistory{}
	t.Cleanup(func() { cudyStoreOverride, cudyHistoryOverride = nil, nil })
	closed := fmt.Sprintf(`{"id":"closed","start_ts":%d,"end_ts":%d,"allowance_bytes":2000,"closed_used_bytes":300,"closed_source":"1h"}`, start, end)
	for _, cycles := range []string{closed, ""} {
		store.vals[cudyCyclesKey] = fmt.Sprintf(`{"version":5,"payload":{"cycles":[%s]}}`, cycles)
		active, err := loadActiveCudyCycle(context.Background(), store)
		if err != nil || active != nil {
			t.Fatalf("unexpected active cycle %+v (%v)", active, err)
		}
		rec := httptest.NewRecorder()
		handleCudyCycles(rec, httptest.NewRequest(http.MethodGet, "/api/cudy/cycles", nil))
		var view struct {
			Active *cudyCycleUsage  `json:"active_cycle"`
			Cycles []cudyCycleUsage `json:"cycles"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil || rec.Code != http.StatusOK || view.Active != nil || view.Cycles == nil {
			t.Fatalf("unexpected ledger response: %d %s (%v)", rec.Code, rec.Body, err)
		}
		if cycles != "" && (len(view.Cycles) != 1 || view.Cycles[0].UsedBytes == nil || *view.Cycles[0].UsedBytes != 300) {
			t.Fatalf("historical summary was lost: %s", rec.Body)
		}
		cycle, ok := requestCudyCycle(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/cudy/usage", nil), context.Background())
		if !ok || cycle != nil {
			t.Fatalf("implicit selection returned a historical cycle: %+v", cycle)
		}
	}
}
