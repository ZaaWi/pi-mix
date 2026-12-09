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

func testCudyWAN(start, end, bytes int64) []redis.Z {
	var buckets []redis.Z
	for ts := start - start%3600; ts < end; ts += 3600 {
		payload := fmt.Sprintf(`{"hour_ts":%d,"total_bytes":%d,"coverage_seconds":3600,"sample_count":60}`, ts, bytes)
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
		cudyWANKey:         testCudyWAN(now-8*cudyDay, now, 1024),
		cudyDeviceUsageKey: testCudyDeviceBuckets(now-8*cudyDay, now-3600, 20),
	}}
	ctx := context.Background()
	cycle := cudyActiveCycle{ID: "new-plan", StartTS: start, AllowanceBytes: 100000}
	usage, measured, err := collectCudyCycleUsage(ctx, cache, cycle, now)
	if err != nil || usage.Burn.Start != start || measured.StartTS < start || measured.EndTS >= now {
		t.Fatalf("WAN window crossed renewal: %+v, %+v, %v", usage, measured, err)
	}
	if usage.ForecastStatus != "collecting_baseline" || usage.ProjectedEndBytes != nil || usage.DaysToCap != nil {
		t.Fatalf("forecast before 24 elapsed hours: %+v", usage)
	}
	devices, err := collectCudyDeviceUsage(ctx, cache, cycle, time.Unix(now, 0), 7)
	if err != nil || devices.WindowStart != start || devices.CycleHours != 3 ||
		devices.BurnHours != 3 || devices.WANBytes != 3055 || devices.ForecastStatus != "collecting_baseline" {
		t.Fatalf("device window included prior-cycle buckets: %+v, %v", devices, err)
	}

	cycle.StartTS, cycle.AllowanceBytes = now-cudyDay, 20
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
		cudyWANKey:         testCudyWAN(closedStart, now, 1000),
		cudyDeviceUsageKey: testCudyDeviceBuckets(closedStart, now-3600, 100),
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
					(want == "previous" && (response.End != renewed || response.CycleHours != 25 || response.TodayHours != 0)) {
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

func TestCudyNightBucketsAndFullCycleParity(t *testing.T) {
	midnight := time.Date(2026, 11, 8, 0, 0, 0, 0, cudyBillingLocation).Unix()
	start, end := midnight-3600, midnight+cudyDay+3600
	cycle := cudyActiveCycle{StartTS: start, EndTS: &end, NightWindow: cudyNightWindow{
		Enabled: true, Mode: "separate_pool", Start: "23:30", End: "00:15",
	}}
	buckets := []cudyWANHour{
		{Hour: start, Total: 91, Covered: 1800, Quarters: []cudyWANSpan{
			{Start: start, End: start + 900, Total: 11, Covered: 900},
			{Start: start + 1800, End: start + 2700, Total: 80, Covered: 900},
		}},
		{Hour: midnight, Total: 120, Covered: 3600},
		{Hour: midnight + cudyDay, Total: 12, Covered: 3600},
	}
	got := measureCudyLedger(buckets, cycle, start, end, end, true)
	if !got.Available || *got.DeltaBytes != 223 || *got.NightBytes != 113 || *got.BillableBytes != 110 ||
		len(got.Daily) != 3 || got.Daily[0].MissingHours != .5 || got.Daily[1].MissingHours != 23 || got.Daily[2].MissingHours != 0 {
		t.Fatalf("unexpected cycle split: %+v (%+v)", got, got.Daily)
	}
	for _, day := range got.Daily {
		if day.TotalBytes != day.BillableBytes+day.NightBytes {
			t.Fatalf("daily split is inconsistent: %+v", day)
		}
	}
}

func TestCudyUsageRecomputeWANResponse(t *testing.T) {
	now := time.Now()
	day := cudyDayStart(now.Add(-48*time.Hour).Unix(), cudyBillingLocation).Unix()
	start, end := day-3600, day+3600
	cudyHistoryOverride = cudyTestHistory{raw: map[string][]redis.Z{cudyWANKey: testCudyWAN(start, end, 3600)}}
	t.Cleanup(func() { cudyHistoryOverride = nil })
	query := fmt.Sprintf("?since=%d&until=%d&night_start=23:30&night_end=00:15&night_mode=zero_rated", start, end)
	rec := httptest.NewRecorder()
	handleCudyUsage(rec, httptest.NewRequest("GET", "/api/cudy/usage"+query, nil))
	var response struct {
		Cycle cudyWANMeasurement `json:"cycle"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || rec.Code != 200 {
		t.Fatalf("invalid recompute response: %d %s", rec.Code, rec.Body)
	}
	got := response.Cycle
	if got.Start != start || got.End != end || got.StartTS != start || got.EndTS >= end ||
		got.Source != "kernel_wan" || !got.Available || *got.BillableBytes != 4500 || *got.NightBytes != 2700 ||
		*got.DeltaBytes != 7200 || got.CoveragePct != 100 {
		t.Fatalf("unexpected recompute fields: %s", rec.Body)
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

func TestCudyPartialNightDiscount(t *testing.T) {
	start := time.Date(2026, 11, 8, 0, 0, 0, 0, cudyBillingLocation).Unix()
	end := start + 3600
	cycle := cudyActiveCycle{StartTS: start, EndTS: &end, NightWindow: cudyNightWindow{
		Enabled: true, Mode: "zero_rated", Start: "00:00", End: "00:30", DiscountPct: new(50),
	}}
	buckets := []cudyWANHour{{Hour: start, Total: 120, Covered: 3600}}
	cycleUsage := measureCudyLedger(buckets, cycle, start, end, end, true)
	if *cycleUsage.BillableBytes != 90 || *cycleUsage.NightBytes != 60 || cycleUsage.Daily[0].BillableBytes != 90 {
		t.Fatalf("unexpected discounted totals: %+v / %+v", cycleUsage, cycleUsage.Daily)
	}
	devices := summarizeCudyDeviceUsage(nil, buckets, nil, time.Unix(end, 0), cycle, 7)
	if devices.BillableBytes != 90 || devices.NightBytes != 60 || len(devices.Devices) != 1 ||
		devices.Devices[0].BillableBytes != 90 || devices.Devices[0].TotalWANBytes != 120 {
		t.Fatalf("unexpected discounted device totals: %+v", devices)
	}
}
