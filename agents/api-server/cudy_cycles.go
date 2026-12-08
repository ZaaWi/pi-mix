package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	cudyBurnDays            = 7
	cudyDay                 = int64(86400)
	cudyMinForecastCoverage = 4 * 3600
	cudyHistoryRetention    = 90 * cudyDay
)

type cudyLedger struct {
	Version int64 `json:"version"`
	Payload struct {
		Cycles []cudyActiveCycle `json:"cycles"`
	} `json:"payload"`
}

func loadCudyLedger(ctx context.Context, store redisCudyStore) (*cudyLedger, error) {
	if store == nil {
		return nil, nil
	}
	raw, err := store.Get(ctx, cudyCyclesKey).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var doc cudyLedger
	if err = json.Unmarshal([]byte(raw), &doc); err != nil {
		return nil, err
	}
	if doc.Version <= 0 || doc.Payload.Cycles == nil {
		return nil, errors.New("invalid Cudy cycle ledger")
	}
	for i, cycle := range doc.Payload.Cycles {
		if cycle.StartTS <= 0 || cycle.AllowanceBytes <= 0 ||
			(cycle.EndTS != nil && *cycle.EndTS <= cycle.StartTS) ||
			(i > 0 && (cycle.EndTS == nil || *cycle.EndTS > doc.Payload.Cycles[i-1].StartTS)) {
			return nil, errors.New("invalid Cudy cycle boundaries")
		}
	}
	return &doc, nil
}

func requestCudyCycle(w http.ResponseWriter, r *http.Request, ctx context.Context) (*cudyActiveCycle, bool) {
	id := r.URL.Query().Get("cycle_id")
	if r.URL.Query().Has("cycle_id") && (id == "" || r.URL.Query().Has("since") || r.URL.Query().Has("until")) {
		http.Error(w, "cycle_id must be nonempty and used without since or until", http.StatusBadRequest)
		return nil, false
	}
	if r.URL.Query().Has("since") || r.URL.Query().Has("until") {
		return nil, true
	}
	doc, err := loadCudyLedger(ctx, cudyStore())
	if err != nil {
		http.Error(w, "billing cycle unavailable", http.StatusServiceUnavailable)
		return nil, false
	}
	if id == "" {
		return doc.active(), true
	}
	if doc != nil {
		for i := range doc.Payload.Cycles {
			if id == doc.Payload.Cycles[i].ID {
				return &doc.Payload.Cycles[i], true
			}
		}
	}
	http.Error(w, "billing cycle not found", http.StatusNotFound)
	return nil, false
}

func (doc *cudyLedger) active() *cudyActiveCycle {
	if doc != nil && len(doc.Payload.Cycles) > 0 && doc.Payload.Cycles[0].EndTS == nil {
		return &doc.Payload.Cycles[0]
	}
	return nil
}

type cudyHistoryReader interface {
	ZRangeByScore(context.Context, string, *redis.ZRangeBy) *redis.StringSliceCmd
	ZRangeByScoreWithScores(context.Context, string, *redis.ZRangeBy) *redis.ZSliceCmd
}

var cudyHistoryOverride cudyHistoryReader

func cudyHistory() cudyHistoryReader {
	if cudyHistoryOverride != nil {
		return cudyHistoryOverride
	}
	if historyCache == nil {
		return nil
	}
	return historyCache
}

func cudyWANPoints(ctx context.Context, cache cudyHistoryReader, start, end, now int64) ([]point, string, error) {
	if cache == nil {
		return nil, "", errors.New("usage history unavailable")
	}
	if end <= start || end <= now-cudyHistoryRetention {
		return nil, "", nil
	}
	type resolution struct {
		name      string
		seconds   int64
		retention int64
	}
	resolutions := []resolution{{"raw", 1, rawRetentionSecs}, {"15m", 900, d15mRetentionSecs}, {"1h", 3600, cudyHistoryRetention}}
	// Prefer the finest series that can cover the window, then try the
	// other retained series when rollups or the newest samples are missing.
	order := make([]resolution, 0, len(resolutions))
	for _, series := range resolutions {
		if now-start <= series.retention {
			order = append(order, series)
		}
	}
	for _, series := range resolutions {
		if now-start > series.retention && now-end < series.retention {
			order = append(order, series)
		}
	}
	var queryErr error
	var successfulRead bool
	for _, series := range order {
		minTS := max(start, now-series.retention)
		points, err := seriesPointsMode(ctx, cache, series.name, "cudy_total_bytes", minTS-minTS%series.seconds, end-1, "last")
		if err != nil {
			queryErr = err
			continue
		}
		successfulRead = true
		valid := points[:0]
		for _, p := range points {
			if p.ts >= start && p.ts < end && p.val >= 0 && (len(valid) == 0 || p.ts > valid[len(valid)-1].ts) {
				valid = append(valid, p)
			}
		}
		if len(valid) >= 2 {
			return valid, series.name, nil
		}
	}
	if !successfulRead {
		return nil, "", queryErr
	}
	return nil, "", nil
}

type cudyUsageDay struct {
	StartTS   int64 `json:"start_ts"`
	UsedBytes int64 `json:"used_bytes"`
}

type cudyWANMeasurement struct {
	Available             bool           `json:"available"`
	Start                 int64          `json:"start"`
	End                   int64          `json:"end"`
	StartTS               int64          `json:"start_ts,omitempty"`
	EndTS                 int64          `json:"end_ts,omitempty"`
	Samples               int            `json:"samples"`
	Source                string         `json:"source,omitempty"`
	DeltaBytes            *int64         `json:"delta_bytes,omitempty"`
	BytesPerDay           *float64       `json:"bytes_per_day,omitempty"`
	CoverageSeconds       int64          `json:"coverage_seconds"`
	CoveragePct           float64        `json:"coverage_pct"`
	Reset                 bool           `json:"reset"`
	Daily                 []cudyUsageDay `json:"daily"`
	DailyUnallocatedBytes int64          `json:"daily_unallocated_bytes"`
}

func measureCudyWAN(points []point, source string, start, end int64, loc *time.Location, daily bool) cudyWANMeasurement {
	out := cudyWANMeasurement{Start: start, End: end, Daily: []cudyUsageDay{}}
	if len(points) < 2 || end <= start {
		return out
	}
	out.Available, out.Source, out.Samples = true, source, len(points)
	out.StartTS, out.EndTS = points[0].ts, points[len(points)-1].ts
	cadence := int64(120) // The raw collector polls approximately every minute.
	switch source {
	case "15m":
		cadence = 900
	case "1h":
		cadence = 3600
	}
	var total int64
	for i := 1; i < len(points); i++ {
		prev, current := points[i-1], points[i]
		step := current.val - prev.val
		if step < 0 {
			step, out.Reset = current.val, true
		}
		span := current.ts - prev.ts
		out.CoverageSeconds += min(span, cadence)
		delta := int64(math.Round(step))
		total += delta
		if daily {
			// A counter delta can span a telemetry gap. Keep it in the
			// cycle total, but avoid assigning it to days without samples.
			firstDay := time.Unix(prev.ts, 0).In(loc)
			lastDay := time.Unix(current.ts-1, 0).In(loc)
			if span > 2*cadence && firstDay.YearDay() != lastDay.YearDay() {
				out.DailyUnallocatedBytes += delta
				continue
			}
			var allocated int64
			for ts := prev.ts; ts < current.ts; {
				t := time.Unix(ts, 0).In(loc)
				midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
				next := min(current.ts, midnight.AddDate(0, 0, 1).Unix())
				through := int64(math.Round(float64(delta) * float64(next-prev.ts) / float64(span)))
				if n := len(out.Daily); n > 0 && out.Daily[n-1].StartTS == midnight.Unix() {
					out.Daily[n-1].UsedBytes += through - allocated
				} else {
					out.Daily = append(out.Daily, cudyUsageDay{StartTS: midnight.Unix(), UsedBytes: through - allocated})
				}
				ts, allocated = next, through
			}
		}
	}
	out.DeltaBytes = &total
	rate := float64(total) * float64(cudyDay) / float64(out.EndTS-out.StartTS)
	out.BytesPerDay = &rate
	out.CoveragePct = float64(out.CoverageSeconds) * 100 / float64(end-start)
	return out
}

type cudyCycleUsage struct {
	cudyActiveCycle
	UsedBytes             *int64             `json:"used_bytes"`
	CoveragePct           float64            `json:"coverage_pct"`
	UsageSource           string             `json:"usage_source,omitempty"`
	Daily                 []cudyUsageDay     `json:"daily"`
	DailyUnallocatedBytes int64              `json:"daily_unallocated_bytes"`
	Burn                  cudyWANMeasurement `json:"burn"`
	ForecastStatus        string             `json:"forecast_status"`
	ProjectedEndBytes     *int64             `json:"projected_end_bytes"`
	EstimatedEndTS        *int64             `json:"estimated_end_ts"`
	DaysRemaining         float64            `json:"days_remaining"`
	DaysToCap             *float64           `json:"days_to_cap"`
}

func cudyCycleLocation(cycle cudyActiveCycle) *time.Location {
	if loc, err := time.LoadLocation(cycle.Timezone); err == nil && cycle.Timezone != "" {
		return loc
	}
	return cudyBillingLocation
}

func cudyForecastStatus(used *int64, allowance, measured int64) string {
	if used != nil && allowance > 0 && *used >= allowance {
		return "cap_reached"
	}
	if used != nil && measured >= cudyMinForecastCoverage {
		return "ready"
	}
	return "warming_up"
}

func cudyUsageEnd(cycle cudyActiveCycle, now int64) int64 {
	if cycle.EndTS != nil {
		return min(*cycle.EndTS, now)
	}
	return now
}

func cudyBurnStart(start, end int64, days int) int64 {
	return max(start, end-int64(days)*cudyDay)
}

func collectCudyCycleUsage(ctx context.Context, cache cudyHistoryReader, cycle cudyActiveCycle, now int64) (cudyCycleUsage, cudyWANMeasurement, error) {
	end := cudyUsageEnd(cycle, now)
	burnStart := cudyBurnStart(cycle.StartTS, end, cudyBurnDays)
	loc := cudyCycleLocation(cycle)
	points, source, err := cudyWANPoints(ctx, cache, cycle.StartTS, end, now)
	if err != nil {
		return cudyCycleUsage{}, cudyWANMeasurement{}, err
	}
	measured := measureCudyWAN(points, source, cycle.StartTS, end, loc, true)
	burnPoints, burnSource := points, source
	if burnStart > cycle.StartTS {
		burnPoints, burnSource, err = cudyWANPoints(ctx, cache, burnStart, end, now)
		if err != nil {
			return cudyCycleUsage{}, cudyWANMeasurement{}, err
		}
	}
	burn := measureCudyWAN(burnPoints, burnSource, burnStart, end, loc, false)
	out := cudyCycleUsage{cudyActiveCycle: cycle, UsedBytes: measured.DeltaBytes, CoveragePct: measured.CoveragePct,
		UsageSource: measured.Source, Daily: measured.Daily, DailyUnallocatedBytes: measured.DailyUnallocatedBytes, Burn: burn}
	if cycle.EndTS != nil && cycle.ClosedUsedBytes != nil && (out.UsedBytes == nil ||
		cycle.ClosedCoveragePct != nil && *cycle.ClosedCoveragePct > out.CoveragePct) {
		out.UsedBytes, out.UsageSource = cycle.ClosedUsedBytes, cycle.ClosedSource
		if cycle.ClosedCoveragePct != nil {
			out.CoveragePct = *cycle.ClosedCoveragePct
		}
	}
	out.ForecastStatus = cudyForecastStatus(out.UsedBytes, cycle.AllowanceBytes, burn.CoverageSeconds)
	if cycle.EndTS == nil {
		start := time.Unix(cycle.StartTS, 0).In(loc)
		last := time.Date(start.Year(), start.Month()+2, 0, 0, 0, 0, 0, loc).Day()
		estimated := time.Date(start.Year(), start.Month()+1, min(start.Day(), last), start.Hour(), start.Minute(), start.Second(), 0, loc).Unix()
		out.EstimatedEndTS = &estimated
		out.DaysRemaining = float64(max(int64(0), estimated-now)) / float64(cudyDay)
		if out.ForecastStatus == "ready" && burn.BytesPerDay != nil {
			rate := *burn.BytesPerDay
			projected := int64(math.Round(float64(*out.UsedBytes) + rate*out.DaysRemaining))
			out.ProjectedEndBytes = &projected
			if rate > 0 {
				days := float64(cycle.AllowanceBytes-*out.UsedBytes) / rate
				out.DaysToCap = &days
			}
		}
	}
	return out, measured, nil
}

func handleCudyCycles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	ledger, err := loadCudyLedger(ctx, cudyStore())
	if err != nil || ledger == nil {
		http.Error(w, "billing cycle ledger unavailable", http.StatusServiceUnavailable)
		return
	}
	type cycleView struct {
		cudyCycleUsage
		DeviceUsage *cudyDeviceUsageResponse `json:"device_usage,omitempty"`
	}
	cycles := make([]cycleView, 0, len(ledger.Payload.Cycles))
	now := time.Now()
	cache := cudyHistory()
	for _, cycle := range ledger.Payload.Cycles {
		usage, _, err := collectCudyCycleUsage(ctx, cache, cycle, now.Unix())
		if err != nil {
			log.Printf("cudy cycle WAN usage: %v", err)
			http.Error(w, "cycle WAN history unavailable", http.StatusServiceUnavailable)
			return
		}
		view := cycleView{cudyCycleUsage: usage}
		if cudyUsageEnd(cycle, now.Unix()) > now.Unix()-cudyHistoryRetention {
			devices, err := collectCudyDeviceUsage(ctx, cache, cycle, now, cudyBurnDays)
			if err != nil {
				log.Printf("cudy cycle device usage: %v", err)
				http.Error(w, "cycle device history unavailable", http.StatusServiceUnavailable)
				return
			}
			if devices.CycleHours > 0 {
				view.DeviceUsage = &devices
			}
		}
		cycles = append(cycles, view)
	}
	var active *cycleView
	if ledger.active() != nil {
		active = &cycles[0]
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"version": ledger.Version, "active_cycle": active, "cycles": cycles})
}

func cudyDeviceMembers(ctx context.Context, cache cudyHistoryReader, start, end int64) ([]string, error) {
	if cache == nil {
		return nil, errors.New("device usage history unavailable")
	}
	if end-start < cudyDeviceHour {
		return nil, nil
	}
	return cache.ZRangeByScore(ctx, cudyDeviceUsageKey, &redis.ZRangeBy{
		Min: strconv.FormatInt(start, 10), Max: strconv.FormatInt(end-cudyDeviceHour, 10),
	}).Result()
}
