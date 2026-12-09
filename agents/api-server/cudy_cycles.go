package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	cudyBurnDays         = 7
	cudyDay              = int64(86400)
	cudyHistoryRetention = 90 * cudyDay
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
		if _, err := cycle.NightWindow.schedule(); err != nil {
			return nil, err
		}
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

type cudyCycleUsage struct {
	cudyActiveCycle
	UsedBytes             *int64             `json:"used_bytes"`
	CoveragePct           float64            `json:"coverage_pct"`
	UsageSource           string             `json:"usage_source,omitempty"`
	Daily                 []cudyUsageDay     `json:"daily"`
	DailyUnallocatedBytes int64              `json:"daily_unallocated_bytes"`
	BillableBytes         *int64             `json:"billable_bytes"`
	NightBytes            *int64             `json:"night_bytes"`
	TotalWANBytes         *int64             `json:"total_wan_bytes"`
	RemainingBytes        *int64             `json:"remaining_bytes"`
	CycleAverageBytesDay  *float64           `json:"cycle_average_bytes_day"`
	SafeDailyBudgetBytes  *float64           `json:"safe_daily_budget_bytes"`
	Recent24hPaceBytesDay *float64           `json:"recent_24h_pace_bytes_day"`
	Recent                cudyWANMeasurement `json:"recent_24h"`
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
	buckets, err := readCudyWAN(ctx, cache, cycle.StartTS, end, now)
	if err != nil {
		return cudyCycleUsage{}, cudyWANMeasurement{}, err
	}
	out, measured := summarizeCudyCycle(cycle, buckets, now)
	return out, measured, nil
}

func summarizeCudyCycle(cycle cudyActiveCycle, buckets []cudyWANHour, now int64) (cudyCycleUsage, cudyWANMeasurement) {
	end := cudyUsageEnd(cycle, now)
	burnStart := cudyBurnStart(cycle.StartTS, end, cudyBurnDays)
	measured := measureCudyLedger(buckets, cycle, cycle.StartTS, end, now, true)
	burn := measureCudyLedger(buckets, cycle, burnStart, end, now, false)
	recent := measureCudyLedger(buckets, cycle, cudyBurnStart(cycle.StartTS, end, 1), end, now, false)
	out := cudyCycleUsage{
		cudyActiveCycle: cycle, UsedBytes: measured.BillableBytes, CoveragePct: measured.CoveragePct,
		UsageSource: measured.Source, Daily: measured.Daily, Burn: burn, Recent: recent,
		BillableBytes: measured.BillableBytes, NightBytes: measured.NightBytes, TotalWANBytes: measured.DeltaBytes,
		CycleAverageBytesDay: measured.BytesPerDay, Recent24hPaceBytesDay: recent.BytesPerDay,
	}
	if out.UsedBytes == nil && cycle.EndTS != nil {
		// Pre-ledger closing summaries are kept for legacy callers. They
		// cannot supply a daily breakdown or canonical kernel totals.
		out.UsedBytes, out.UsageSource = cycle.ClosedUsedBytes, cycle.ClosedSource
		if cycle.ClosedBillableBytes != nil {
			out.UsedBytes = cycle.ClosedBillableBytes
		}
	}
	out.ForecastStatus = "collecting_baseline"
	if measured.BillableBytes != nil {
		out.RemainingBytes = new(max(0, cycle.AllowanceBytes-*measured.BillableBytes))
	}
	if end-cycle.StartTS >= cudyDay && out.RemainingBytes != nil {
		if *out.RemainingBytes == 0 && cycle.AllowanceBytes > 0 {
			out.ForecastStatus = "cap_reached"
		} else if burn.BytesPerDay != nil {
			out.ForecastStatus = "ready"
		}
	}
	if cycle.EndTS == nil {
		loc := cudyCycleLocation(cycle)
		start := time.Unix(cycle.StartTS, 0).In(loc)
		day := start.Day()
		if cycle.ResetDay != 0 {
			day = cycle.ResetDay
		}
		last := time.Date(start.Year(), start.Month()+2, 0, 0, 0, 0, 0, loc).Day()
		estimated := time.Date(start.Year(), start.Month()+1, min(day, last), start.Hour(), start.Minute(), start.Second(), 0, loc).Unix()
		out.EstimatedEndTS = &estimated
		out.DaysRemaining = float64(max(int64(0), estimated-now)) / float64(cudyDay)
		if out.RemainingBytes != nil && out.DaysRemaining > 0 {
			out.SafeDailyBudgetBytes = new(float64(*out.RemainingBytes) / out.DaysRemaining)
		}
		if out.ForecastStatus == "ready" {
			rate := *burn.BytesPerDay
			out.ProjectedEndBytes = new(int64(math.Round(float64(*out.UsedBytes) + rate*out.DaysRemaining)))
			if rate > 0 {
				out.DaysToCap = new(float64(*out.RemainingBytes) / rate)
			}
		}
	}
	return out, measured
}

func handleCudyCycles(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		relayCycleChange(w, r, "/internal/cudy/cycles")
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET, POST")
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
		buckets, err := readCudyWAN(ctx, cache, cycle.StartTS, cudyUsageEnd(cycle, now.Unix()), now.Unix())
		if err != nil {
			log.Printf("cudy cycle WAN usage: %v", err)
			http.Error(w, "cycle WAN history unavailable", http.StatusServiceUnavailable)
			return
		}
		usage, _ := summarizeCudyCycle(cycle, buckets, now.Unix())
		view := cycleView{cudyCycleUsage: usage}
		if cudyUsageEnd(cycle, now.Unix()) > now.Unix()-cudyHistoryRetention {
			devices, err := loadCudyDeviceUsage(ctx, cache, cycle, now, cudyBurnDays, buckets)
			if err != nil {
				log.Printf("cudy cycle device usage: %v", err)
				http.Error(w, "cycle device history unavailable", http.StatusServiceUnavailable)
				return
			}
			if len(devices.Devices) > 0 {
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
