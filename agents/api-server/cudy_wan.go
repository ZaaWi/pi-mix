package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"net/url"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	cudyWANKey           = "pi-mix:cudy:wan:1h"
	cudyFirmwareUsageKey = "pi-mix:cudy:firmware-usage"
)

type cudyFirmwareDiagnostics struct {
	TotalBytes   *int64 `json:"total_bytes"`
	MonthlyBytes *int64 `json:"monthly_bytes"`
	CurrentBytes *int64 `json:"current_bytes"`
	Stalled      *bool  `json:"firmware_counter_stalled"`
}

func mirrorCudyFirmwareUsage(body map[string]interface{}) {
	store := cudyStore()
	if store == nil {
		return
	}
	raw, err := json.Marshal(body)
	if err != nil {
		log.Printf("encode Cudy firmware usage: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	if err := store.Set(ctx, cudyFirmwareUsageKey, string(raw), 10*time.Minute).Err(); err != nil {
		log.Printf("mirror Cudy firmware usage: %v", err)
	}
}

func loadCudyFirmwareUsage(ctx context.Context) cudyFirmwareDiagnostics {
	var out cudyFirmwareDiagnostics
	if store := cudyStore(); store != nil {
		raw, err := store.Get(ctx, cudyFirmwareUsageKey).Result()
		if err == nil {
			if err := json.Unmarshal([]byte(raw), &out); err != nil {
				log.Printf("decode Cudy firmware usage: %v", err)
			}
		} else if !errors.Is(err, redis.Nil) {
			log.Printf("read Cudy firmware usage: %v", err)
		}
	}
	return out
}

type cudyNightWindow struct {
	Enabled        bool   `json:"enabled"`
	Start          string `json:"start_time"`
	End            string `json:"end_time"`
	Mode           string `json:"mode"`
	AllowanceBytes *int64 `json:"night_allowance_bytes,omitempty"`
	DiscountPct    *int   `json:"discount_pct,omitempty"`
}

type cudyNightSchedule struct {
	start, end time.Time
	enabled    bool
	discount   int64
	location   *time.Location
}

func (w cudyNightWindow) schedule() (cudyNightSchedule, error) {
	if !w.Enabled {
		return cudyNightSchedule{}, nil
	}
	start, startErr := time.Parse("15:04", w.Start)
	end, endErr := time.Parse("15:04", w.End)
	if startErr != nil || endErr != nil || start.Format("15:04") != w.Start || end.Format("15:04") != w.End || start.Equal(end) {
		return cudyNightSchedule{}, errors.New("night_start and night_end must be distinct HH:MM times")
	}
	if w.Mode != "zero_rated" && w.Mode != "separate_pool" {
		return cudyNightSchedule{}, errors.New("night_mode must be zero_rated or separate_pool")
	}
	discount := 100
	if w.DiscountPct != nil {
		discount = *w.DiscountPct
	}
	if discount < 0 || discount > 100 {
		return cudyNightSchedule{}, errors.New("night discount must be between 0 and 100")
	}
	return cudyNightSchedule{start, end, true, int64(discount), cudyBillingLocation}, nil
}

func cudyWindowFromQuery(q url.Values) (cudyNightWindow, error) {
	if !q.Has("night_start") && !q.Has("night_end") && !q.Has("night_mode") {
		return cudyNightWindow{}, nil
	}
	if !q.Has("since") || !q.Has("until") {
		return cudyNightWindow{}, errors.New("night window overrides require since and until")
	}
	window := cudyNightWindow{Enabled: true, Start: q.Get("night_start"), End: q.Get("night_end"), Mode: q.Get("night_mode")}
	_, err := window.schedule()
	return window, err
}

func cudyDayStart(ts int64, loc *time.Location) time.Time {
	t := time.Unix(ts, 0).In(loc)
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
}

func (s cudyNightSchedule) seconds(from, to int64) int64 {
	if !s.enabled {
		return 0
	}
	day := cudyDayStart(from, s.location)
	wraps := s.end.Before(s.start)
	if wraps {
		day = day.AddDate(0, 0, -1)
	}
	var seconds int64
	for ; day.Unix() < to; day = day.AddDate(0, 0, 1) {
		start := time.Date(day.Year(), day.Month(), day.Day(), s.start.Hour(), s.start.Minute(), 0, 0, s.location)
		endDay := day
		if wraps {
			endDay = day.AddDate(0, 0, 1)
		}
		end := time.Date(endDay.Year(), endDay.Month(), endDay.Day(), s.end.Hour(), s.end.Minute(), 0, 0, s.location)
		seconds += max(0, min(to, end.Unix())-max(from, start.Unix()))
	}
	return seconds
}

type cudyWANSpan struct {
	Start   int64 `json:"start_ts"`
	End     int64 `json:"end_ts"`
	Total   int64 `json:"total_bytes"`
	Covered int64 `json:"coverage_seconds"`
}

type cudyWANHour struct {
	Hour     int64         `json:"hour_ts"`
	Total    int64         `json:"total_bytes"`
	Covered  int64         `json:"coverage_seconds"`
	Samples  int           `json:"sample_count"`
	Resets   int           `json:"reset_count"`
	Firmware *int64        `json:"firmware_total_delta_bytes"`
	Quarters []cudyWANSpan `json:"quarters"`
	Source   string        `json:"source"`
}

func readCudyWAN(ctx context.Context, cache cudyHistoryReader, start, end, now int64) ([]cudyWANHour, error) {
	start = max(start, now-cudyHistoryRetention)
	if end <= start {
		return nil, nil
	}
	if cache == nil {
		return nil, errors.New("WAN ledger unavailable")
	}
	members, err := cache.ZRangeByScore(ctx, cudyWANKey, &redis.ZRangeBy{
		Min: strconv.FormatInt(start-start%3600, 10), Max: strconv.FormatInt(end-1, 10),
	}).Result()
	if err != nil {
		return nil, err
	}
	buckets := make([]cudyWANHour, 0, len(members))
	for _, member := range members {
		var b cudyWANHour
		if err := json.Unmarshal([]byte(member), &b); err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	return buckets, nil
}

func (b cudyWANHour) spans(now int64) []cudyWANSpan {
	if len(b.Quarters) > 0 && b.Hour+3600 > now-d15mRetentionSecs {
		return b.Quarters
	}
	return []cudyWANSpan{{Start: b.Hour, End: b.Hour + 3600, Total: b.Total, Covered: b.Covered}}
}

type cudyWANAmounts struct {
	Total, Night, Discounted, Covered int64
}

func cudyPortion(bytes, through, span int64) int64 {
	return int64(math.Round(float64(bytes) * float64(through) / float64(span)))
}

func (s cudyWANSpan) slice(start, end int64, schedule cudyNightSchedule) cudyWANAmounts {
	from, to := max(start, s.Start), min(end, s.End)
	if to <= from {
		return cudyWANAmounts{}
	}
	width := s.End - s.Start
	total := cudyPortion(s.Total, to-s.Start, width) - cudyPortion(s.Total, from-s.Start, width)
	night := cudyPortion(total, schedule.seconds(from, to), to-from)
	covered := cudyPortion(s.Covered, to-s.Start, width) - cudyPortion(s.Covered, from-s.Start, width)
	return cudyWANAmounts{total, night, cudyPortion(night, schedule.discount, 100), covered}
}

func (a *cudyWANAmounts) add(b cudyWANAmounts) {
	a.Total += b.Total
	a.Night += b.Night
	a.Discounted += b.Discounted
	a.Covered += b.Covered
}

func (b cudyWANHour) slice(start, end, now int64, schedule cudyNightSchedule) cudyWANAmounts {
	var amounts cudyWANAmounts
	for _, span := range b.spans(now) {
		amounts.add(span.slice(start, end, schedule))
	}
	return amounts
}

type cudyUsageDay struct {
	StartTS       int64   `json:"start_ts"`
	UsedBytes     int64   `json:"used_bytes"`
	BillableBytes int64   `json:"billable_bytes"`
	NightBytes    int64   `json:"night_bytes"`
	TotalBytes    int64   `json:"total_bytes"`
	MissingHours  float64 `json:"missing_hours"`
	covered       int64
}

type cudyWANMeasurement struct {
	Available         bool           `json:"available"`
	Start             int64          `json:"start"`
	End               int64          `json:"end"`
	StartTS           int64          `json:"start_ts,omitempty"`
	EndTS             int64          `json:"end_ts,omitempty"`
	Samples           int            `json:"samples"`
	Source            string         `json:"source,omitempty"`
	DeltaBytes        *int64         `json:"delta_bytes,omitempty"`
	TotalWANBytes     *int64         `json:"total_wan_bytes,omitempty"`
	BillableBytes     *int64         `json:"billable_bytes,omitempty"`
	NightBytes        *int64         `json:"night_bytes,omitempty"`
	BytesPerDay       *float64       `json:"bytes_per_day,omitempty"`
	TotalBytesPerDay  *float64       `json:"total_bytes_per_day,omitempty"`
	NightBytesPerDay  *float64       `json:"night_bytes_per_day,omitempty"`
	Projected30dBytes *float64       `json:"projected_30d_bytes,omitempty"`
	CoverageSeconds   int64          `json:"coverage_seconds"`
	CoveragePct       float64        `json:"coverage_pct"`
	Reset             bool           `json:"reset"`
	Daily             []cudyUsageDay `json:"daily"`
}

func measureCudyLedger(buckets []cudyWANHour, cycle cudyActiveCycle, start, end, now int64, daily bool) cudyWANMeasurement {
	out := cudyWANMeasurement{Start: start, End: end, Daily: []cudyUsageDay{}}
	if end <= start {
		return out
	}
	loc := cudyCycleLocation(cycle)
	byDay := map[int64]int{}
	if daily {
		for day := cudyDayStart(start, loc); day.Unix() < end; day = day.AddDate(0, 0, 1) {
			byDay[day.Unix()] = len(out.Daily)
			seconds := min(end, day.AddDate(0, 0, 1).Unix()) - max(start, day.Unix())
			out.Daily = append(out.Daily, cudyUsageDay{StartTS: day.Unix(), MissingHours: float64(seconds) / 3600})
		}
	}
	schedule, _ := cycle.NightWindow.schedule() // Validated at ledger load or request parsing.
	schedule.location = loc
	var amounts cudyWANAmounts
	for _, bucket := range buckets {
		matched := false
		for _, span := range bucket.spans(now) {
			from, to := max(start, span.Start), min(end, span.End)
			for from < to {
				day := cudyDayStart(from, loc)
				stop := min(to, day.AddDate(0, 0, 1).Unix())
				slice := span.slice(from, stop, schedule)
				amounts.add(slice)
				if daily {
					row := &out.Daily[byDay[day.Unix()]]
					row.TotalBytes += slice.Total
					row.NightBytes += slice.Night
					row.BillableBytes += slice.Total - slice.Discounted
					row.covered += slice.Covered
				}
				if !out.Available {
					out.StartTS, out.Available = from, true
				}
				out.EndTS = stop - 1 // Last included second of the half-open observation.
				matched = true
				from = stop
			}
		}
		if matched {
			out.Samples += bucket.Samples
			out.Reset = out.Reset || bucket.Resets > 0
		}
	}
	for i := range out.Daily {
		day := &out.Daily[i]
		day.UsedBytes = day.BillableBytes
		day.MissingHours = max(0, day.MissingHours-float64(day.covered)/3600)
	}
	if out.Available {
		out.Source = "kernel_wan"
		out.DeltaBytes = &amounts.Total
		out.TotalWANBytes = &amounts.Total
		out.NightBytes = &amounts.Night
		out.BillableBytes = new(amounts.Total - amounts.Discounted)
		out.CoverageSeconds = amounts.Covered
		out.CoveragePct = float64(amounts.Covered) * 100 / float64(end-start)
		out.BytesPerDay = cudyDailyPace(*out.BillableBytes, amounts.Covered)
		out.TotalBytesPerDay = cudyDailyPace(amounts.Total, amounts.Covered)
		out.NightBytesPerDay = cudyDailyPace(amounts.Night, amounts.Covered)
		if out.BytesPerDay != nil {
			out.Projected30dBytes = new(*out.BytesPerDay * 30)
		}
	}
	return out
}

func cudyDailyPace(bytes, covered int64) *float64 {
	if covered <= 0 {
		return nil
	}
	return new(float64(bytes) * float64(cudyDay) / float64(covered))
}

func cudyFirmwareStalled(buckets []cudyWANHour, now int64) *bool {
	for i := len(buckets) - 1; i >= 0; i-- {
		b := buckets[i]
		if b.Hour >= now-7200 && b.Covered >= 900 && b.Firmware != nil {
			return new(*b.Firmware == 0 && b.Total > 0)
		}
	}
	return nil
}
