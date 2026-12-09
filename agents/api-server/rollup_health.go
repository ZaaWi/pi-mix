package main

import (
	"context"
	"encoding/json"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type streamStatus struct {
	LastSeen *int64   `json:"last_seen"`
	Stale    bool     `json:"stale"`
	Value    *float64 `json:"value,omitempty"`
}

func handleRollupHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if historyCache == nil {
		http.Error(w, "rollup health unavailable", http.StatusServiceUnavailable)
		return
	}
	rdb := historyCache
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	// Ingestor registers the series in Redis. We can check them even when
	// the ingestor pod is unavailable, with no key-space scanning.
	inventory, err := rdb.Get(ctx, "pi-mix:rollup:metrics").Result()
	metrics := strings.Fields(inventory)
	if err != nil || len(metrics) == 0 || len(metrics) > 256 {
		http.Error(w, "rollup metric inventory unavailable", http.StatusServiceUnavailable)
		return
	}
	pipe := rdb.Pipeline()
	dirty := make(map[string]*redis.MapStringStringCmd, len(metrics))
	latest := make(map[string]*redis.ZSliceCmd, len(metrics))
	for _, metric := range metrics {
		dirty[metric] = pipe.HGetAll(ctx, "pi-mix:dirty:sensor_"+metric)
		latest[metric] = pipe.ZRangeWithScores(ctx, seriesKey("raw", metric), -1, -1)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("rollup health Redis: %v", err)
		http.Error(w, "rollup health unavailable", http.StatusServiceUnavailable)
		return
	}

	now := time.Now().Unix()
	oldest := now
	dirtyCount := 0
	streams := make(map[string]streamStatus, len(metrics))
	for _, metric := range metrics {
		fields := dirty[metric].Val()
		if len(fields) != 0 {
			dirtyCount++
		}
		for field := range fields {
			hour, err := strconv.ParseInt(field, 10, 64)
			if err != nil || hour <= 0 {
				http.Error(w, "invalid rollup timestamp", http.StatusServiceUnavailable)
				return
			}
			oldest = min(oldest, hour)
		}
		status := streamStatus{Stale: true}
		if rows := latest[metric].Val(); len(rows) > 0 {
			ts := int64(rows[0].Score)
			if ts > 0 && ts <= now+60 {
				status.LastSeen = &ts
				status.Stale = now-ts > 900
				if member, ok := rows[0].Member.(string); ok {
					_, raw, _ := strings.Cut(member, ":")
					if value, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
						status.Value = &value
					}
				}
			}
		}
		streams["sensor_"+metric] = status
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(struct {
		OldestDirtyLag   int64                   `json:"oldest_dirty_lag_sec"`
		DirtySeriesCount int                     `json:"dirty_series_count"`
		Streams          map[string]streamStatus `json:"streams"`
	}{now - oldest, dirtyCount, streams})
}
