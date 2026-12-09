package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRollupHealthIntegration(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set; skipping Redis integration")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	old := historyCache
	historyCache = rdb
	ctx := context.Background()
	inventory := "pi-mix:rollup:metrics"
	dirty := "pi-mix:dirty:sensor_health_test_recent"
	raw := seriesKey("raw", "health_test_recent")
	t.Cleanup(func() {
		historyCache = old
		rdb.Del(ctx, inventory, dirty, raw)
		rdb.Close()
	})

	now := time.Now().Unix()
	if err := rdb.Set(ctx, inventory, "health_test_recent health_test_missing", 0).Err(); err != nil {
		t.Fatal(err)
	}
	hour := now - 4500
	if err := rdb.HSet(ctx, dirty, strconv.FormatInt(hour, 10), 5, strconv.FormatInt(hour+3600, 10), 1).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.ZAdd(ctx, raw, redis.Z{Score: float64(now - 5), Member: fmt.Sprintf("%d:22.5", now-5)}).Err(); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	handleRollupHealth(rec, httptest.NewRequest(http.MethodGet, "/api/internal/rollup-health", nil))
	var health struct {
		Oldest  int64                   `json:"oldest_dirty_lag_sec"`
		Count   int                     `json:"dirty_series_count"`
		Streams map[string]streamStatus `json:"streams"`
	}
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &health) != nil || health.Oldest < 4500 || health.Count != 1 {
		t.Fatalf("unexpected rollup health: %d %s", rec.Code, rec.Body)
	}
	recent, missing := health.Streams["sensor_health_test_recent"], health.Streams["sensor_health_test_missing"]
	if recent.LastSeen == nil || *recent.LastSeen != now-5 || recent.Stale || recent.Value == nil ||
		*recent.Value != 22.5 || missing.LastSeen != nil || !missing.Stale {
		t.Fatalf("unexpected stream freshness: %s", rec.Body)
	}
}
