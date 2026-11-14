package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// fakeCooldownStore implements the ZSET subset used by the alert cooldowns.
// err simulates a Redis ACL denial (NOPERM) for every command.
type fakeCooldownStore struct {
	scores      map[string]int64
	err         error
	zaddCalls   int
	zrangeCalls int
	zremCalls   int
}

func newFakeCooldownStore() *fakeCooldownStore {
	return &fakeCooldownStore{scores: make(map[string]int64)}
}

func (f *fakeCooldownStore) ZAdd(_ context.Context, _ string, members ...redis.Z) *redis.IntCmd {
	f.zaddCalls++
	if f.err != nil {
		return redis.NewIntResult(0, f.err)
	}
	for _, member := range members {
		name, _ := member.Member.(string)
		if name != "" {
			f.scores[name] = int64(member.Score)
		}
	}
	return redis.NewIntResult(int64(len(members)), nil)
}

func (f *fakeCooldownStore) ZRangeByScore(_ context.Context, _ string, opt *redis.ZRangeBy) *redis.StringSliceCmd {
	f.zrangeCalls++
	if f.err != nil {
		return redis.NewStringSliceResult(nil, f.err)
	}
	min, err := strconv.ParseFloat(opt.Min, 64)
	if err != nil {
		return redis.NewStringSliceResult(nil, err)
	}
	max := float64(1<<62 - 1)
	if opt.Max != "+inf" {
		if max, err = strconv.ParseFloat(opt.Max, 64); err != nil {
			return redis.NewStringSliceResult(nil, err)
		}
	}
	out := make([]string, 0, len(f.scores))
	for member, score := range f.scores {
		if float64(score) >= min && float64(score) <= max {
			out = append(out, member)
		}
	}
	return redis.NewStringSliceResult(out, nil)
}

func (f *fakeCooldownStore) ZRemRangeByScore(_ context.Context, _ string, _, max string) *redis.IntCmd {
	f.zremCalls++
	if f.err != nil {
		return redis.NewIntResult(0, f.err)
	}
	limit, err := strconv.ParseFloat(max, 64)
	if err != nil {
		return redis.NewIntResult(0, err)
	}
	for member, score := range f.scores {
		if float64(score) <= limit {
			delete(f.scores, member)
		}
	}
	return redis.NewIntResult(0, nil)
}

func resetCudyAlertTestState(t *testing.T) {
	t.Helper()
	resetCudyAlerts()
	resetCudyEvents()
	resetCudyState()
	oldHistory := historyCache
	historyCache = nil
	oldStore := cudyStoreOverride
	cudyStoreOverride = nil
	oldCooldowns := cudyCooldownOverride
	cudyCooldownOverride = nil
	t.Cleanup(func() {
		historyCache = oldHistory
		cudyStoreOverride = oldStore
		cudyCooldownOverride = oldCooldowns
		resetCudyAlerts()
	})
}

func captureCudyAlerts(t *testing.T) *[]string {
	t.Helper()
	messages := make([]string, 0, 4)
	old := cudyAlertDispatch
	cudyAlertDispatch = func(subject, message string) {
		messages = append(messages, subject+" | "+message)
	}
	t.Cleanup(func() { cudyAlertDispatch = old })
	return &messages
}

func setCudyAlertClock(t *testing.T, now *int64) {
	t.Helper()
	old := cudyAlertNow
	cudyAlertNow = func() time.Time { return time.Unix(*now, 0) }
	t.Cleanup(func() { cudyAlertNow = old })
}

func TestCudyAlertBandAndCADegradation(t *testing.T) {
	resetCudyAlertTestState(t)
	messages := captureCudyAlerts(t)
	now := int64(1_700_000_000)
	setCudyAlertClock(t, &now)

	degraded := map[string]interface{}{
		"connected": true,
		"band":      float64(3),
		"ca_active": true,
	}
	evaluateCudyAlerts("cellular", degraded)
	if len(*messages) != 0 {
		t.Fatalf("alerted before the 5m window: %v", *messages)
	}

	now += cudyBandDegradeAfter + 1
	evaluateCudyAlerts("cellular", degraded)
	if len(*messages) != 1 {
		t.Fatalf("expected one band alert, got %v", *messages)
	}
	if !strings.Contains((*messages)[0], "band") {
		t.Fatalf("band alert missing reason: %s", (*messages)[0])
	}

	// The 60m cooldown suppresses repeats while the link stays degraded.
	now += 60
	evaluateCudyAlerts("cellular", degraded)
	if len(*messages) != 1 {
		t.Fatalf("cooldown did not suppress a duplicate: %v", *messages)
	}

	// Recovering resets the sustain timer.
	now += 60
	evaluateCudyAlerts("cellular", map[string]interface{}{
		"connected": true,
		"band":      float64(7),
		"ca_active": true,
	})
	now += 10
	evaluateCudyAlerts("cellular", degraded)
	if len(*messages) != 1 {
		t.Fatalf("recovery did not reset the band timer: %v", *messages)
	}
}

func TestCudyAlertCADegradationFromCollectorFields(t *testing.T) {
	resetCudyAlertTestState(t)
	messages := captureCudyAlerts(t)
	now := int64(1_700_000_000)
	setCudyAlertClock(t, &now)

	// The collector publishes scc_count/ca_count, not ca_active. ca_count=1
	// means PCC only, so carrier aggregation is inactive.
	body := map[string]interface{}{
		"connected": true,
		"band":      float64(7),
		"scc_count": float64(0),
		"ca_count":  float64(1),
	}
	evaluateCudyAlerts("cellular", body)
	now += cudyBandDegradeAfter + 1
	evaluateCudyAlerts("cellular", body)
	if len(*messages) != 1 {
		t.Fatalf("expected a CA alert, got %v", *messages)
	}
	if !strings.Contains((*messages)[0], "carrier aggregation") {
		t.Fatalf("CA alert missing reason: %s", (*messages)[0])
	}

	// A disconnected modem is not a band/CA degradation.
	resetCudyAlerts()
	*messages = nil
	now += 100
	disconnected := map[string]interface{}{
		"connected": false,
		"band":      float64(3),
		"ca_active": false,
	}
	evaluateCudyAlerts("cellular", disconnected)
	now += cudyBandDegradeAfter + 1
	evaluateCudyAlerts("cellular", disconnected)
	if len(*messages) != 0 {
		t.Fatalf("alerted while disconnected: %v", *messages)
	}
}

func TestCudyAlertSustainedBandwidthHog(t *testing.T) {
	resetCudyAlertTestState(t)
	messages := captureCudyAlerts(t)
	now := int64(1_700_000_000)
	setCudyAlertClock(t, &now)

	body := map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{
				"hostname":  "laptop",
				"ip":        "192.168.10.42",
				"mac":       "aa:bb:cc:dd:ee:ff",
				"down_kbps": float64(20_000),
				"up_kbps":   float64(15_000),
			},
		},
	}
	for _, step := range []int64{0, 60, 120} {
		now += step
		evaluateCudyAlerts("clients", body)
	}
	if len(*messages) != 0 {
		t.Fatalf("alerted before the 3m window: %v", *messages)
	}

	now += 80 // 200s since the first over-threshold sample
	evaluateCudyAlerts("clients", body)
	if len(*messages) != 1 {
		t.Fatalf("expected one hog alert, got %v", *messages)
	}
	for _, want := range []string{"laptop", "192.168.10.42", "aa:bb:cc:dd:ee:ff", "35.0 Mbps"} {
		if !strings.Contains((*messages)[0], want) {
			t.Fatalf("hog alert missing %q: %s", want, (*messages)[0])
		}
	}

	now += 60
	evaluateCudyAlerts("clients", body)
	if len(*messages) != 1 {
		t.Fatalf("hog cooldown did not suppress a duplicate: %v", *messages)
	}

	// Dropping below the threshold resets the sustain timer.
	quiet := map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{
				"mac":       "aa:bb:cc:dd:ee:ff",
				"down_kbps": float64(100),
				"up_kbps":   float64(0),
			},
		},
	}
	now += 60
	evaluateCudyAlerts("clients", quiet)
	now += 60
	evaluateCudyAlerts("clients", body)
	if len(*messages) != 1 {
		t.Fatalf("quiet sample did not reset the hog timer: %v", *messages)
	}
}

func TestCudyAlertQuotaThresholdsOncePerCycle(t *testing.T) {
	resetCudyAlertTestState(t)
	messages := captureCudyAlerts(t)
	now := time.Date(2026, 11, 14, 12, 0, 0, 0, time.Local).Unix()
	setCudyAlertClock(t, &now)

	store := newFakeHashStore()
	store.vals[cudyConfigKey] = map[string]string{
		"plan_cap_gb": "10",
		"reset_day":   "1",
	}
	cudyStoreOverride = store

	const gb = float64(1 << 30)
	evaluateCudyAlerts("usage", map[string]interface{}{"monthly_bytes": 8.5 * gb})
	if len(*messages) != 1 || !strings.Contains((*messages)[0], "80%") {
		t.Fatalf("expected an 80%% quota alert, got %v", *messages)
	}
	evaluateCudyAlerts("usage", map[string]interface{}{"monthly_bytes": 8.6 * gb})
	if len(*messages) != 1 {
		t.Fatalf("80%% alert repeated in the same cycle: %v", *messages)
	}

	evaluateCudyAlerts("usage", map[string]interface{}{"monthly_bytes": 9.6 * gb})
	if len(*messages) != 2 || !strings.Contains((*messages)[1], "95%") {
		t.Fatalf("expected a 95%% quota alert, got %v", *messages)
	}
	evaluateCudyAlerts("usage", map[string]interface{}{"monthly_bytes": 9.7 * gb})
	if len(*messages) != 2 {
		t.Fatalf("95%% alert repeated in the same cycle: %v", *messages)
	}

	// The next billing cycle is allowed to alert again.
	now = time.Date(2026, 12, 14, 12, 0, 0, 0, time.Local).Unix()
	evaluateCudyAlerts("usage", map[string]interface{}{"monthly_bytes": 8.5 * gb})
	if len(*messages) != 3 || !strings.Contains((*messages)[2], "80%") {
		t.Fatalf("next cycle did not alert: %v", *messages)
	}
}

func TestCudyAlertReconnectInstability(t *testing.T) {
	resetCudyAlertTestState(t)
	messages := captureCudyAlerts(t)
	now := int64(1_700_000_000)
	setCudyAlertClock(t, &now)

	addReconnect := func(ts int64, id string) {
		cudyEventRing.add(cudyEvent{
			"id":    id,
			"ts":    ts,
			"kind":  "connectivity",
			"state": "up",
		})
	}
	addReconnect(now-1000, "r1")
	addReconnect(now-900, "r2")
	addReconnect(now-800, "r3")

	evaluateCudyAlerts("cellular", map[string]interface{}{"connected": true, "band": float64(7), "ca_active": true})
	if len(*messages) != 0 {
		t.Fatalf("alerted without a reconnect increase: %v", *messages)
	}

	addReconnect(now-300, "r4")
	addReconnect(now-200, "r5")
	addReconnect(now-100, "r6")
	now += 60
	evaluateCudyAlerts("cellular", map[string]interface{}{"connected": true, "band": float64(7), "ca_active": true})
	if len(*messages) != 1 {
		t.Fatalf("expected a reconnect alert, got %v", *messages)
	}
	if !strings.Contains((*messages)[0], "reconnects") {
		t.Fatalf("reconnect alert missing detail: %s", (*messages)[0])
	}

	now += 60
	evaluateCudyAlerts("cellular", map[string]interface{}{"connected": true, "band": float64(7), "ca_active": true})
	if len(*messages) != 1 {
		t.Fatalf("reconnect cooldown did not suppress a duplicate: %v", *messages)
	}
}

func TestCudyAlertCooldownRedisFallbackOnNOPERM(t *testing.T) {
	resetCudyAlertTestState(t)
	store := newFakeCooldownStore()
	store.err = errors.New("NOPERM this user has no permissions to run the 'zadd' command")
	cudyCooldownOverride = store

	now := int64(1_700_000_000)
	setAlertCooldown("band_ca", now+3600)
	if store.zaddCalls == 0 {
		t.Fatal("expected the Redis ZSET path to be attempted")
	}
	if !alertCooldownActive("band_ca", now) {
		t.Fatal("memory fallback did not retain the cooldown")
	}
	if alertCooldownActive("band_ca", now+3601) {
		t.Fatal("expired memory cooldown was still active")
	}
}

func TestCudyAlertCooldownUsesRedisZSet(t *testing.T) {
	resetCudyAlertTestState(t)
	store := newFakeCooldownStore()
	cudyCooldownOverride = store

	now := int64(1_700_000_000)
	setAlertCooldown("hog:aa", now+1800)
	if got := store.scores["hog:aa"]; got != now+1800 {
		t.Fatalf("ZADD score = %d, want %d", got, now+1800)
	}
	if !alertCooldownActive("hog:aa", now) {
		t.Fatal("ZSET cooldown was not active")
	}
	if store.zrangeCalls == 0 || store.zremCalls == 0 {
		t.Fatalf("expected ZRANGEBYSCORE/ZREMRANGEBYSCORE calls, got range=%d rem=%d", store.zrangeCalls, store.zremCalls)
	}
	if alertCooldownActive("hog:aa", now+1801) {
		t.Fatal("expired ZSET cooldown was still active")
	}
	if _, ok := store.scores["hog:aa"]; ok {
		t.Fatal("expired member was not trimmed")
	}
}

func TestHandleCudyStateTriggersAlerts(t *testing.T) {
	resetCudyAlertTestState(t)
	messages := captureCudyAlerts(t)
	now := int64(1_700_000_000)
	setCudyAlertClock(t, &now)

	payload := []byte(`{"ts":1700000000,"connected":true,"band":3,"ca_active":true}`)
	handleCudyState("cudy/state/cellular", payload)
	if len(*messages) != 0 {
		t.Fatalf("alerted before the sustain window: %v", *messages)
	}
	now += cudyBandDegradeAfter + 1
	handleCudyState("cudy/state/cellular", payload)
	if len(*messages) != 1 {
		t.Fatalf("handleCudyState did not evaluate alerts: %v", *messages)
	}
}

func TestCudyCycleStartMatchesDashboard(t *testing.T) {
	now := time.Date(2026, 11, 14, 12, 0, 0, 0, time.Local)
	start := cudyCycleStartTs(1, now)
	want := time.Date(2026, 11, 1, 0, 0, 0, 0, time.Local).Unix()
	if start != want {
		t.Fatalf("cycle start = %d, want %d", start, want)
	}

	// A start day beyond the current month length clamps to the last day.
	now = time.Date(2026, 2, 15, 12, 0, 0, 0, time.Local)
	start = cudyCycleStartTs(31, now)
	want = time.Date(2026, 1, 31, 0, 0, 0, 0, time.Local).Unix()
	if start != want {
		t.Fatalf("clamped cycle start = %d, want %d", start, want)
	}
}
