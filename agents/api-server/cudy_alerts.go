package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// cudy_alerts.go evaluates dashboard-facing Cudy health rules on every state
// update. Notifications are sent to a signal-cli REST API when configured;
// otherwise every rule still runs but dispatch is a no-op.
const (
	cudyAlertCooldownsKey = "pi-mix:cudy:alert_cooldowns"

	cudyBandDegradeAfter   = int64(5 * 60)
	cudyBandCooldown       = int64(60 * 60)
	cudyHogAfter           = int64(3 * 60)
	cudyHogCooldown        = int64(30 * 60)
	cudyHogMinSamples      = 3
	cudyHogWindow          = int64(15 * 60)
	cudyHogMinMbps         = 30.0
	cudyReconnectWindow    = int64(60 * 60)
	cudyReconnectThreshold = 3
	cudyReconnectCooldown  = int64(60 * 60)
)

// cudyCooldownRedis is the ZSET subset granted by the pi-mix Redis ACL.
type cudyCooldownRedis interface {
	ZAdd(ctx context.Context, key string, members ...redis.Z) *redis.IntCmd
	ZRangeByScore(ctx context.Context, key string, opt *redis.ZRangeBy) *redis.StringSliceCmd
	ZRemRangeByScore(ctx context.Context, key, min, max string) *redis.IntCmd
}

var (
	cudyCooldownOverride cudyCooldownRedis
	cudyCooldownsMu      sync.Mutex
	cudyCooldownsMemory  = make(map[string]int64)

	cudyAlertsMu sync.Mutex
	cudyAlerts   = newCudyAlertRuntime()

	// cudyAlertNow and cudyAlertDispatch are seams for deterministic tests.
	cudyAlertNow      = time.Now
	cudyAlertDispatch = sendSignalAlert

	cudySignalHTTPClient = &http.Client{Timeout: 5 * time.Second}
)

type cudyAlertRuntime struct {
	bandSince    int64
	hogSince     map[string]int64
	hogSamples   map[string]int
	reconnectLog []cudyReconnectSample
}

type cudyReconnectSample struct {
	ts    int64
	count int
}

func newCudyAlertRuntime() cudyAlertRuntime {
	return cudyAlertRuntime{
		hogSince:   make(map[string]int64),
		hogSamples: make(map[string]int),
	}
}

// resetCudyAlerts clears evaluator state (used by tests and full resets).
func resetCudyAlerts() {
	cudyAlertsMu.Lock()
	cudyAlerts = newCudyAlertRuntime()
	cudyAlertsMu.Unlock()
	cudyCooldownsMu.Lock()
	cudyCooldownsMemory = make(map[string]int64)
	cudyCooldownsMu.Unlock()
}

func cudyCooldownStore() cudyCooldownRedis {
	if cudyCooldownOverride != nil {
		return cudyCooldownOverride
	}
	if historyCache == nil {
		return nil
	}
	return historyCache
}

// alertCooldownActive checks the Redis ZSET first. Any Redis error (notably
// NOPERM under the sealed ACL) falls back to the in-memory map.
func alertCooldownActive(member string, now int64) bool {
	if store := cudyCooldownStore(); store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		nowS := strconv.FormatInt(now, 10)
		if err := store.ZRemRangeByScore(ctx, cudyAlertCooldownsKey, "-inf", nowS).Err(); err == nil {
			members, err := store.ZRangeByScore(ctx, cudyAlertCooldownsKey, &redis.ZRangeBy{Min: nowS, Max: "+inf"}).Result()
			if err == nil {
				for _, candidate := range members {
					if candidate == member {
						return true
					}
				}
				return false
			}
		}
	}
	cudyCooldownsMu.Lock()
	defer cudyCooldownsMu.Unlock()
	expiry, ok := cudyCooldownsMemory[member]
	if !ok {
		return false
	}
	if expiry <= now {
		delete(cudyCooldownsMemory, member)
		return false
	}
	return true
}

// setAlertCooldown writes an expiry score into the ZSET, falling back to memory
// when Redis is unavailable or the command is denied.
func setAlertCooldown(member string, expiry int64) {
	if store := cudyCooldownStore(); store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := store.ZAdd(ctx, cudyAlertCooldownsKey, redis.Z{Score: float64(expiry), Member: member}).Err(); err == nil {
			return
		}
	}
	cudyCooldownsMu.Lock()
	cudyCooldownsMemory[member] = expiry
	cudyCooldownsMu.Unlock()
}

// evaluateCudyAlerts runs the health rules for one cached state area.
func evaluateCudyAlerts(area string, body map[string]interface{}) {
	if body == nil {
		return
	}
	now := cudyAlertNow().Unix()
	switch area {
	case "cellular":
		evaluateBandCA(body, now)
		evaluateReconnectInstability(now)
	case "clients":
		evaluateBandwidthHogs(body, now)
	case "usage", "usage_config":
		evaluateQuotaThresholds(body, now)
	}
}

func numericFloat(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}

func evaluateBandCA(body map[string]interface{}, now int64) {
	// A disconnected modem has no serving cell; that is a link problem, not a
	// band/CA degradation. Reset the timer and wait for the link to return.
	if connected, ok := body["connected"].(bool); ok && !connected {
		cudyAlertsMu.Lock()
		cudyAlerts.bandSince = 0
		cudyAlertsMu.Unlock()
		return
	}

	band, hasBand := numericInt64(body["band"])
	caActive := true
	hasCA := false
	if v, ok := body["ca_active"].(bool); ok {
		caActive, hasCA = v, true
	} else if v, ok := numericInt64(body["scc_count"]); ok {
		caActive, hasCA = v > 0, true
	} else if list, ok := body["scc_list"].([]interface{}); ok {
		caActive, hasCA = len(list) > 0, true
	} else if v, ok := numericInt64(body["ca_count"]); ok {
		// ca_count includes the PCC, so 1 means no secondary carrier.
		caActive, hasCA = v > 1, true
	}
	if !hasBand && !hasCA {
		return
	}

	var reasons []string
	if hasBand && band != 7 {
		reasons = append(reasons, fmt.Sprintf("LTE band is %d (expected 7)", band))
	}
	if hasCA && !caActive {
		reasons = append(reasons, "carrier aggregation is inactive")
	}

	cudyAlertsMu.Lock()
	if len(reasons) == 0 {
		cudyAlerts.bandSince = 0
		cudyAlertsMu.Unlock()
		return
	}
	if cudyAlerts.bandSince == 0 {
		cudyAlerts.bandSince = now
	}
	since := cudyAlerts.bandSince
	cudyAlertsMu.Unlock()

	if now-since <= cudyBandDegradeAfter {
		return
	}
	if alertCooldownActive("band_ca", now) {
		return
	}
	subject := "Cudy LTE band/CA degradation"
	message := fmt.Sprintf("%s sustained for %s.", strings.Join(reasons, " and "), fmtDurationSeconds(now-since))
	cudyAlertDispatch(subject, message)
	setAlertCooldown("band_ca", now+cudyBandCooldown)
}

func evaluateBandwidthHogs(body map[string]interface{}, now int64) {
	raw, ok := body["clients"].([]interface{})
	if !ok {
		return
	}

	active := make(map[string]bool)
	for _, item := range raw {
		client, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		mac, _ := client["mac"].(string)
		if mac == "" {
			continue
		}
		down, _ := numericFloat(client["down_kbps"])
		up, _ := numericFloat(client["up_kbps"])
		mbps := (down + up) / 1000
		if mbps < cudyHogMinMbps {
			continue
		}
		active[mac] = true

		cudyAlertsMu.Lock()
		if cudyAlerts.hogSince[mac] == 0 {
			cudyAlerts.hogSince[mac] = now
		}
		cudyAlerts.hogSamples[mac]++
		since := cudyAlerts.hogSince[mac]
		samples := cudyAlerts.hogSamples[mac]
		cudyAlertsMu.Unlock()

		if now-since <= cudyHogAfter || samples < cudyHogMinSamples {
			continue
		}
		if alertCooldownActive("hog:"+mac, now) {
			continue
		}
		hostname, _ := client["hostname"].(string)
		if hostname == "" {
			hostname = clientDisplayName("", mac)
		}
		ip, _ := client["ip"].(string)
		subject := "Cudy sustained bandwidth hog"
		message := fmt.Sprintf("%s (%s, %s) has used %.1f Mbps combined for %s.",
			hostname, ip, mac, mbps, fmtDurationSeconds(now-since))
		cudyAlertDispatch(subject, message)
		setAlertCooldown("hog:"+mac, now+cudyHogCooldown)
	}

	// Forget clients that dropped below the threshold or disappeared.
	cudyAlertsMu.Lock()
	for mac := range cudyAlerts.hogSince {
		if !active[mac] {
			delete(cudyAlerts.hogSince, mac)
			delete(cudyAlerts.hogSamples, mac)
		}
	}
	cudyAlertsMu.Unlock()
}

func evaluateQuotaThresholds(body map[string]interface{}, now int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cfg := loadCudyConfig(ctx, cudyHashStore(), cudyUsageConfigSnapshot())
	if cfg.PlanCapBytes <= 0 {
		return
	}
	cycleStart := cudyCycleStartTs(cfg.ResetDay, time.Unix(now, 0))
	used := 0.0
	if cycle, ok := cudyBurnSummary(ctx, historyCache, cycleStart, now)["delta_bytes"].(float64); ok {
		used = cycle
	} else if monthly, ok := numericFloat(body["monthly_bytes"]); ok {
		used = monthly
	}
	if used <= 0 {
		return
	}
	pct := used / float64(cfg.PlanCapBytes) * 100
	// Alert only the highest crossed threshold so a jump from 75% to 96% sends
	// one message instead of two. The member includes the cycle start, so each
	// threshold can alert again in the next billing cycle.
	threshold := 0
	for _, candidate := range []int{95, 80} {
		if pct >= float64(candidate) {
			threshold = candidate
			break
		}
	}
	if threshold == 0 {
		return
	}
	member := fmt.Sprintf("quota:%d:%d", threshold, cycleStart)
	if alertCooldownActive(member, now) {
		return
	}
	subject := fmt.Sprintf("Cudy data quota %d%%", threshold)
	message := fmt.Sprintf("Billing cycle usage is %.1f%% (%s of %s).", pct,
		formatAlertBytes(used), formatAlertBytes(float64(cfg.PlanCapBytes)))
	cudyAlertDispatch(subject, message)
	setAlertCooldown(member, cycleStart+31*24*3600)
}

func evaluateReconnectInstability(now int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	summary := cudyEventSummary(ctx, historyCache, now)
	count := 0
	if v, ok := summary["reconnects_24h"].(int); ok {
		count = v
	}

	cudyAlertsMu.Lock()
	cudyAlerts.reconnectLog = append(cudyAlerts.reconnectLog, cudyReconnectSample{ts: now, count: count})
	kept := cudyAlerts.reconnectLog[:0]
	for _, sample := range cudyAlerts.reconnectLog {
		if sample.ts >= now-cudyReconnectWindow {
			kept = append(kept, sample)
		}
	}
	cudyAlerts.reconnectLog = kept
	baseline := cudyAlerts.reconnectLog[0]
	cudyAlertsMu.Unlock()

	if count-baseline.count < cudyReconnectThreshold {
		return
	}
	if alertCooldownActive("reconnect_instability", now) {
		return
	}
	subject := "Cudy connection instability"
	message := fmt.Sprintf("%d reconnects in the last 24h (%d more within %s).",
		count, count-baseline.count, fmtDurationSeconds(now-baseline.ts))
	cudyAlertDispatch(subject, message)
	setAlertCooldown("reconnect_instability", now+cudyReconnectCooldown)
}

// cudyCycleStartTs mirrors the dashboard billing-cycle calculation.
func cudyCycleStartTs(day int, now time.Time) int64 {
	if day < 1 || day > 31 {
		day = 1
	}
	makeDate := func(year int, month time.Month) time.Time {
		last := time.Date(year, month+1, 0, 0, 0, 0, 0, now.Location()).Day()
		d := day
		if d > last {
			d = last
		}
		return time.Date(year, month, d, 0, 0, 0, 0, now.Location())
	}
	start := makeDate(now.Year(), now.Month())
	if start.After(now) {
		start = makeDate(now.Year(), now.Month()-1)
	}
	return start.Unix()
}

func fmtDurationSeconds(seconds int64) string {
	if seconds < 60 {
		return fmt.Sprintf("%ds", seconds)
	}
	if seconds < 3600 {
		return fmt.Sprintf("%dm", seconds/60)
	}
	return fmt.Sprintf("%dh%dm", seconds/3600, (seconds%3600)/60)
}

func formatAlertBytes(value float64) string {
	const (
		mb = 1024 * 1024
		gb = 1024 * mb
	)
	if math.Abs(value) >= gb {
		return fmt.Sprintf("%.2f GB", value/gb)
	}
	return fmt.Sprintf("%.1f MB", value/mb)
}

type signalAlertConfig struct {
	URL        string
	Sender     string
	Recipients []string
}

func signalConfigFromEnv() signalAlertConfig {
	cfg := signalAlertConfig{
		URL:    strings.TrimRight(strings.TrimSpace(os.Getenv("SIGNAL_API_URL")), "/"),
		Sender: strings.TrimSpace(os.Getenv("SIGNAL_SENDER")),
	}
	for _, recipient := range strings.Split(os.Getenv("SIGNAL_RECIPIENTS"), ",") {
		if recipient = strings.TrimSpace(recipient); recipient != "" {
			cfg.Recipients = append(cfg.Recipients, recipient)
		}
	}
	return cfg
}

// sendSignalAlert posts one message through signal-cli-rest-api. It is a clean
// no-op when SIGNAL_API_URL, SIGNAL_SENDER or SIGNAL_RECIPIENTS are unset.
// Delivery runs off the MQTT handler so a slow Signal API cannot delay state
// processing.
func sendSignalAlert(subject, message string) {
	cfg := signalConfigFromEnv()
	if cfg.URL == "" || cfg.Sender == "" || len(cfg.Recipients) == 0 {
		return
	}
	go postSignalAlert(cfg, subject, message)
}

func postSignalAlert(cfg signalAlertConfig, subject, message string) {
	payload, err := json.Marshal(map[string]interface{}{
		"message":    subject + "\n" + message,
		"number":     cfg.Sender,
		"recipients": cfg.Recipients,
	})
	if err != nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, cfg.URL+"/v2/send", bytes.NewReader(payload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cudySignalHTTPClient.Do(req)
	if err != nil {
		log.Printf("cudy signal alert failed: %v", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("cudy signal alert rejected: HTTP %d", resp.StatusCode)
	}
}
