package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"

	"github.com/redis/go-redis/v9"
)

// Cudy bookkeeping keys. Link timers are stored separately from the bounded
// event timeline so trimming events does not discard the current timers.
const (
	cudyStateMetaKey     = "pi-mix:cudy:state_meta"
	cudyClientsKey       = "pi-mix:cudy:clients"
	cudyDeviceUsageKey   = "pi-mix:cudy:device_usage:1h"
	cudyConfigKey        = "pi-mix:cudy:config"
	cudyCyclesKey        = "pi-mix:cudy:cycles:canonical"
	cudyClientLeaveDelay = int64(10 * 60)
)

// redisCudyStore uses commands allowed by the pi-mix ACL. HGetAll is only
// needed to read legacy config hashes.
type redisCudyStore interface {
	Get(ctx context.Context, key string) *redis.StringCmd
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) *redis.StatusCmd
	HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd
}

// cudyStoreOverride lets tests exercise the config/state paths without a live
// Redis. Production always uses historyCache.
var cudyStoreOverride redisCudyStore

func cudyStore() redisCudyStore {
	if cudyStoreOverride != nil {
		return cudyStoreOverride
	}
	if historyCache == nil {
		return nil
	}
	return historyCache
}

// cudyEvent is one flattened cudy/events/<kind> payload. Events are published
// non-retained, so the API persists them in Redis and keeps a small in-memory
// ring as an immediate-read fallback after a restart.
type cudyEvent map[string]interface{}

func (e cudyEvent) id() string {
	s, _ := e["id"].(string)
	return s
}

func (e cudyEvent) kind() string {
	s, _ := e["kind"].(string)
	return s
}

func (e cudyEvent) ts() int64 {
	switch v := e["ts"].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case json.Number:
		n, _ := v.Int64()
		return n
	}
	return 0
}

func cudyEventString(e cudyEvent, key string) string {
	switch v := e[key].(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(v)
	}
	return ""
}

// eventRing is a bounded, newest-last list of events.
type eventRing struct {
	mu     sync.Mutex
	max    int
	events []cudyEvent
	ids    map[string]bool
}

func newEventRing(max int) *eventRing {
	return &eventRing{max: max, ids: make(map[string]bool)}
}

// add stores an event unless its id was already seen. It returns false for a
// duplicate id, matching the Redis ZSET's identical-member deduplication.
func (r *eventRing) add(ev cudyEvent) bool {
	id := ev.id()
	r.mu.Lock()
	defer r.mu.Unlock()
	if id != "" && r.ids[id] {
		return false
	}
	r.events = append(r.events, ev)
	if id != "" {
		r.ids[id] = true
	}
	for len(r.events) > r.max {
		dropped := r.events[0]
		r.events = r.events[1:]
		if droppedID := dropped.id(); droppedID != "" {
			delete(r.ids, droppedID)
		}
	}
	return true
}

// since returns events at or after since, newest first, optionally filtered by
// kind. limit <= 0 means no limit.
func (r *eventRing) since(since int64, kind string, limit int) []cudyEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]cudyEvent, 0, len(r.events))
	for i := len(r.events) - 1; i >= 0; i-- {
		ev := r.events[i]
		if ev.ts() < since {
			continue
		}
		if kind != "" && ev.kind() != kind {
			continue
		}
		out = append(out, ev)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

var cudyEventRing = newEventRing(500)

// cudyEventDedup suppresses the same transition arriving from both the
// collector's event topic and the API's state-diff derivation. QoS0 events can
// be missed, so deriving from retained state is the safety net.
var cudyEventDedup = struct {
	mu   sync.Mutex
	last map[string]int64
}{last: make(map[string]int64)}

const cudyEventDedupWindow = int64(120)

func cudyEventSignature(ev cudyEvent) string {
	kind := ev.kind()
	switch kind {
	case "connectivity":
		return kind + "|" + cudyEventString(ev, "state")
	case "public_ip":
		return kind + "|" + cudyEventString(ev, "current")
	case "cell_change":
		return kind + "|" + cudyEventString(ev, "cell_id") + "|" + cudyEventString(ev, "pcid")
	case "ca_change":
		return kind + "|" + cudyEventString(ev, "ca_count") + "|" + cudyEventString(ev, "scc_count")
	case "client_join", "client_leave":
		return kind + "|" + cudyEventString(ev, "mac")
	}
	if id := ev.id(); id != "" {
		return kind + "|id:" + id
	}
	return kind + "|" + strconv.FormatInt(ev.ts(), 10)
}

func cudyEventDuplicate(ev cudyEvent, now int64) bool {
	sig := cudyEventSignature(ev)
	cudyEventDedup.mu.Lock()
	defer cudyEventDedup.mu.Unlock()
	if ts, ok := cudyEventDedup.last[sig]; ok && now-ts < cudyEventDedupWindow {
		return true
	}
	cudyEventDedup.last[sig] = now
	if len(cudyEventDedup.last) > 2000 {
		for k, ts := range cudyEventDedup.last {
			if now-ts > 3600 {
				delete(cudyEventDedup.last, k)
			}
		}
	}
	return false
}

// handleCudyEvent ingests one cudy/events/<kind> message.
func handleCudyEvent(topic string, payload []byte) {
	kind := strings.TrimPrefix(topic, "cudy/events/")
	if kind == "" || strings.Contains(kind, "/") {
		return
	}
	var ev cudyEvent
	if err := json.Unmarshal(payload, &ev); err != nil || ev == nil {
		return
	}
	if ev.kind() == "" {
		ev["kind"] = kind
	}
	emitCudyEvent(ev)
}

// emitCudyEvent normalizes, deduplicates and queues one event. Client leaves
// are held for a debounce window so a client roaming between radios/APs does
// not produce a spurious leave/join pair.
func emitCudyEvent(ev cudyEvent) {
	if ev == nil || ev.kind() == "" {
		return
	}
	now := time.Now().Unix()
	if ev.ts() == 0 {
		ev["ts"] = float64(now)
	}
	if ev.id() == "" {
		ev["id"] = fmt.Sprintf("%s-%d", ev.kind(), ev.ts())
	}
	for _, field := range cudySensitiveFields {
		delete(ev, field)
	}
	mac := cudyEventString(ev, "mac")
	switch ev.kind() {
	case "client_leave":
		if mac != "" {
			queuePendingClientLeave(mac, ev, now+cudyClientLeaveDelay)
			return
		}
	case "client_join":
		if mac != "" {
			cancelPendingClientLeave(mac)
		}
	}
	emitCudyEventNow(ev, now)
}

// emitCudyEventNow performs the actual dedup, persistence and broadcast.
func emitCudyEventNow(ev cudyEvent, now int64) {
	if cudyEventDuplicate(ev, now) {
		return
	}
	cudyEventRing.add(ev)
	persistCudyEvent(ev)
	updateCudyMeta(ev)
	broadcast(map[string]interface{}{"sensor": "cudy_event", "data": ev})
}

type pendingClientLeave struct {
	event cudyEvent
	due   int64
}

var cudyPendingLeaves = struct {
	mu    sync.Mutex
	byMAC map[string]pendingClientLeave
}{byMAC: make(map[string]pendingClientLeave)}

func queuePendingClientLeave(mac string, ev cudyEvent, due int64) {
	cudyPendingLeaves.mu.Lock()
	cudyPendingLeaves.byMAC[mac] = pendingClientLeave{event: ev, due: due}
	cudyPendingLeaves.mu.Unlock()
}

func cancelPendingClientLeave(mac string) {
	cudyPendingLeaves.mu.Lock()
	delete(cudyPendingLeaves.byMAC, mac)
	cudyPendingLeaves.mu.Unlock()
}

// flushPendingLeaves persists leaves whose debounce window has elapsed and
// returns how many were emitted.
func flushPendingLeaves(now int64) int {
	var ready []cudyEvent
	cudyPendingLeaves.mu.Lock()
	for mac, pending := range cudyPendingLeaves.byMAC {
		if now >= pending.due {
			ready = append(ready, pending.event)
			delete(cudyPendingLeaves.byMAC, mac)
		}
	}
	cudyPendingLeaves.mu.Unlock()
	for _, ev := range ready {
		emitCudyEventNow(ev, now)
	}
	return len(ready)
}

func pendingClientLeaveCount() int {
	cudyPendingLeaves.mu.Lock()
	defer cudyPendingLeaves.mu.Unlock()
	return len(cudyPendingLeaves.byMAC)
}

func cudyPendingLeavesLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		flushPendingLeaves(time.Now().Unix())
	}
}

// resetCudyPendingLeaves drops queued leaves (tests and full resets).
func resetCudyPendingLeaves() {
	cudyPendingLeaves.mu.Lock()
	cudyPendingLeaves.byMAC = make(map[string]pendingClientLeave)
	cudyPendingLeaves.mu.Unlock()
}

// persistCudyEvent writes the event to the Redis ZSET and trims the retention
// horizon. Plain pipeline only: the pi-mix ACL grants no MULTI/EXEC.
func persistCudyEvent(ev cudyEvent) {
	if historyCache == nil {
		return
	}
	member, err := json.Marshal(ev)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	trimBefore := strconv.FormatInt(time.Now().Unix()-cudyEventsRetention, 10)
	pipe := historyCache.Pipeline()
	pipe.ZAdd(ctx, cudyEventsKey, redis.Z{Score: float64(ev.ts()), Member: string(member)})
	pipe.ZRemRangeByScore(ctx, cudyEventsKey, "-inf", trimBefore)
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("cudy event persist failed: %v", err)
	}
}

// cudyStateMeta is the durable link bookkeeping exposed with the event
// timeline. Its JSON snapshot outlives the bounded client/cell event window.
type cudyStateMeta struct {
	CurrentCellID   string `json:"current_cell_id"`
	CellSinceTS     int64  `json:"cell_since_ts"`
	CurrentPublicIP string `json:"current_public_ip"`
	IPSinceTS       int64  `json:"ip_since_ts"`
	LastReconnectTS int64  `json:"last_reconnect_ts"`
	LastRebootTS    int64  `json:"last_reboot_ts"`
}

var (
	cudyMetaMu sync.Mutex
	cudyMeta   cudyStateMeta
)

func loadCudyStateMeta(ctx context.Context, store redisCudyStore) cudyStateMeta {
	var meta cudyStateMeta
	if store == nil {
		return meta
	}
	raw, err := store.Get(ctx, cudyStateMetaKey).Bytes()
	if err == redis.Nil {
		return meta
	}
	if err != nil {
		log.Printf("cudy state meta load failed: %v", err)
		return meta
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		log.Printf("cudy state meta decode failed: %v", err)
		return cudyStateMeta{}
	}
	return meta
}

func saveCudyStateMeta(ctx context.Context, store redisCudyStore, meta cudyStateMeta) {
	if store == nil {
		return
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		log.Printf("cudy state meta encode failed: %v", err)
		return
	}
	err = store.Set(ctx, cudyStateMetaKey, raw, 14*24*time.Hour).Err()
	if err != nil {
		log.Printf("cudy state meta save failed: %v", err)
	}
}

// hydrateCudyState loads the durable link timers and seeds the state-diff
// baseline so an API restart does not forget the current cell or public IP.
func hydrateCudyState(ctx context.Context, store redisCudyStore) {
	meta := loadCudyStateMeta(ctx, store)
	cudyMetaMu.Lock()
	cudyMeta = meta
	cudyMetaMu.Unlock()

	cudyDerivedMu.Lock()
	if meta.CurrentCellID != "" {
		cudyDerived.cellID = meta.CurrentCellID
	}
	if meta.CurrentPublicIP != "" {
		cudyDerived.publicIP = meta.CurrentPublicIP
	}
	cudyDerivedMu.Unlock()
}

func cudyMetaSnapshot() cudyStateMeta {
	cudyMetaMu.Lock()
	defer cudyMetaMu.Unlock()
	return cudyMeta
}

func saveCudyMetaSnapshot(meta cudyStateMeta) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	saveCudyStateMeta(ctx, cudyStore(), meta)
}

// updateCudyMeta advances the durable link timers for a stored event.
func updateCudyMeta(ev cudyEvent) {
	ts := ev.ts()
	if ts == 0 {
		ts = time.Now().Unix()
	}
	cudyMetaMu.Lock()
	changed := false
	switch ev.kind() {
	case "connectivity":
		if cudyEventString(ev, "state") == "up" {
			cudyMeta.LastReconnectTS = ts
			changed = true
		}
	case "public_ip":
		if ip := cudyEventString(ev, "current"); ip != "" && ip != cudyMeta.CurrentPublicIP {
			cudyMeta.CurrentPublicIP = ip
			cudyMeta.IPSinceTS = ts
			changed = true
		}
	case "cell_change":
		if id := cudyEventString(ev, "cell_id"); id != "" && id != cudyMeta.CurrentCellID {
			cudyMeta.CurrentCellID = id
			cudyMeta.CellSinceTS = ts
			changed = true
		}
	case "reboot":
		cudyMeta.LastRebootTS = ts
		changed = true
	}
	snapshot := cudyMeta
	cudyMetaMu.Unlock()
	if changed {
		saveCudyMetaSnapshot(snapshot)
	}
}

// seedCudyMeta records the first observed cell/IP without emitting an event.
func seedCudyMeta(cellID, publicIP string, ts int64) {
	if ts == 0 {
		ts = time.Now().Unix()
	}
	cudyMetaMu.Lock()
	changed := false
	if cellID != "" && cudyMeta.CurrentCellID == "" {
		cudyMeta.CurrentCellID = cellID
		cudyMeta.CellSinceTS = ts
		changed = true
	}
	if publicIP != "" && cudyMeta.CurrentPublicIP == "" {
		cudyMeta.CurrentPublicIP = publicIP
		cudyMeta.IPSinceTS = ts
		changed = true
	}
	snapshot := cudyMeta
	cudyMetaMu.Unlock()
	if changed {
		saveCudyMetaSnapshot(snapshot)
	}
}

func cudyBodyTS(body map[string]interface{}) int64 {
	if v, ok := body["ts"].(float64); ok && v > 0 {
		return int64(v)
	}
	return time.Now().Unix()
}

func numericInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	}
	return 0, false
}

// persistCudyClientSample stores one client snapshot in a ZSET and prunes
// samples older than 24 hours using commands allowed by the pi-mix ACL.
func persistCudyClientSample(sample clientSample) {
	if historyCache == nil {
		return
	}
	member, err := json.Marshal(sample)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	trimBefore := strconv.FormatInt(time.Now().Unix()-cudyClientWindow, 10)
	pipe := historyCache.Pipeline()
	pipe.ZAdd(ctx, cudyClientsKey, redis.Z{Score: float64(sample.TS), Member: string(member)})
	pipe.ZRemRangeByScore(ctx, cudyClientsKey, "-inf", trimBefore)
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("cudy client history persist failed: %v", err)
	}
}

func hydrateCudyClientHistory(ctx context.Context, rdb *redis.Client) {
	if rdb == nil {
		return
	}
	now := time.Now().Unix()
	members, err := rdb.ZRangeByScore(ctx, cudyClientsKey, &redis.ZRangeBy{
		Min: strconv.FormatInt(now-cudyClientWindow, 10),
		Max: "+inf",
	}).Result()
	if err != nil {
		log.Printf("cudy client history hydrate failed: %v", err)
		return
	}
	for _, member := range members {
		var sample clientSample
		if json.Unmarshal([]byte(member), &sample) == nil && sample.TS > 0 {
			cudyClientRing.add(sample)
		}
	}
}

// getCudyEvents merges Redis (durable) with the in-process ring (recent). The
// ring covers the window between a restart and the first Redis read.
func getCudyEvents(ctx context.Context, rdb *redis.Client, since int64, kind string, limit int) ([]cudyEvent, error) {
	merged := make(map[string]cudyEvent)
	order := make([]cudyEvent, 0, 256)

	appendEvent := func(ev cudyEvent) {
		if ev == nil || ev.ts() < since {
			return
		}
		if kind != "" && ev.kind() != kind {
			return
		}
		id := ev.id()
		if id != "" {
			if _, ok := merged[id]; ok {
				return
			}
			merged[id] = ev
		}
		order = append(order, ev)
	}

	var redisErr error
	if rdb != nil {
		members, err := rdb.ZRangeByScore(ctx, cudyEventsKey, &redis.ZRangeBy{
			Min: strconv.FormatInt(since, 10),
			Max: "+inf",
		}).Result()
		if err != nil {
			redisErr = err
		} else {
			for _, m := range members {
				var ev cudyEvent
				if json.Unmarshal([]byte(m), &ev) == nil {
					appendEvent(ev)
				}
			}
		}
	}
	for _, ev := range cudyEventRing.since(since, kind, 0) {
		appendEvent(ev)
	}

	sort.SliceStable(order, func(i, j int) bool { return order[i].ts() > order[j].ts() })
	if limit > 0 && len(order) > limit {
		order = order[:limit]
	}
	if len(order) == 0 && redisErr != nil {
		return nil, redisErr
	}
	return order, nil
}

// cudyEventSummary computes link timers over the full durable event ZSET so a
// high-frequency client/cell stream cannot hide older reconnects.
func cudyEventSummary(ctx context.Context, rdb *redis.Client, now int64) map[string]any {
	meta := cudyMetaSnapshot()
	out := map[string]any{
		"reconnects_24h":    0,
		"reconnects_7d":     0,
		"reconnects_30d":    0,
		"last_reconnect_ts": meta.LastReconnectTS,
		"cell_since_ts":     meta.CellSinceTS,
		"ip_since_ts":       meta.IPSinceTS,
		"last_reboot_ts":    meta.LastRebootTS,
	}
	cutoff := now - 30*24*3600
	events := make([]cudyEvent, 0, 256)
	if rdb != nil {
		members, err := rdb.ZRangeByScore(ctx, cudyEventsKey, &redis.ZRangeBy{
			Min: strconv.FormatInt(cutoff, 10),
			Max: "+inf",
		}).Result()
		if err != nil {
			log.Printf("cudy event summary: %v", err)
		} else {
			for _, member := range members {
				var ev cudyEvent
				if json.Unmarshal([]byte(member), &ev) == nil {
					events = append(events, ev)
				}
			}
		}
	}
	if len(events) == 0 {
		events = cudyEventRing.since(cutoff, "connectivity", 0)
	}

	var day, week, month int
	var last int64
	for _, ev := range events {
		if ev.kind() != "connectivity" || cudyEventString(ev, "state") != "up" {
			continue
		}
		ts := ev.ts()
		if ts > last {
			last = ts
		}
		if ts >= now-24*3600 {
			day++
		}
		if ts >= now-7*24*3600 {
			week++
		}
		month++
	}
	out["reconnects_24h"] = day
	out["reconnects_7d"] = week
	out["reconnects_30d"] = month
	if last > meta.LastReconnectTS {
		out["last_reconnect_ts"] = last
	}
	return out
}

func handleCudyEvents(w http.ResponseWriter, r *http.Request) {
	now := time.Now().Unix()
	since := now - 7*24*3600
	if v := r.URL.Query().Get("since"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 && n <= now {
			since = n
		}
	}
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 1000 {
		limit = 1000
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	events, err := getCudyEvents(ctx, historyCache, since, r.URL.Query().Get("kind"), limit)
	if err != nil {
		http.Error(w, "event storage is unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"events":  events,
		"summary": cudyEventSummary(ctx, historyCache, now),
	})
}

func handleCudyClientsHistory(w http.ResponseWriter, r *http.Request) {
	now := time.Now().Unix()
	since := now - cudyClientWindow
	if v := r.URL.Query().Get("since"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 && n <= now {
			since = n
		}
	}
	if min := now - cudyClientWindow; since < min {
		since = min
	}
	samples := cudyClientRing.since(since)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"window_seconds": cudyClientWindow,
		"samples":        samples,
	})
}

// clientSampleFromState keeps only the fields the dashboard charts need. The
// collector caps its own payload at 4096 bytes; this is a second guard.
func clientSampleFromState(body map[string]interface{}) (clientSample, bool) {
	ts := int64(0)
	if v, ok := body["ts"].(float64); ok {
		ts = int64(v)
	}
	if ts == 0 {
		ts = time.Now().Unix()
	}
	raw, ok := body["clients"].([]interface{})
	if !ok {
		return clientSample{}, false
	}
	sample := clientSample{TS: ts, Clients: make([]map[string]interface{}, 0, len(raw))}
	fields := []string{"hostname", "conn_type", "ip", "mac", "up_kbps", "down_kbps", "signal", "online", "online_seconds", "internet"}
	for _, item := range raw {
		src, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		dst := make(map[string]interface{}, len(fields))
		for _, f := range fields {
			if v, ok := src[f]; ok {
				dst[f] = v
			}
		}
		if _, ok := dst["mac"]; !ok {
			if _, ok := dst["hostname"]; !ok {
				continue
			}
		}
		sample.Clients = append(sample.Clients, dst)
		if len(sample.Clients) >= 64 {
			break
		}
	}
	return sample, true
}

// derivedCudy tracks the previous retained-state values used to synthesize
// events when the non-retained collector event was missed.
type derivedCudy struct {
	connected       bool
	hasConnected    bool
	connectedSec    int64
	hasConnectedSec bool
	publicIP        string
	cellID          string
	pcid            interface{}
	band            interface{}
	caCount         interface{}
	sccCount        interface{}
	clientsInit     bool
	clients         map[string]bool
	clientNames     map[string]string
}

var (
	cudyDerivedMu sync.Mutex
	cudyDerived   = derivedCudy{
		clients:     make(map[string]bool),
		clientNames: make(map[string]string),
	}
)

func resetCudyDerived() {
	cudyDerivedMu.Lock()
	cudyDerived = derivedCudy{
		clients:     make(map[string]bool),
		clientNames: make(map[string]string),
	}
	cudyDerivedMu.Unlock()
}

// isPrivateMAC reports whether a MAC is locally administered (randomized).
func isPrivateMAC(mac string) bool {
	mac = strings.TrimSpace(mac)
	if len(mac) < 2 {
		return false
	}
	first := mac[:2]
	value, err := strconv.ParseUint(first, 16, 8)
	if err != nil {
		return false
	}
	return value&0x02 != 0
}

// clientDisplayName falls back to a readable label for randomized MACs that
// have no DHCP hostname.
func clientDisplayName(name, mac string) string {
	if name != "" {
		return name
	}
	if isPrivateMAC(mac) {
		return "Private MAC"
	}
	return ""
}

func upDown(v bool) string {
	if v {
		return "up"
	}
	return "down"
}

// deriveCudyEvents compares one retained state snapshot with the previous one
// and emits transitions. The first snapshot only seeds the baseline.
func deriveCudyEvents(area string, body map[string]interface{}) {
	cudyDerivedMu.Lock()
	defer cudyDerivedMu.Unlock()
	now := time.Now().Unix()
	bodyTS := cudyBodyTS(body)

	switch area {
	case "cellular":
		if connected, ok := body["connected"].(bool); ok {
			if cudyDerived.hasConnected && cudyDerived.connected != connected {
				emitCudyEvent(cudyEvent{
					"kind":      "connectivity",
					"ts":        float64(now),
					"state":     upDown(connected),
					"previous":  upDown(cudyDerived.connected),
					"public_ip": cudyEventString(cudyEvent(body), "public_ip"),
					"cell_id":   cudyEventString(cudyEvent(body), "cell_id"),
					"derived":   true,
				})
			}
			cudyDerived.connected = connected
			cudyDerived.hasConnected = true
		}

		// A sub-60s PDP re-attach leaves "connected" true on both polls but
		// resets the modem's connected timer.
		if connected, _ := body["connected"].(bool); connected {
			if sec, ok := numericInt64(body["connected_seconds"]); ok {
				if cudyDerived.hasConnectedSec && sec < cudyDerived.connectedSec {
					emitCudyEvent(cudyEvent{
						"kind":      "connectivity",
						"ts":        float64(now),
						"state":     "up",
						"previous":  "down",
						"reason":    "counter_reset",
						"public_ip": cudyEventString(cudyEvent(body), "public_ip"),
						"cell_id":   cudyEventString(cudyEvent(body), "cell_id"),
						"derived":   true,
					})
				}
				cudyDerived.connectedSec = sec
				cudyDerived.hasConnectedSec = true
			}
		}

		if ip := cudyEventString(cudyEvent(body), "public_ip"); ip != "" {
			if cudyDerived.publicIP != "" && ip != cudyDerived.publicIP {
				emitCudyEvent(cudyEvent{
					"kind":     "public_ip",
					"ts":       float64(now),
					"previous": cudyDerived.publicIP,
					"current":  ip,
					"derived":  true,
				})
			}
			cudyDerived.publicIP = ip
		}

		cellID := cudyEventString(cudyEvent(body), "cell_id")
		if cellID != "" {
			pcid, hasPCID := body["pcid"]
			band, hasBand := body["band"]
			if cudyDerived.cellID != "" && (cellID != cudyDerived.cellID || pcid != cudyDerived.pcid || band != cudyDerived.band) {
				emitCudyEvent(cudyEvent{
					"kind":             "cell_change",
					"ts":               float64(now),
					"cell_id":          cellID,
					"pcid":             pcid,
					"band":             band,
					"previous_cell_id": cudyDerived.cellID,
					"previous_pcid":    cudyDerived.pcid,
					"previous_band":    cudyDerived.band,
					"derived":          true,
				})
			}
			cudyDerived.cellID = cellID
			if hasPCID {
				cudyDerived.pcid = pcid
			}
			if hasBand {
				cudyDerived.band = band
			}
		}

		caCount, hasCA := body["ca_count"]
		sccCount, hasSCC := body["scc_count"]
		if hasCA {
			if cudyDerived.caCount != nil && caCount != cudyDerived.caCount {
				emitCudyEvent(cudyEvent{
					"kind":               "ca_change",
					"ts":                 float64(now),
					"ca_count":           caCount,
					"scc_count":          sccCount,
					"pcc":                body["pcc"],
					"scc_list":           body["scc_list"],
					"previous_ca_count":  cudyDerived.caCount,
					"previous_scc_count": cudyDerived.sccCount,
					"derived":            true,
				})
			}
			cudyDerived.caCount = caCount
			if hasSCC {
				cudyDerived.sccCount = sccCount
			}
		}
		seedCudyMeta(cellID, cudyEventString(cudyEvent(body), "public_ip"), bodyTS)

	case "clients":
		// A capped payload drops clients from the tail, so diffing it would
		// emit false leave/join events. Wait for a complete snapshot and
		// reseed; the collector's own event topic still covers transitions.
		if truncated, _ := body["truncated"].(bool); truncated {
			cudyDerived.clientsInit = false
			return
		}
		raw, ok := body["clients"].([]interface{})
		if !ok {
			return
		}
		current := make(map[string]bool)
		names := make(map[string]string)
		for _, item := range raw {
			m, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			mac, _ := m["mac"].(string)
			if mac == "" {
				continue
			}
			current[mac] = true
			name, _ := m["hostname"].(string)
			names[mac] = clientDisplayName(name, mac)
		}
		if !cudyDerived.clientsInit {
			cudyDerived.clients = current
			cudyDerived.clientNames = names
			cudyDerived.clientsInit = true
			return
		}
		for mac := range current {
			if !cudyDerived.clients[mac] {
				emitCudyEvent(cudyEvent{
					"kind":     "client_join",
					"ts":       float64(now),
					"mac":      mac,
					"hostname": names[mac],
					"derived":  true,
				})
			}
		}
		for mac := range cudyDerived.clients {
			if !current[mac] {
				name := cudyDerived.clientNames[mac]
				if name == "" {
					name = clientDisplayName("", mac)
				}
				emitCudyEvent(cudyEvent{
					"kind":     "client_leave",
					"ts":       float64(now),
					"mac":      mac,
					"hostname": name,
					"derived":  true,
				})
			}
		}
		cudyDerived.clients = current
		cudyDerived.clientNames = names
	}
}

const (
	// gcom/config/data renders usage in 0.01 GiB steps.
	cudyDriftQuantization = 0.01 * float64(1<<30)
	// Polling skew: telemetry is scraped every 60s, usage config every 300s.
	// Allow a generous 2 MiB/s of real traffic across that skew.
	cudyDriftRateTolerance = float64(2 * 1024 * 1024)
	cudyDriftDefaultSkew   = int64(300)
)

func cudyNumericTS(v interface{}) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	case string:
		i, _ := strconv.ParseInt(strings.TrimSpace(n), 10, 64)
		return i
	}
	return 0
}

// cudyDriftSummary compares the router's rounded total against telemetry. The
// comparison is only meaningful within the timestamp skew and quantization
// tolerance, which are reported so a real drift is still visible.
func cudyDriftSummary(usage, config map[string]interface{}) map[string]any {
	out := map[string]any{"available": false}
	telemetry, ok := usage["total_bytes"].(float64)
	if !ok {
		return out
	}
	router, ok := config["total_used_bytes"].(float64)
	if !ok {
		return out
	}
	delta := router - telemetry
	usageTS := cudyNumericTS(usage["ts"])
	configTS := cudyNumericTS(config["ts"])
	skew := cudyDriftDefaultSkew
	if usageTS > 0 && configTS > 0 {
		skew = usageTS - configTS
		if skew < 0 {
			skew = -skew
		}
	}
	tolerance := cudyDriftQuantization + float64(skew)*cudyDriftRateTolerance
	out["available"] = true
	out["router_total_bytes"] = router
	out["telemetry_total_bytes"] = telemetry
	out["delta_bytes"] = delta
	out["usage_ts"] = usageTS
	out["config_ts"] = configTS
	out["skew_seconds"] = skew
	out["tolerance_bytes"] = tolerance
	out["within_tolerance"] = math.Abs(delta) <= tolerance
	if telemetry != 0 {
		out["pct"] = delta / telemetry * 100
	}
	return out
}

func handleCudyUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	window, err := cudyWindowFromQuery(r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	days := 7.0
	if v := r.URL.Query().Get("days"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 && f <= 90 {
			days = f
		}
	}
	now := time.Now().Unix()
	start := now - int64(days*86400)

	cudyMu.RLock()
	usage := cudyAreas["usage"]
	config := cudyAreas["usage_config"]
	cudyMu.RUnlock()

	enforced := false
	if enabled, _ := config["monthly_stats_enabled"].(bool); enabled {
		if limit, _ := config["monthly_limit_bytes"].(float64); limit > 0 {
			enforced = true
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	selected, ok := requestCudyCycle(w, r, ctx)
	if !ok {
		return
	}
	var cycleStart int64
	cycleEnd := now
	closing := r.URL.Query().Has("until")
	if r.URL.Query().Has("since") {
		var err error
		cycleStart, err = strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
		if err != nil || cycleStart <= 0 || cycleStart > now {
			http.Error(w, "invalid since timestamp", http.StatusBadRequest)
			return
		}
	}
	if closing {
		var err error
		cycleEnd, err = strconv.ParseInt(r.URL.Query().Get("until"), 10, 64)
		if err != nil || cycleStart == 0 || cycleEnd <= cycleStart || cycleEnd > now {
			http.Error(w, "until must be after since", http.StatusBadRequest)
			return
		}
	}

	response := map[string]any{"ts": now}
	cache := cudyHistory()
	if selected != nil {
		details, measured, err := collectCudyCycleUsage(ctx, cache, *selected, now)
		if err != nil {
			http.Error(w, "usage history unavailable", http.StatusServiceUnavailable)
			return
		}
		response["cycle"] = measured
		response["burn"] = details.Burn
		response["selected_cycle"] = details
		response["forecast_status"] = details.ForecastStatus
	} else {
		if cycleStart > 0 {
			start = cycleStart
		}
		buckets, err := readCudyWAN(ctx, cache, start, cycleEnd, now)
		if err != nil {
			http.Error(w, "usage history unavailable", http.StatusServiceUnavailable)
			return
		}
		cycle := cudyActiveCycle{StartTS: start, NightWindow: window}
		if cycleStart > 0 {
			response["cycle"] = measureCudyLedger(buckets, cycle, start, cycleEnd, now, true)
		}
		if !closing {
			response["burn"] = measureCudyLedger(buckets, cycle, max(start, now-int64(days*86400)), now, now, false)
		}
	}
	if !closing {
		response["usage"] = usage
		response["config"] = config
		response["enforced"] = enforced
		response["drift"] = cudyDriftSummary(usage, config)
		buckets, err := readCudyWAN(ctx, cache, now-7200, now, now)
		if err != nil {
			http.Error(w, "usage history unavailable", http.StatusServiceUnavailable)
			return
		}
		diagnostics := loadCudyFirmwareUsage(ctx)
		diagnostics.Stalled = cudyFirmwareStalled(buckets, now)
		response["firmware_diagnostics"] = diagnostics
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// cudyConfigResponse is the dashboard-facing quota configuration. Redis values
// win; otherwise the router's own total limit/allowance is used.
type cudyActiveCycle struct {
	ID                  string          `json:"id"`
	StartTS             int64           `json:"start_ts"`
	EndTS               *int64          `json:"end_ts"`
	AllowanceBytes      int64           `json:"allowance_bytes"`
	Label               string          `json:"label"`
	Timezone            string          `json:"timezone"`
	ResetDay            int             `json:"reset_day,omitempty"`
	NightWindow         cudyNightWindow `json:"night_window"`
	ClosedBillableBytes *int64          `json:"closed_billable_bytes,omitempty"`
	ClosedNightBytes    *int64          `json:"closed_night_bytes,omitempty"`
	Notes               string          `json:"notes"`
	ClosedUsedBytes     *int64          `json:"closed_used_bytes,omitempty"`
	ClosedCoveragePct   *float64        `json:"closed_coverage_pct,omitempty"`
	ClosedAvgDailyBytes *float64        `json:"closed_avg_daily_bytes,omitempty"`
	ClosedSource        string          `json:"closed_source,omitempty"`
}

func loadActiveCudyCycle(ctx context.Context, store redisCudyStore) (*cudyActiveCycle, error) {
	doc, err := loadCudyLedger(ctx, store)
	return doc.active(), err
}

type cudyConfigResponse struct {
	ActiveCycle  *cudyActiveCycle `json:"active_cycle,omitempty"`
	PlanCapGB    float64          `json:"plan_cap_gb"`
	ResetDay     int              `json:"reset_day"`
	PlanCapBytes int64            `json:"plan_cap_bytes"`
	Source       string           `json:"source"`
	Configured   bool             `json:"configured"`
}

func cudyUsageConfigSnapshot() map[string]interface{} {
	cudyMu.RLock()
	defer cudyMu.RUnlock()
	return cudyAreas["usage_config"]
}

func parsePositiveFloat(s string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

func parseResetDay(v interface{}) (int, bool) {
	var s string
	switch n := v.(type) {
	case string:
		s = n
	case float64:
		s = strconv.FormatFloat(n, 'f', -1, 64)
	case int:
		s = strconv.Itoa(n)
	case int64:
		s = strconv.FormatInt(n, 10)
	default:
		return 0, false
	}
	day, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil || day < 1 || day > 31 {
		return 0, false
	}
	return day, true
}

// loadCudyConfigValues reads JSON overrides, falling back to HGETALL only
// when GET reports a legacy hash. PUT preserves these values during migration.
func loadCudyConfigValues(ctx context.Context, store redisCudyStore) (map[string]interface{}, error) {
	raw, err := store.Get(ctx, cudyConfigKey).Bytes()
	if err == redis.Nil {
		return make(map[string]interface{}), nil
	}
	if err != nil {
		if !strings.HasPrefix(err.Error(), "WRONGTYPE ") {
			return nil, err
		}
		legacy, err := store.HGetAll(ctx, cudyConfigKey).Result()
		if err != nil {
			return nil, err
		}
		values := make(map[string]interface{}, len(legacy))
		for key, value := range legacy {
			values[key] = value
		}
		return values, nil
	}
	var values map[string]interface{}
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, err
	}
	if values == nil {
		values = make(map[string]interface{})
	}
	return values, nil
}

func loadCudyConfig(ctx context.Context, store redisCudyStore, usageConfig map[string]interface{}) cudyConfigResponse {
	resp := cudyConfigResponse{ResetDay: 1, Source: "default"}
	redisCap := false
	redisDay := false
	if store != nil {
		if vals, err := loadCudyConfigValues(ctx, store); err == nil {
			if gb, ok := parsePositiveFloat(fmt.Sprint(vals["plan_cap_gb"])); ok {
				resp.PlanCapGB = gb
				resp.Source = "redis"
				resp.Configured = true
				redisCap = true
			}
			if day, ok := parseResetDay(vals["reset_day"]); ok {
				resp.ResetDay = day
				redisDay = true
				if resp.Source == "default" {
					resp.Source = "redis"
				}
			}
		}
	}
	if !redisCap {
		// Router-configured total limit, then total allowance.
		for _, key := range []string{"total_limit_bytes", "total_allowance_bytes"} {
			if bytes, ok := usageConfig[key].(float64); ok && bytes > 0 {
				resp.PlanCapGB = bytes / float64(1<<30)
				resp.PlanCapBytes = int64(bytes)
				resp.Source = "router"
				resp.Configured = true
				break
			}
		}
	}
	if !redisDay {
		if day, ok := parseResetDay(usageConfig["start_date"]); ok {
			resp.ResetDay = day
			if resp.Source == "default" {
				resp.Source = "router"
			}
		}
	}
	if resp.PlanCapBytes == 0 && resp.PlanCapGB > 0 {
		resp.PlanCapBytes = int64(resp.PlanCapGB * float64(1<<30))
	}
	return resp
}

func configForCycle(cycle *cudyActiveCycle) cudyConfigResponse {
	day := cycle.ResetDay
	if day == 0 {
		day = time.Unix(cycle.StartTS, 0).In(cudyCycleLocation(*cycle)).Day()
	}
	return cudyConfigResponse{
		ActiveCycle: cycle, PlanCapBytes: cycle.AllowanceBytes, PlanCapGB: float64(cycle.AllowanceBytes) / (1 << 30),
		ResetDay: day, Source: "pi-mix", Configured: true,
	}
}

func handleCudyConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		store := cudyStore()
		cycle, err := loadActiveCudyCycle(ctx, store)
		if err != nil {
			http.Error(w, "billing cycle unavailable", http.StatusServiceUnavailable)
			return
		}
		var cfg cudyConfigResponse
		if cycle != nil {
			cfg = configForCycle(cycle)
		} else {
			cfg = loadCudyConfig(ctx, store, cudyUsageConfigSnapshot())
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(cfg)
	case http.MethodPut:
		handlePutCudyConfig(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func handlePutCudyConfig(w http.ResponseWriter, r *http.Request) {
	store := cudyStore()
	if store == nil {
		http.Error(w, "config storage is unavailable", http.StatusServiceUnavailable)
		return
	}
	var body struct {
		PlanCapGB *float64 `json:"plan_cap_gb"`
		ResetDay  *int     `json:"reset_day"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	if body.PlanCapGB == nil && body.ResetDay == nil {
		http.Error(w, "no fields to update", http.StatusBadRequest)
		return
	}
	if body.PlanCapGB != nil {
		gb := *body.PlanCapGB
		if gb < 0 || math.IsNaN(gb) || math.IsInf(gb, 0) || gb > 1e6 {
			http.Error(w, "plan_cap_gb out of range", http.StatusBadRequest)
			return
		}
	}
	if body.ResetDay != nil && (*body.ResetDay < 1 || *body.ResetDay > 31) {
		http.Error(w, "reset_day out of range", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	cycle, err := loadActiveCudyCycle(ctx, store)
	if err != nil {
		http.Error(w, "billing cycle unavailable", http.StatusServiceUnavailable)
		return
	}
	if cycle != nil {
		raw, _ := json.Marshal(body)
		resp, err := ingestorRequest(r, "/internal/cudy/config", strings.NewReader(string(raw)))
		if err != nil {
			log.Printf("update Cudy cycle config: %v", err)
			http.Error(w, "cycle storage is unavailable", http.StatusServiceUnavailable)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			if resp.StatusCode != http.StatusOK {
				w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
				w.WriteHeader(resp.StatusCode)
				io.Copy(w, resp.Body)
				return
			}
			var saved cudyActiveCycle
			if err := json.NewDecoder(resp.Body).Decode(&saved); err != nil || saved.ID == "" {
				http.Error(w, "cycle configuration unavailable", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(configForCycle(&saved))
			return
		}
	}
	values, err := loadCudyConfigValues(ctx, store)
	if err != nil {
		log.Printf("cudy config load failed: %v", err)
		http.Error(w, "config storage is unavailable", http.StatusServiceUnavailable)
		return
	}
	if body.PlanCapGB != nil {
		// Zero clears the override so the router default applies again.
		values["plan_cap_gb"] = *body.PlanCapGB
	}
	if body.ResetDay != nil {
		values["reset_day"] = *body.ResetDay
	}
	raw, err := json.Marshal(values)
	if err != nil {
		log.Printf("cudy config encode failed: %v", err)
		http.Error(w, "config storage is unavailable", http.StatusServiceUnavailable)
		return
	}
	if err := store.Set(ctx, cudyConfigKey, raw, 0).Err(); err != nil {
		log.Printf("cudy config save failed: %v", err)
		http.Error(w, "config storage is unavailable", http.StatusServiceUnavailable)
		return
	}
	cfg := loadCudyConfig(ctx, store, cudyUsageConfigSnapshot())
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(cfg)
}

const cudyDeviceHour = int64(3600)

var cudyBillingLocation = func() *time.Location {
	name := os.Getenv("CUDY_BILLING_TZ")
	if name == "" {
		name = "Africa/Tripoli"
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		log.Printf("invalid CUDY_BILLING_TZ %q: %v", name, err)
		return time.UTC
	}
	return loc
}()

type cudyDeviceBucket struct {
	BucketTS int64           `json:"bucket_ts"`
	Devices  []cudyDeviceRow `json:"devices"`
}

type cudyDeviceRow struct {
	MAC             string `json:"mac"`
	Hostname        string `json:"hostname"`
	ConnType        string `json:"conn_type"`
	ReconciledBytes int64  `json:"reconciled_bytes"`
}

type cudyDeviceUsage struct {
	MAC                       string              `json:"mac"`
	Hostname                  string              `json:"hostname"`
	IP                        string              `json:"ip"`
	ConnType                  string              `json:"conn_type"`
	Online                    bool                `json:"online"`
	BillableBytes             int64               `json:"billable_bytes"`
	NightBytes                int64               `json:"night_bytes"`
	TotalWANBytes             int64               `json:"total_wan_bytes"`
	BurnBytesDay              *float64            `json:"burn_bytes_day"`
	BillableBurnBytesDay      *float64            `json:"billable_burn_bytes_day"`
	NightBurnBytesDay         *float64            `json:"night_burn_bytes_day"`
	CycleBytes                int64               `json:"cycle_bytes"`
	CycleGB                   float64             `json:"cycle_gb"`
	TodayBytes                int64               `json:"today_bytes"`
	TodayGB                   float64             `json:"today_gb"`
	BurnRateGBDay             *float64            `json:"burn_rate_gb_day"`
	RecentMBPerHour           map[string]*float64 `json:"recent_mb_per_hour"`
	WANSharePct               float64             `json:"wan_share_pct"`
	burnBytes, nightBurnBytes int64
	recent1, recent3          int64

	discountedBurnBytes int64
}

type cudyDeviceUsageResponse struct {
	CycleID              string            `json:"cycle_id,omitempty"`
	End                  int64             `json:"end"`
	WindowStart          int64             `json:"window_start"`
	ForecastStatus       string            `json:"forecast_status"`
	UsedBytes            *int64            `json:"used_bytes"`
	AllowanceBytes       int64             `json:"allowance_bytes,omitempty"`
	CoveragePct          float64           `json:"coverage_pct"`
	Since                int64             `json:"since"`
	TodaySince           int64             `json:"today_since"`
	BurnDays             int               `json:"burn_days"`
	CycleHours           int               `json:"cycle_hours"`
	TodayHours           int               `json:"today_hours"`
	BurnHours            int               `json:"burn_hours"`
	LatestBucketTS       int64             `json:"latest_bucket_ts"`
	TotalReconciledBytes int64             `json:"total_reconciled_bytes"`
	BillableBytes        int64             `json:"billable_bytes"`
	NightBytes           int64             `json:"night_bytes"`
	WANBytes             int64             `json:"wan_bytes"`
	Devices              []cudyDeviceUsage `json:"devices"`
}

func cudyCycleStart(now time.Time, day int) time.Time {
	inMonth := func(month time.Month) time.Time {
		lastDay := time.Date(now.Year(), month+1, 0, 0, 0, 0, 0, now.Location()).Day()
		return time.Date(now.Year(), month, min(day, lastDay), 0, 0, 0, 0, now.Location())
	}
	start := inMonth(now.Month())
	if start.After(now) {
		return inMonth(now.Month() - 1)
	}
	return start
}

func summarizeCudyDeviceUsage(members []string, buckets []cudyWANHour, clients map[string]interface{}, now time.Time, cycle cudyActiveCycle, days int) cudyDeviceUsageResponse {
	since, end := cycle.StartTS, cudyUsageEnd(cycle, now.Unix())
	var today int64
	if cycle.EndTS == nil {
		today = max(since, cudyDayStart(now.Unix(), now.Location()).Unix())
	}
	burnStart := cudyBurnStart(since, end, days)
	resp := cudyDeviceUsageResponse{CycleID: cycle.ID, Since: since, End: end, WindowStart: burnStart,
		AllowanceBytes: cycle.AllowanceBytes, TodaySince: today, BurnDays: days, Devices: []cudyDeviceUsage{}}

	devices := make(map[string]*cudyDeviceUsage)
	deviceFor := func(mac string) *cudyDeviceUsage {
		device := devices[mac]
		if device == nil {
			device = &cudyDeviceUsage{MAC: mac}
			devices[mac] = device
		}
		return device
	}

	attribution := make(map[int64][]cudyDeviceRow, len(members))
	for _, member := range members {
		var b cudyDeviceBucket
		if err := json.Unmarshal([]byte(member), &b); err == nil {
			attribution[b.BucketTS] = b.Devices
		}
	}
	schedule, _ := cycle.NightWindow.schedule()
	schedule.location = cudyCycleLocation(cycle)
	var burnCovered, recentCovered1, recentCovered3 int64
	for _, bucket := range buckets {
		ts := bucket.Hour
		whole := bucket.slice(ts, ts+cudyDeviceHour, now.Unix(), schedule)
		window := bucket.slice(since, end, now.Unix(), schedule)
		burn := bucket.slice(burnStart, end, now.Unix(), schedule)
		recent1 := bucket.slice(end-cudyDeviceHour, end, now.Unix(), schedule)
		recent3 := bucket.slice(end-3*cudyDeviceHour, end, now.Unix(), schedule)
		var todays int64
		if today != 0 {
			todays = bucket.slice(today, end, now.Unix(), schedule).Total
		}
		resp.LatestBucketTS = ts
		resp.WANBytes += window.Total
		resp.NightBytes += window.Night
		resp.BillableBytes += window.Total - window.Discounted
		rows := attribution[ts]
		if len(rows) > 0 {
			resp.CycleHours++
			if today != 0 && ts+cudyDeviceHour > today {
				resp.TodayHours++
			}
			if ts+cudyDeviceHour > burnStart {
				resp.BurnHours++
			}
		}
		burnCovered += burn.Covered
		recentCovered1 += recent1.Covered
		recentCovered3 += recent3.Covered

		// Old device buckets were reconciled against earlier WAN estimates.
		// Keep their attributed bytes where possible and assign any additional
		// canonical WAN traffic to the unattributed row.
		var attributed int64
		for _, row := range rows {
			if row.MAC != "UNATTRIBUTED" {
				attributed += max(0, row.ReconciledBytes)
			}
		}
		denominator := max(1, whole.Total, attributed)
		var through int64
		for _, row := range rows {
			if row.MAC == "UNATTRIBUTED" || row.ReconciledBytes <= 0 {
				continue
			}
			device := deviceFor(row.MAC)
			if row.Hostname != "" {
				device.Hostname = row.Hostname
			}
			if row.ConnType != "" {
				device.ConnType = row.ConnType
			}
			addCudyDeviceAmounts(device, through, through+row.ReconciledBytes, denominator, window, burn, todays, recent1.Total, recent3.Total)
			through += row.ReconciledBytes
		}
		if through < denominator && window.Total > 0 {
			addCudyDeviceAmounts(deviceFor("UNATTRIBUTED"), through, denominator, denominator, window, burn, todays, recent1.Total, recent3.Total)
		}
	}

	if live, ok := clientSampleFromState(clients); ok {
		fresh := now.Unix()-live.TS <= 180
		for _, row := range live.Clients {
			raw, _ := row["mac"].(string)
			mac, err := net.ParseMAC(strings.TrimSpace(raw))
			if err != nil || len(mac) != 6 {
				continue
			}
			device := deviceFor(strings.ToUpper(mac.String()))
			device.IP, _ = row["ip"].(string)
			online, known := row["online"].(bool)
			device.Online = fresh && (!known || online)
			if value, _ := row["hostname"].(string); value != "" {
				device.Hostname = value
			}
			if value, _ := row["conn_type"].(string); value != "" {
				device.ConnType = value
			}
		}
	}
	cycleUsage, _ := summarizeCudyCycle(cycle, buckets, now.Unix())
	resp.UsedBytes, resp.CoveragePct, resp.ForecastStatus = cycleUsage.BillableBytes, cycleUsage.CoveragePct, cycleUsage.ForecastStatus
	recentRate := func(bytes, seconds int64) *float64 {
		if seconds <= 0 {
			return nil
		}
		return new(float64(bytes) * 3600 / float64(seconds) / (1 << 20))
	}
	for _, device := range devices {
		device.TotalWANBytes = device.CycleBytes
		device.CycleGB = float64(device.CycleBytes) / (1 << 30)
		device.TodayGB = float64(device.TodayBytes) / (1 << 30)
		device.BurnBytesDay = cudyDailyPace(device.burnBytes, burnCovered)
		device.BillableBurnBytesDay = cudyDailyPace(device.burnBytes-device.discountedBurnBytes, burnCovered)
		device.NightBurnBytesDay = cudyDailyPace(device.nightBurnBytes, burnCovered)
		if device.BurnBytesDay != nil {
			device.BurnRateGBDay = new(*device.BurnBytesDay / (1 << 30))
		}
		device.RecentMBPerHour = map[string]*float64{
			"last_1h": recentRate(device.recent1, recentCovered1),
			"last_3h": recentRate(device.recent3, recentCovered3),
		}
		if resp.WANBytes > 0 {
			device.WANSharePct = float64(device.CycleBytes) * 100 / float64(resp.WANBytes)
		}
		resp.TotalReconciledBytes += device.CycleBytes
		resp.Devices = append(resp.Devices, *device)
	}
	sort.Slice(resp.Devices, func(i, j int) bool {
		a, b := resp.Devices[i], resp.Devices[j]
		if a.CycleBytes != b.CycleBytes {
			return a.CycleBytes > b.CycleBytes
		}
		return a.MAC < b.MAC
	})
	return resp
}

func addCudyDeviceAmounts(device *cudyDeviceUsage, from, to, all int64, window, burn cudyWANAmounts, today, recent1, recent3 int64) {
	part := func(bytes int64) int64 {
		return cudyPortion(bytes, to, all) - cudyPortion(bytes, from, all)
	}
	// Allocate daytime, charged night and discounted night bytes independently.
	charged := part(window.Total-window.Night) + part(window.Night-window.Discounted)
	free := part(window.Discounted)
	device.CycleBytes += charged + free
	device.BillableBytes += charged
	device.NightBytes += part(window.Night-window.Discounted) + free
	device.TodayBytes += part(today)
	burnFree := part(burn.Discounted)
	device.burnBytes += part(burn.Total-burn.Night) + part(burn.Night-burn.Discounted) + burnFree
	device.nightBurnBytes += part(burn.Night-burn.Discounted) + burnFree
	device.discountedBurnBytes += burnFree
	device.recent1 += part(recent1)
	device.recent3 += part(recent3)
}

func loadCudyDeviceUsage(ctx context.Context, cache cudyHistoryReader, cycle cudyActiveCycle, now time.Time, days int, buckets []cudyWANHour) (cudyDeviceUsageResponse, error) {
	var members []string
	if len(buckets) > 0 {
		var err error
		members, err = cache.ZRangeByScore(ctx, cudyDeviceUsageKey, &redis.ZRangeBy{
			Min: strconv.FormatInt(buckets[0].Hour, 10), Max: strconv.FormatInt(buckets[len(buckets)-1].Hour, 10),
		}).Result()
		if err != nil {
			return cudyDeviceUsageResponse{}, err
		}
	}
	var clients map[string]interface{}
	if cycle.EndTS == nil {
		cudyMu.RLock()
		clients = cudyAreas["clients"]
		cudyMu.RUnlock()
	}
	return summarizeCudyDeviceUsage(members, buckets, clients, now.In(cudyCycleLocation(cycle)), cycle, days), nil
}

func collectCudyDeviceUsage(ctx context.Context, cache cudyHistoryReader, cycle cudyActiveCycle, now time.Time, days int) (cudyDeviceUsageResponse, error) {
	buckets, err := readCudyWAN(ctx, cache, cycle.StartTS, cudyUsageEnd(cycle, now.Unix()), now.Unix())
	if err != nil {
		return cudyDeviceUsageResponse{}, err
	}
	return loadCudyDeviceUsage(ctx, cache, cycle, now, days, buckets)
}

func handleCudyDeviceUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	now := time.Now().In(cudyBillingLocation)
	days := cudyBurnDays
	if value := r.URL.Query().Get("days"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > 90 {
			http.Error(w, "days must be between 1 and 90", http.StatusBadRequest)
			return
		}
		days = n
	}
	var since int64
	if r.URL.Query().Has("since") {
		ts, err := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
		if err != nil || ts <= 0 || ts > now.Unix() {
			http.Error(w, "invalid since timestamp", http.StatusBadRequest)
			return
		}
		since = ts
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	selected, ok := requestCudyCycle(w, r, ctx)
	if !ok {
		return
	}
	if selected == nil {
		if r.URL.Query().Has("until") {
			http.Error(w, "until is unsupported for device usage; use cycle_id", http.StatusBadRequest)
			return
		}
		cfg := loadCudyConfig(ctx, cudyStore(), cudyUsageConfigSnapshot())
		if since == 0 {
			since = cudyCycleStart(now, cfg.ResetDay).Unix()
		}
		selected = &cudyActiveCycle{StartTS: since, AllowanceBytes: cfg.PlanCapBytes}
	} else {
		days = cudyBurnDays
	}

	out, err := collectCudyDeviceUsage(ctx, cudyHistory(), *selected, now, days)
	if err != nil {
		log.Printf("cudy device usage read: %v", err)
		http.Error(w, "device usage history unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
