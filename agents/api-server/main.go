package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/redis/go-redis/v9"
)

var (
	mqttBroker   = env("MQTT_BROKER", "tcp://mosquitto.iot.svc.cluster.local:1883")
	mqttTopic    = env("MQTT_TOPIC", "pi/#")
	port         = env("PORT", "8080")
	backend      = &http.Client{Timeout: 8 * time.Second}
	liveClient   mqtt.Client
	historyCache *redis.Client
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// Global state cache (Device Twin)
var (
	stateMu sync.RWMutex
	state   = make(map[string]map[string]interface{})
)

// cudyState holds the latest retained cudy/state/<area> snapshot. The
// collector publishes these for the dashboard; the ingestor stores the
// historical scalar series from cudy/telemetry/# instead.
var (
	cudyMu    sync.RWMutex
	cudyAreas = make(map[string]map[string]interface{})
)

// cudyStateAreas limits what the API forwards to the dashboard. ARP and the
// routing table are included so static-IP devices and failover state are
// visible without a separate endpoint.
var cudyStateAreas = map[string]bool{
	"cellular": true, "usage": true, "usage_config": true,
	"interfaces": true, "clients": true,
	"mesh": true, "mesh_nodes": true,
	"wan": true, "lan": true, "wireless": true, "system": true,
	"arp": true, "routes": true,
}

// cudySensitiveFields are never exposed over /api/state or SSE.
var cudySensitiveFields = []string{"imsi", "imei", "iccid"}

// Cudy event timeline and per-client history. Events are non-retained MQTT
// messages, so the API persists them in Redis (the ACL already permits the
// ZSET commands used by the messages store) and keeps a small in-memory ring
// of client snapshots for the dashboard's top-talkers chart.
const (
	cudyEventsKey       = "pi-mix:cudy:events"
	cudyEventsRetention = int64(90 * 24 * 3600)
	cudyClientWindow    = int64(24 * 3600)
	cudyClientMax       = 1440 // 24h at one sample per minute
)

var cudyClientRing = newClientHistory(cudyClientMax)

type clientSample struct {
	TS      int64                    `json:"ts"`
	Clients []map[string]interface{} `json:"clients"`
}

type clientHistory struct {
	mu      sync.Mutex
	max     int
	samples []clientSample
}

func newClientHistory(max int) *clientHistory {
	return &clientHistory{max: max}
}

func (h *clientHistory) add(sample clientSample) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n := len(h.samples); n > 0 && h.samples[n-1].TS == sample.TS {
		h.samples[n-1] = sample
		return
	}
	h.samples = append(h.samples, sample)
	if len(h.samples) > h.max {
		h.samples = h.samples[len(h.samples)-h.max:]
	}
}

func (h *clientHistory) since(since int64) []clientSample {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]clientSample, 0, len(h.samples))
	for _, s := range h.samples {
		if s.TS >= since {
			out = append(out, s)
		}
	}
	return out
}

// SSE Clients for live streaming
var (
	clientsMu sync.Mutex
	clients   = make(map[chan string]bool)
)

func main() {
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		historyCache = redis.NewClient(&redis.Options{Addr: addr, Username: os.Getenv("REDIS_USERNAME"), Password: os.Getenv("REDIS_PASSWORD"), Protocol: 2, DialTimeout: 1000 * time.Millisecond, ReadTimeout: 2000 * time.Millisecond, WriteTimeout: 1000 * time.Millisecond, PoolTimeout: 300 * time.Millisecond, MaxRetries: 1, PoolSize: 4, ContextTimeoutEnabled: true, DisableIdentity: true})
		defer historyCache.Close()
	}
	// Hydrate the durable Cudy state (cell/IP/reconnect timers, client history)
	// before serving so a restart does not reset link timers or client joins.
	if historyCache != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		hydrateCudyState(ctx, historyCache)
		hydrateCudyClientHistory(ctx, historyCache)
		cancel()
	}
	go cudyPendingLeavesLoop()
	// Connect to MQTT purely to listen for live data
	opts := mqtt.NewClientOptions().AddBroker(mqttBroker).SetClientID(env("MQTT_CLIENT_ID", "pi-mix-api"))
	opts.SetConnectRetry(true).SetConnectTimeout(5 * time.Second).SetConnectRetryInterval(3 * time.Second)
	opts.SetUsername(os.Getenv("MQTT_USERNAME")).SetPassword(os.Getenv("MQTT_PASSWORD"))
	opts.OnConnect = func(c mqtt.Client) {
		log.Printf("Connected to MQTT broker: %s", mqttBroker)
		filters := map[string]byte{}
		for _, topic := range strings.Split(mqttTopic, ",") {
			if topic = strings.TrimSpace(topic); topic != "" {
				filters[topic] = 0
			}
		}
		for _, topic := range strings.Split(env("CUDY_STATE_TOPIC", "cudy/state/#"), ",") {
			if topic = strings.TrimSpace(topic); topic != "" {
				filters[topic] = 0
			}
		}
		// Events are non-retained and the collector publishes them at QoS 1;
		// subscribe at QoS 1 so a brief reconnect does not drop transitions.
		for _, topic := range strings.Split(env("CUDY_EVENT_TOPIC", "cudy/events/#"), ",") {
			if topic = strings.TrimSpace(topic); topic != "" {
				filters[topic] = 1
			}
		}
		if token := c.SubscribeMultiple(filters, handleMessage); token.Wait() && token.Error() != nil {
			log.Printf("Failed to subscribe: %v", token.Error())
		}
	}
	liveClient = mqtt.NewClient(opts)
	liveClient.Connect()

	// HTTP Routes
	http.HandleFunc("/api/state", handleState)
	http.HandleFunc("/api/stream", handleStream)
	http.HandleFunc("/api/history", handleHistory)
	http.HandleFunc("/api/status", handleStatus)
	http.HandleFunc("/api/messages", handleMessages)
	http.HandleFunc("/api/cudy/events", handleCudyEvents)
	http.HandleFunc("/api/cudy/clients/history", handleCudyClientsHistory)
	http.HandleFunc("/api/cudy/usage", handleCudyUsage)
	http.HandleFunc("/api/cudy/cycles", handleCudyCycles)
	http.HandleFunc("/api/cudy/cycles/{id}", handleCudyCycleEdit)
	http.HandleFunc("GET /api/internal/rollup-health", handleRollupHealth)
	http.HandleFunc("/api/cudy/router", handleCudyRouter)
	http.HandleFunc("/api/cudy/devices/usage", handleCudyDeviceUsage)
	http.HandleFunc("/api/cudy/config", handleCudyConfig)
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	http.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !liveClient.IsConnected() {
			http.Error(w, "mqtt unavailable", 503)
			return
		}
		w.Write([]byte("ok\n"))
	})

	handler := corsMiddleware(http.DefaultServeMux)

	log.Printf("API Server listening on :%s", port)
	server := &http.Server{Addr: ":" + port, Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 8192}
	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}

func handleMessage(client mqtt.Client, msg mqtt.Message) {
	if len(msg.Payload()) > 4096 {
		return
	}
	if strings.HasPrefix(msg.Topic(), "cudy/state/") {
		handleCudyState(msg.Topic(), msg.Payload())
		return
	}
	if strings.HasPrefix(msg.Topic(), "cudy/events/") {
		handleCudyEvent(msg.Topic(), msg.Payload())
		return
	}
	var payload map[string]interface{}
	if err := json.Unmarshal(msg.Payload(), &payload); err != nil {
		return
	}

	sensorName := "unknown"
	if s, ok := payload["sensor"].(string); ok {
		sensorName = s
	} else {
		parts := strings.Split(msg.Topic(), "/")
		if len(parts) > 1 {
			sensorName = parts[1]
		}
	}

	if sensorName != "dht11" && sensorName != "ldr" && sensorName != "scale" && sensorName != "ir" {
		return
	}
	// 1. Update the local memory cache
	stateMu.Lock()
	state[sensorName] = payload
	stateMu.Unlock()

	// 2. Broadcast to all connected web dashboards instantly
	broadcast(map[string]interface{}{
		"sensor": sensorName,
		"data":   payload,
	})
}

// broadcast sends one JSON event to every connected dashboard.
func broadcast(event map[string]interface{}) {
	data, err := json.Marshal(event)
	if err != nil {
		return
	}
	clientsMu.Lock()
	defer clientsMu.Unlock()
	for ch := range clients {
		select {
		case ch <- string(data):
		default:
		}
	}
}

// handleCudyState caches and forwards one retained cudy/state/<area> snapshot.
func handleCudyState(topic string, payload []byte) {
	area := strings.TrimPrefix(topic, "cudy/state/")
	if area == "" || strings.Contains(area, "/") || !cudyStateAreas[area] {
		return
	}
	var body map[string]interface{}
	if err := json.Unmarshal(payload, &body); err != nil {
		return
	}
	for _, field := range cudySensitiveFields {
		delete(body, field)
	}
	cudyMu.Lock()
	if area == "interfaces" {
		cudyPreviousInterfaces = cudyAreas[area]
	}
	cudyAreas[area] = body
	cudyMu.Unlock()
	if area == "cellular" || area == "wan" || area == "interfaces" {
		mirrorCudyRouter()
	}
	if area == "usage" {
		mirrorCudyFirmwareUsage(body)
	}
	if area == "clients" {
		if sample, ok := clientSampleFromState(body); ok {
			cudyClientRing.add(sample)
			persistCudyClientSample(sample)
		}
	}
	deriveCudyEvents(area, body)
	broadcast(map[string]interface{}{
		"sensor": "cudy",
		"data":   map[string]interface{}{"area": area, "state": body},
	})
}

// Returns the last known state of all sensors immediately (solves cold-start)
func handleState(w http.ResponseWriter, r *http.Request) {
	stateMu.RLock()
	snapshot := make(map[string]interface{}, len(state)+1)
	for name, payload := range state {
		snapshot[name] = payload
	}
	stateMu.RUnlock()

	cudyMu.RLock()
	if len(cudyAreas) > 0 {
		cudy := make(map[string]map[string]interface{}, len(cudyAreas))
		for area, payload := range cudyAreas {
			cudy[area] = payload
		}
		snapshot["cudy"] = cudy
	}
	cudyMu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snapshot)
}

// Server-Sent Events (SSE) stream for live updates
func handleStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan string, 10)
	clientsMu.Lock()
	if len(clients) >= 64 {
		clientsMu.Unlock()
		http.Error(w, "too many streams", 503)
		return
	}
	clients[ch] = true
	clientsMu.Unlock()
	rc := http.NewResponseController(w)
	rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprint(w, ": connected\n\n")
	rc.Flush()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	defer func() {
		clientsMu.Lock()
		delete(clients, ch)
		clientsMu.Unlock()
		close(ch)
	}()

	for {
		select {
		case msg := <-ch:
			rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, err := fmt.Fprintf(w, "data: %s\n\n", msg); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		case <-heartbeat.C:
			rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

// History is served entirely from Redis, which is the primary history store
// (RAM only, no disk writes). The ingestor maintains three resolutions:
//
//	raw   individual samples,    retained 6h
//	15m   per-bucket aggregates, retained 30d
//	1h    per-hour aggregates,   retained 90d
//
// The API picks the finest resolution that covers the request width and falls
// back to a coarser one on a freshly-rebuilt Redis. PostgreSQL is never read:
// it stores the same aggregates only for durable, cold-boot backfill.
func handleHistory(w http.ResponseWriter, r *http.Request) {
	startN, endN, metric, err := parseHistoryArgs(r)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	sensor, metricName, ok := metricToSensor(metric)
	if !ok {
		http.Error(w, "invalid query", 400)
		return
	}
	aggMode := r.URL.Query().Get("agg")
	if aggMode == "" {
		aggMode = "avg"
	}
	switch aggMode {
	case "avg", "last", "max", "min":
	default:
		http.Error(w, "invalid agg", 400)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	pts, source, err := resolveHistoryMode(ctx, historyCache, metricName, startN, endN, aggMode)
	if err != nil {
		http.Error(w, "History storage is unavailable", 503)
		return
	}
	complete := len(pts) > 0 && pts[0].ts <= startN+historyCoverTol && pts[len(pts)-1].ts >= endN-historyTailTol
	if len(pts) == 0 {
		source = "redis"
	}
	writeHistory(w, metric, sensor, decimate(pts), source, complete)
}

const (
	historyCoverTol   = 60          // seconds; pamper sub-minute range starts
	historyTailTol    = 2 * 60 * 60 // seconds; newest closed bucket trails now
	maxHistoryPoints  = 3000
	rawRetentionSecs  = 6 * 3600
	d15mRetentionSecs = 30 * 24 * 3600
)

type point struct {
	ts  int64
	val float64
}

// pickSeries selects the finest resolution that can cover the whole window.
func pickSeries(widthSec int64) string {
	switch {
	case widthSec <= rawRetentionSecs:
		return "raw"
	case widthSec <= d15mRetentionSecs:
		return "15m"
	default:
		return "1h"
	}
}

func seriesKey(series, metricName string) string { return "pi-mix:" + series + ":sensor_" + metricName }

// resolveHistory queries the chosen resolution first, falling back to coarser
// ones when a fresh Redis has not yet backfilled that resolution.
func resolveHistory(ctx context.Context, rdb *redis.Client, metricName string, startN, endN int64) (pts []point, source string, err error) {
	return resolveHistoryMode(ctx, rdb, metricName, startN, endN, "avg")
}

// resolveHistoryMode is resolveHistory with an explicit bucket aggregation.
// Counter series use "last" so the dashboard can derive a rate from deltas;
// gauges use the default average.
func resolveHistoryMode(ctx context.Context, rdb *redis.Client, metricName string, startN, endN int64, mode string) (pts []point, source string, err error) {
	if rdb == nil {
		return nil, "", fmt.Errorf("redis unavailable")
	}
	chosen := pickSeries(endN - startN)
	order := []string{chosen}
	for _, s := range []string{"1h", "15m", "raw"} {
		if s != chosen && (s != "raw" || endN-startN <= rawRetentionSecs) {
			order = append(order, s)
		}
	}
	var queryErr error
	for _, series := range order {
		p, qerr := seriesPointsMode(ctx, rdb, series, metricName, startN, endN, mode)
		if qerr != nil {
			log.Printf("history: redis %s: %v", series, qerr)
			queryErr = fmt.Errorf("redis %s history: %w", series, qerr)
			continue
		}
		if len(p) == 0 {
			continue
		}
		return p, series, nil
	}
	return nil, "", queryErr
}

func seriesPoints(ctx context.Context, rdb *redis.Client, series, metricName string, startN, endN int64) ([]point, error) {
	return seriesPointsMode(ctx, rdb, series, metricName, startN, endN, "avg")
}

func seriesPointsMode(ctx context.Context, rdb cudyHistoryReader, series, metricName string, startN, endN int64, mode string) ([]point, error) {
	rangeSpec := &redis.ZRangeBy{Min: strconv.FormatInt(startN, 10), Max: strconv.FormatInt(endN, 10)}
	key := seriesKey(series, metricName)
	if series == "raw" {
		members, err := rdb.ZRangeByScore(ctx, key, rangeSpec).Result()
		return parseRedisMembers(members), err
	}
	items, err := rdb.ZRangeByScoreWithScores(ctx, key, rangeSpec).Result()
	return parseAggMembersMode(items, mode), err
}

// agg mirrors the member JSON written by the ingestor into the 15m/1h ZSETs.
type agg struct {
	C  int64   `json:"c"`
	S  float64 `json:"s"`
	Mn float64 `json:"mn"`
	Mx float64 `json:"mx"`
	L  float64 `json:"l"`
	Lt int64   `json:"lt"`
}

func parseAggMembers(items []redis.Z) []point {
	return parseAggMembersMode(items, "avg")
}

func parseAggMembersMode(items []redis.Z, mode string) []point {
	pts := make([]point, 0, len(items))
	for _, z := range items {
		member, _ := z.Member.(string)
		var a agg
		if err := json.Unmarshal([]byte(member), &a); err != nil || a.C <= 0 {
			continue
		}
		val := a.S / float64(a.C)
		ts := int64(z.Score)
		switch mode {
		case "last":
			val = a.L
			// A bucket's score is its start boundary. "last" returns the
			// newest sample, so use that sample's exact timestamp when the
			// ingestor recorded one (lt); otherwise fall back to the bucket.
			if a.Lt > 0 {
				ts = a.Lt
			}
		case "max":
			val = a.Mx
		case "min":
			val = a.Mn
		}
		if math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		pts = append(pts, point{ts: ts, val: val})
	}
	sort.SliceStable(pts, func(i, j int) bool { return pts[i].ts < pts[j].ts })
	return pts
}

func parseHistoryArgs(r *http.Request) (startN, endN int64, metric string, err error) {
	query := r.URL.Query().Get("query")
	start := r.URL.Query().Get("start")
	end := r.URL.Query().Get("end")
	startN, e1 := strconv.ParseInt(start, 10, 64)
	endN, e2 := strconv.ParseInt(end, 10, 64)
	if e1 != nil || e2 != nil || startN < 0 || endN < 0 || endN < startN || len(query) == 0 {
		return 0, 0, "", fmt.Errorf("invalid range")
	}
	// Parse metric name from {__name__="sensor_temp_c"}
	if strings.Contains(query, "__name__=\"") {
		parts := strings.Split(query, "__name__=\"")
		if len(parts) > 1 {
			metric = strings.Split(parts[1], "\"")[0]
		}
	}
	if metric == "" {
		return 0, 0, "", fmt.Errorf("invalid query")
	}
	return startN, endN, metric, nil
}

func metricToSensor(metric string) (sensor, name string, ok bool) {
	if !strings.HasPrefix(metric, "sensor_") {
		return "", "", false
	}
	m := strings.TrimPrefix(metric, "sensor_")
	known := map[string]string{"temp_c": "dht11", "humidity_pct": "dht11", "analog": "ldr", "weight_kg": "scale", "bits": "ir"}
	if sensor, ok := known[m]; ok {
		return sensor, m, true
	}
	// cudy series are namespaced with the cudy_ prefix by the ingestor; the
	// ingress allowlist in the ingestor gates what can ever land here.
	if strings.HasPrefix(m, "cudy_") {
		return "cudy", m, true
	}
	return "", "", false
}

func parseRedisMembers(members []string) []point {
	points := make([]point, 0, len(members))
	for _, m := range members {
		parts := strings.SplitN(m, ":", 2)
		if len(parts) != 2 {
			continue
		}
		ts, e1 := strconv.ParseInt(parts[0], 10, 64)
		val, e2 := strconv.ParseFloat(parts[1], 64)
		if e1 != nil || e2 != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		points = append(points, point{ts: ts, val: val})
	}
	return points
}

func decimate(points []point) []point {
	if len(points) <= maxHistoryPoints {
		return points
	}
	step := (len(points) + maxHistoryPoints - 1) / maxHistoryPoints
	out := make([]point, 0, maxHistoryPoints+1)
	for i := 0; i < len(points); i += step {
		out = append(out, points[i])
	}
	if out[len(out)-1].ts != points[len(points)-1].ts {
		out = append(out, points[len(points)-1])
	}
	return out
}

func writeHistory(w http.ResponseWriter, metric, sensor string, points []point, source string, complete bool) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-History-Source", source)
	w.Header().Set("X-History-Complete", strconv.FormatBool(complete))
	json.NewEncoder(w).Encode(historyResponse(metric, sensor, points))
}

func historyResponse(metric, sensor string, points []point) map[string]any {
	values := make([][]any, 0, len(points))
	for _, p := range points {
		values = append(values, []any{p.ts, p.val})
	}
	return map[string]any{
		"status": "success",
		"data": map[string]any{
			"resultType": "matrix",
			"result": []any{
				map[string]any{
					"metric": map[string]any{"__name__": metric, "sensor": sensor},
					"values": values,
				},
			},
		},
	}
}

func handleStatus(w http.ResponseWriter, r *http.Request) {
	stateMu.RLock()
	ages := map[string]any{}
	for _, name := range []string{"dht11", "ldr", "scale", "ir"} {
		p := state[name]
		ts, _ := p["ts"].(float64)
		ages[name] = map[string]any{"last_seen": ts, "stale": ts == 0 || time.Now().Unix()-int64(ts) > 30}
	}
	stateMu.RUnlock()

	// The collector's fast poll is 60s; allow two missed cycles before stale.
	cudyMu.RLock()
	cudyTS, _ := cudyAreas["cellular"]["ts"].(float64)
	cudyMu.RUnlock()
	ages["cudy"] = map[string]any{"last_seen": cudyTS, "stale": cudyTS == 0 || time.Now().Unix()-int64(cudyTS) > 600}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"mqtt_connected": liveClient != nil && liveClient.IsConnected(), "sensors": ages})
}

// Notifications/messages are stored in a ZSET (score = timestamp) so they
// work within the pi-mix Redis ACL, which only permits zadd/zrangebyscore/
// zremrangebyscore/expire on `pi-mix:*` keys. Members are JSON documents.
const (
	messagesKey       = "pi-mix:messages"
	messagesRetention = int64(30 * 24 * 3600) // seconds; older entries are trimmed
)

type message struct {
	Title     string `json:"title"`
	Message   string `json:"message"`
	Desc      string `json:"desc"`
	Color     string `json:"color"`
	Timestamp int64  `json:"timestamp"`
}

func handleMessages(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		handleGetMessages(w, r)
	case http.MethodPost:
		handlePostMessage(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// getMessages returns stored messages, newest first, capped at limit.
func getMessages(ctx context.Context, rdb *redis.Client, limit int) ([]message, error) {
	if rdb == nil {
		return nil, fmt.Errorf("redis unavailable")
	}
	members, err := rdb.ZRangeByScore(ctx, messagesKey, &redis.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()
	if err != nil {
		return nil, err
	}
	msgs := make([]message, 0, len(members))
	for _, m := range members {
		var msg message
		if json.Unmarshal([]byte(m), &msg) != nil || msg.Timestamp <= 0 {
			continue
		}
		msgs = append(msgs, msg)
	}
	sort.Slice(msgs, func(i, j int) bool { return msgs[i].Timestamp > msgs[j].Timestamp })
	if limit > 0 && len(msgs) > limit {
		msgs = msgs[:limit]
	}
	return msgs, nil
}

// addMessage stores a message and trims entries older than the retention window.
func addMessage(ctx context.Context, rdb *redis.Client, msg message) error {
	if rdb == nil {
		return fmt.Errorf("redis unavailable")
	}
	if msg.Timestamp <= 0 {
		return fmt.Errorf("invalid timestamp")
	}
	member, _ := json.Marshal(msg)
	trimBefore := strconv.FormatInt(time.Now().Unix()-messagesRetention, 10)
	// Plain pipeline: the pi-mix Redis ACL does not grant MULTI/EXEC, so a
	// TxPipelined transaction aborts here. ZADD + ZREMRANGEBYSCORE use only
	// commands the ACL permits.
	pipe := rdb.Pipeline()
	pipe.ZAdd(ctx, messagesKey, redis.Z{Score: float64(msg.Timestamp), Member: string(member)})
	pipe.ZRemRangeByScore(ctx, messagesKey, "-inf", trimBefore)
	_, err := pipe.Exec(ctx)
	return err
}

func handleGetMessages(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 100 {
		limit = 100
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	msgs, err := getMessages(ctx, historyCache, limit)
	if err != nil {
		http.Error(w, "History storage is unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"messages": msgs})
}

func handlePostMessage(w http.ResponseWriter, r *http.Request) {
	var msg message
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		http.Error(w, "invalid body", 400)
		return
	}
	if err := json.Unmarshal(body, &msg); err != nil {
		http.Error(w, "invalid json", 400)
		return
	}
	msg.Title = strings.TrimSpace(msg.Title)
	msg.Message = strings.TrimSpace(msg.Message)
	msg.Color = strings.TrimSpace(msg.Color)
	if msg.Title == "" || msg.Message == "" {
		http.Error(w, "title and message are required", 400)
		return
	}
	if msg.Timestamp == 0 {
		msg.Timestamp = time.Now().Unix()
	}
	if msg.Timestamp < 0 {
		http.Error(w, "invalid timestamp", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := addMessage(ctx, historyCache, msg); err != nil {
		http.Error(w, "History storage is unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]any{"message": msg})
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Accept, Content-Type")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
