package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func resetCudyState() {
	cudyMu.Lock()
	cudyAreas = make(map[string]map[string]interface{})
	cudyMu.Unlock()
}

func TestHandleCudyStateFiltersSensitiveFields(t *testing.T) {
	resetCudyState()
	defer resetCudyState()

	payload := []byte(`{"ts":1700000000,"connected":true,"public_ip":"203.0.113.5","imsi":"123","imei":"456","iccid":"789","rsrp":-70}`)
	handleCudyState("cudy/state/cellular", payload)

	cudyMu.RLock()
	got := cudyAreas["cellular"]
	cudyMu.RUnlock()
	if got == nil {
		t.Fatal("cellular snapshot was not cached")
	}
	for _, field := range cudySensitiveFields {
		if _, ok := got[field]; ok {
			t.Fatalf("sensitive field %q leaked into the dashboard state", field)
		}
	}
	if got["public_ip"] != "203.0.113.5" {
		t.Fatalf("public_ip missing: %v", got)
	}
	if got["rsrp"] != float64(-70) {
		t.Fatalf("rsrp missing: %v", got)
	}
}

func TestHandleCudyStateAreaAllowlist(t *testing.T) {
	resetCudyState()
	defer resetCudyState()

	// ARP and the routing table are scraped and now exposed downstream.
	handleCudyState("cudy/state/arp", []byte(`{"entries":[]}`))
	handleCudyState("cudy/state/routes", []byte(`{"entries":[]}`))
	// Unknown or malformed areas are still rejected.
	handleCudyState("cudy/state/nope", []byte(`{"entries":[]}`))
	handleCudyState("cudy/state/", []byte(`{"entries":[]}`))

	cudyMu.RLock()
	_, arp := cudyAreas["arp"]
	_, routes := cudyAreas["routes"]
	n := len(cudyAreas)
	cudyMu.RUnlock()
	if !arp || !routes || n != 2 {
		t.Fatalf("unexpected areas cached: %v", cudyAreas)
	}
}

func TestHandleStateIncludesCudy(t *testing.T) {
	resetCudyState()
	defer resetCudyState()

	handleCudyState("cudy/state/usage", []byte(`{"ts":1700000000,"monthly_bytes":123}`))
	rec := httptest.NewRecorder()
	handleState(rec, httptest.NewRequest("GET", "/api/state", nil))

	var body map[string]map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["cudy"] == nil {
		t.Fatalf("cudy missing from /api/state: %v", body)
	}
	if body["cudy"]["usage"] == nil {
		t.Fatalf("usage area missing: %v", body["cudy"])
	}
}

func TestHandleStatusIncludesCudy(t *testing.T) {
	resetCudyState()
	defer resetCudyState()

	handleCudyState("cudy/state/cellular", []byte(fmt.Sprintf(`{"ts":%d,"connected":true}`, time.Now().Unix())))
	rec := httptest.NewRecorder()
	handleStatus(rec, httptest.NewRequest("GET", "/api/status", nil))

	var body struct {
		Sensors map[string]struct {
			Stale bool `json:"stale"`
		} `json:"sensors"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body.Sensors["cudy"]; !ok {
		t.Fatalf("cudy missing from /api/status: %v", body.Sensors)
	}
	if body.Sensors["cudy"].Stale {
		t.Fatal("fresh cudy snapshot reported stale")
	}
}

func resetCudyEvents() {
	cudyEventRing = newEventRing(500)
	cudyEventDedup.mu.Lock()
	cudyEventDedup.last = make(map[string]int64)
	cudyEventDedup.mu.Unlock()
	cudyMetaMu.Lock()
	cudyMeta = cudyStateMeta{}
	cudyMetaMu.Unlock()
	resetCudyDerived()
	resetCudyPendingLeaves()
}

type fakeCudyStore struct {
	vals        map[string]string
	hashes      map[string]map[string]string
	expirations map[string]time.Duration
	calls       []string
	fail        bool
	failSet     bool
}

func newFakeCudyStore() *fakeCudyStore {
	return &fakeCudyStore{
		vals: make(map[string]string), hashes: make(map[string]map[string]string),
		expirations: make(map[string]time.Duration),
	}
}

func (f *fakeCudyStore) Get(ctx context.Context, key string) *redis.StringCmd {
	f.calls = append(f.calls, "get "+key)
	if f.fail {
		return redis.NewStringResult("", fmt.Errorf("redis denied"))
	}
	if _, ok := f.hashes[key]; ok {
		return redis.NewStringResult("", fmt.Errorf("WRONGTYPE Operation against a key holding the wrong kind of value"))
	}
	value, ok := f.vals[key]
	if !ok {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(value, nil)
}

func (f *fakeCudyStore) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) *redis.StatusCmd {
	f.calls = append(f.calls, "set "+key)
	if f.fail || f.failSet {
		return redis.NewStatusResult("", fmt.Errorf("redis denied"))
	}
	switch v := value.(type) {
	case []byte:
		f.vals[key] = string(v)
	case string:
		f.vals[key] = v
	default:
		return redis.NewStatusResult("", fmt.Errorf("unsupported value: %T", value))
	}
	delete(f.hashes, key)
	f.expirations[key] = expiration
	return redis.NewStatusResult("OK", nil)
}

func (f *fakeCudyStore) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	f.calls = append(f.calls, "hgetall "+key)
	if f.fail {
		return redis.NewMapStringStringResult(nil, fmt.Errorf("redis denied"))
	}
	if _, ok := f.vals[key]; ok {
		return redis.NewMapStringStringResult(nil, fmt.Errorf("WRONGTYPE Operation against a key holding the wrong kind of value"))
	}
	vals := f.hashes[key]
	if vals == nil {
		vals = map[string]string{}
	}
	return redis.NewMapStringStringResult(vals, nil)
}

func TestCudyStateMetaJSONPersistence(t *testing.T) {
	resetCudyEvents()
	t.Cleanup(resetCudyEvents)
	store := newFakeCudyStore()
	want := cudyStateMeta{
		CurrentCellID: "A", CellSinceTS: 1700000000,
		CurrentPublicIP: "203.0.113.5", IPSinceTS: 1700000001,
		LastReconnectTS: 1700000002, LastRebootTS: 1700000003,
	}
	saveCudyStateMeta(context.Background(), store, want)
	var persisted cudyStateMeta
	if err := json.Unmarshal([]byte(store.vals[cudyStateMetaKey]), &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted != want || store.expirations[cudyStateMetaKey] != 14*24*time.Hour {
		t.Fatalf("unexpected JSON/TTL: %+v, %v", persisted, store.expirations)
	}
	hydrateCudyState(context.Background(), store)
	if got := cudyMetaSnapshot(); got != want {
		t.Fatalf("hydrated meta = %+v, want %+v", got, want)
	}
	if cudyDerived.cellID != want.CurrentCellID || cudyDerived.publicIP != want.CurrentPublicIP {
		t.Fatalf("state-diff baseline was not hydrated: %+v", cudyDerived)
	}
	if wantCalls := []string{"set " + cudyStateMetaKey, "get " + cudyStateMetaKey}; !reflect.DeepEqual(store.calls, wantCalls) {
		t.Fatalf("commands = %v, want %v", store.calls, wantCalls)
	}
}

func TestCudyStateMetaMissingOrInvalidJSON(t *testing.T) {
	for _, raw := range []string{"", "not JSON", `{"cell_since_ts":123,"ip_since_ts":"invalid"}`} {
		store := newFakeCudyStore()
		if raw != "" {
			store.vals[cudyStateMetaKey] = raw
		}
		if got := loadCudyStateMeta(context.Background(), store); got != (cudyStateMeta{}) {
			t.Fatalf("%q: meta = %+v, want empty", raw, got)
		}
	}
}

// Intercept Redis before any network I/O to inspect the actual pipeline.
type cudyCommandHook struct {
	commands []redis.Cmder
}

func (h *cudyCommandHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, fmt.Errorf("unexpected Redis connection")
	}
}

func (h *cudyCommandHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.commands = append(h.commands, cmd)
		return fmt.Errorf("unexpected non-pipeline command: %s", cmd.Name())
	}
}

func (h *cudyCommandHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.commands = append(h.commands, cmds...)
		return nil
	}
}

func TestPersistCudyClientSampleUsesPermittedCommands(t *testing.T) {
	old := historyCache
	rdb := redis.NewClient(&redis.Options{Addr: "unused:0"})
	hook := &cudyCommandHook{}
	rdb.AddHook(hook)
	historyCache = rdb
	t.Cleanup(func() {
		historyCache = old
		rdb.Close()
	})
	sample := clientSample{TS: time.Now().Unix(), Clients: []map[string]interface{}{{"mac": "aa"}}}
	before := time.Now().Unix() - cudyClientWindow
	persistCudyClientSample(sample)
	after := time.Now().Unix() - cudyClientWindow
	var names []string
	for _, cmd := range hook.commands {
		names = append(names, cmd.Name())
	}
	if want := []string{"zadd", "zremrangebyscore"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("commands = %v, want %v (no HSET or ZREMRANGEBYRANK)", names, want)
	}
	args := hook.commands[0].Args()
	var got clientSample
	if err := json.Unmarshal([]byte(fmt.Sprint(args[3])), &got); err != nil {
		t.Fatal(err)
	}
	if args[1] != cudyClientsKey || args[2] != float64(sample.TS) || !reflect.DeepEqual(got, sample) {
		t.Fatalf("unexpected ZADD: %v", args)
	}
	args = hook.commands[1].Args()
	cutoff, err := strconv.ParseInt(fmt.Sprint(args[3]), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if args[1] != cudyClientsKey || args[2] != "-inf" || cutoff < before || cutoff > after {
		t.Fatalf("unexpected retention trim: %v", args)
	}
}

func eventKinds(events []cudyEvent) []string {
	out := make([]string, 0, len(events))
	for _, ev := range events {
		out = append(out, ev.kind())
	}
	return out
}

func hasKind(events []cudyEvent, kind string) bool {
	for _, ev := range events {
		if ev.kind() == kind {
			return true
		}
	}
	return false
}

func TestHandleCudyEventStoresAndNormalizes(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	handleCudyEvent("cudy/events/public_ip", []byte(`{"id":"abc","ts":1700000000,"previous":"1.1.1.1","current":"2.2.2.2","imsi":"secret"}`))
	events := cudyEventRing.since(0, "", 0)
	if len(events) != 1 {
		t.Fatalf("expected one event, got %v", eventKinds(events))
	}
	ev := events[0]
	if ev.kind() != "public_ip" || ev.id() != "abc" || ev.ts() != 1700000000 {
		t.Fatalf("unexpected event: %v", ev)
	}
	if _, ok := ev["imsi"]; ok {
		t.Fatal("sensitive field leaked into event timeline")
	}
	if ev["current"] != "2.2.2.2" {
		t.Fatalf("payload fields lost: %v", ev)
	}
}

func TestHandleCudyEventIgnoresMalformed(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	handleCudyEvent("cudy/events/", []byte(`{}`))
	handleCudyEvent("cudy/events/a/b", []byte(`{}`))
	handleCudyEvent("cudy/events/x", []byte(`not json`))
	if events := cudyEventRing.since(0, "", 0); len(events) != 0 {
		t.Fatalf("malformed events stored: %v", eventKinds(events))
	}
}

func TestCudyEventDedupAcrossCollectorAndDerived(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	handleCudyEvent("cudy/events/cell_change", []byte(`{"id":"collector-1","ts":1700000000,"cell_id":"A","pcid":10,"band":7}`))
	// A derived event for the same transition must be suppressed.
	emitCudyEvent(cudyEvent{"kind": "cell_change", "cell_id": "A", "pcid": float64(10), "band": float64(7), "derived": true})
	if events := cudyEventRing.since(0, "", 0); len(events) != 1 {
		t.Fatalf("expected duplicate to be suppressed, got %v", eventKinds(events))
	}
}

func TestDeriveCudyEventsFromState(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	first := map[string]interface{}{
		"connected": true, "public_ip": "1.1.1.1",
		"cell_id": "A", "pcid": float64(10), "band": float64(7),
		"ca_count": float64(2), "scc_count": float64(1),
	}
	deriveCudyEvents("cellular", first)
	if events := cudyEventRing.since(0, "", 0); len(events) != 0 {
		t.Fatalf("first snapshot should only seed, got %v", eventKinds(events))
	}

	second := map[string]interface{}{
		"connected": false, "public_ip": "2.2.2.2",
		"cell_id": "B", "pcid": float64(11), "band": float64(3),
		"ca_count": float64(1), "scc_count": float64(0),
	}
	deriveCudyEvents("cellular", second)
	events := cudyEventRing.since(0, "", 0)
	for _, kind := range []string{"connectivity", "public_ip", "cell_change", "ca_change"} {
		if !hasKind(events, kind) {
			t.Fatalf("missing %s event: %v", kind, eventKinds(events))
		}
	}

	deriveCudyEvents("cellular", second)
	if events := cudyEventRing.since(0, "", 0); len(events) != 4 {
		t.Fatalf("unchanged snapshot should not emit, got %v", eventKinds(events))
	}
}

func TestDeriveClientJoinLeave(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa", "hostname": "one"},
			map[string]interface{}{"mac": "bb", "hostname": "two"},
		},
	})
	if events := cudyEventRing.since(0, "", 0); len(events) != 0 {
		t.Fatalf("first client snapshot should only seed, got %v", eventKinds(events))
	}

	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa", "hostname": "one"},
			map[string]interface{}{"mac": "cc", "hostname": "three"},
		},
	})
	events := cudyEventRing.since(0, "", 0)
	if !hasKind(events, "client_join") || hasKind(events, "client_leave") {
		t.Fatalf("expected an immediate join and a debounced leave, got %v", eventKinds(events))
	}
	if pendingClientLeaveCount() != 1 {
		t.Fatalf("expected one pending leave, got %d", pendingClientLeaveCount())
	}

	// After the debounce window the leave is persisted with its identity.
	if n := flushPendingLeaves(time.Now().Unix() + cudyClientLeaveDelay); n != 1 {
		t.Fatalf("expected one flushed leave, got %d", n)
	}
	events = cudyEventRing.since(0, "", 0)
	leaves := 0
	for _, ev := range events {
		if ev.kind() == "client_leave" {
			leaves++
			if ev["mac"] != "bb" || ev["hostname"] != "two" {
				t.Fatalf("leave lost identity: %v", ev)
			}
		}
	}
	if leaves != 1 {
		t.Fatalf("expected one leave, got %v", eventKinds(events))
	}
}

func TestClientLeaveDebounceCancelledByRejoin(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa", "hostname": "one"},
			map[string]interface{}{"mac": "bb", "hostname": "two"},
		},
	})
	// Client roams away, then re-appears before the debounce elapses.
	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{map[string]interface{}{"mac": "aa", "hostname": "one"}},
	})
	if pendingClientLeaveCount() != 1 {
		t.Fatalf("leave was not queued")
	}
	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa", "hostname": "one"},
			map[string]interface{}{"mac": "bb", "hostname": "two"},
		},
	})
	if pendingClientLeaveCount() != 0 {
		t.Fatalf("rejoin did not cancel the pending leave")
	}
	flushPendingLeaves(time.Now().Unix() + cudyClientLeaveDelay)
	if hasKind(cudyEventRing.since(0, "", 0), "client_leave") {
		t.Fatalf("cancelled leave was still emitted: %v", eventKinds(cudyEventRing.since(0, "", 0)))
	}
}

func TestPrivateMACTagging(t *testing.T) {
	for _, mac := range []string{"DA:11:22:33:44:55", "d2:11:22:33:44:55", "02:00:00:00:00:01"} {
		if !isPrivateMAC(mac) {
			t.Fatalf("%s should be locally administered", mac)
		}
	}
	for _, mac := range []string{"D8:C4:97:F3:D3:CB", "2C:81:58:FF:D2:C2", ""} {
		if isPrivateMAC(mac) {
			t.Fatalf("%s should be a globally administered MAC", mac)
		}
	}
	if got := clientDisplayName("", "DA:11:22:33:44:55"); got != "Private MAC" {
		t.Fatalf("display name = %q, want Private MAC", got)
	}
	if got := clientDisplayName("phone", "DA:11:22:33:44:55"); got != "phone" {
		t.Fatalf("display name = %q, want phone", got)
	}

	resetCudyEvents()
	defer resetCudyEvents()
	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{map[string]interface{}{"mac": "aa", "hostname": "one"}},
	})
	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa", "hostname": "one"},
			map[string]interface{}{"mac": "DA:11:22:33:44:55"},
		},
	})
	events := cudyEventRing.since(0, "", 0)
	if len(events) != 1 || events[0].kind() != "client_join" {
		t.Fatalf("unexpected events: %v", eventKinds(events))
	}
	if events[0]["hostname"] != "Private MAC" {
		t.Fatalf("randomized MAC not labelled: %v", events[0])
	}
}

func TestDeriveClientEventsSkipsTruncatedPayload(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa"},
			map[string]interface{}{"mac": "bb"},
		},
	})
	// A truncated snapshot omits clients; it must not look like a leave.
	deriveCudyEvents("clients", map[string]interface{}{
		"truncated": true,
		"clients":   []interface{}{map[string]interface{}{"mac": "aa"}},
	})
	if events := cudyEventRing.since(0, "", 0); len(events) != 0 {
		t.Fatalf("truncated snapshot emitted events: %v", eventKinds(events))
	}
	// The next complete snapshot reseeds, so the known client set is the
	// baseline again rather than a flood of joins.
	deriveCudyEvents("clients", map[string]interface{}{
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa"},
			map[string]interface{}{"mac": "bb"},
		},
	})
	if events := cudyEventRing.since(0, "", 0); len(events) != 0 {
		t.Fatalf("reseed emitted events: %v", eventKinds(events))
	}
}

func TestClientSampleFromState(t *testing.T) {
	body := map[string]interface{}{
		"ts": float64(1700000000),
		"clients": []interface{}{
			map[string]interface{}{"mac": "aa", "hostname": "one", "up_kbps": float64(1), "down_kbps": float64(2), "imsi": "x"},
		},
	}
	sample, ok := clientSampleFromState(body)
	if !ok || sample.TS != 1700000000 || len(sample.Clients) != 1 {
		t.Fatalf("unexpected sample: %+v ok=%v", sample, ok)
	}
	if _, ok := sample.Clients[0]["imsi"]; ok {
		t.Fatal("unexpected field retained in client sample")
	}
	if sample.Clients[0]["down_kbps"] != float64(2) {
		t.Fatalf("rate lost: %v", sample.Clients[0])
	}
}

func TestClientHistoryRingBounds(t *testing.T) {
	ring := newClientHistory(2)
	ring.add(clientSample{TS: 1})
	ring.add(clientSample{TS: 2})
	ring.add(clientSample{TS: 3})
	got := ring.since(0)
	if len(got) != 2 || got[0].TS != 2 || got[1].TS != 3 {
		t.Fatalf("ring did not evict oldest: %+v", got)
	}
	if got := ring.since(3); len(got) != 1 || got[0].TS != 3 {
		t.Fatalf("since filter failed: %+v", got)
	}
}

func TestHandleCudyEventsEndpoint(t *testing.T) {
	resetCudyEvents()
	defer resetCudyEvents()

	handleCudyEvent("cudy/events/connectivity", []byte(`{"id":"a","ts":1700000000,"state":"up"}`))
	handleCudyEvent("cudy/events/public_ip", []byte(`{"id":"b","ts":1700000001,"current":"2.2.2.2"}`))

	rec := httptest.NewRecorder()
	handleCudyEvents(rec, httptest.NewRequest("GET", "/api/cudy/events?since=1&kind=public_ip", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Events []map[string]interface{} `json:"events"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Events) != 1 || body.Events[0]["kind"] != "public_ip" {
		t.Fatalf("unexpected events: %v", body.Events)
	}
}

func TestHandleCudyClientsHistoryEndpoint(t *testing.T) {
	now := time.Now().Unix()
	cudyClientRing = newClientHistory(10)
	defer func() { cudyClientRing = newClientHistory(cudyClientMax) }()
	cudyClientRing.add(clientSample{TS: now - 10, Clients: []map[string]interface{}{{"mac": "aa"}}})
	cudyClientRing.add(clientSample{TS: now, Clients: []map[string]interface{}{{"mac": "bb"}}})

	rec := httptest.NewRecorder()
	handleCudyClientsHistory(rec, httptest.NewRequest("GET", fmt.Sprintf("/api/cudy/clients/history?since=%d", now-5), nil))
	var body struct {
		Samples []clientSample `json:"samples"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Samples) != 1 || body.Samples[0].TS != now {
		t.Fatalf("unexpected samples: %+v", body.Samples)
	}
}

func TestCudyProjection(t *testing.T) {
	const gib = 1 << 30
	// 1 GiB over one day is 1 GiB/day and 30 GiB over 30 days.
	perDay, projected, ok := cudyProjection(float64(gib), 86400)
	if !ok {
		t.Fatal("expected a projection")
	}
	if perDay != float64(gib) {
		t.Fatalf("perDay = %v, want %v", perDay, float64(gib))
	}
	if projected != float64(gib)*30 {
		t.Fatalf("projected = %v, want %v", projected, float64(gib)*30)
	}
	if _, _, ok := cudyProjection(-1, 86400); ok {
		t.Fatal("a counter reset must not project")
	}
	if _, _, ok := cudyProjection(1, 0); ok {
		t.Fatal("a zero-length window must not project")
	}
}

func TestCudyBurnSummaryWithoutRedis(t *testing.T) {
	out := cudyBurnSummary(context.Background(), nil, 0, 100)
	if out["available"] != false {
		t.Fatalf("expected unavailable without redis: %v", out)
	}
}

func TestCudyDriftSummary(t *testing.T) {
	out := cudyDriftSummary(
		map[string]interface{}{"total_bytes": float64(1000)},
		map[string]interface{}{"total_used_bytes": float64(1001)},
	)
	if out["available"] != true || out["delta_bytes"] != float64(1) {
		t.Fatalf("unexpected drift: %v", out)
	}
	if out["pct"] != float64(0.1) {
		t.Fatalf("unexpected drift pct: %v", out["pct"])
	}
}

func TestHandleCudyUsageEnforcedFlag(t *testing.T) {
	resetCudyState()
	resetCudyEvents()
	defer resetCudyState()
	defer resetCudyEvents()

	handleCudyState("cudy/state/usage", []byte(`{"ts":1700000000,"total_bytes":1000}`))
	handleCudyState("cudy/state/usage_config", []byte(`{"ts":1700000000,"monthly_stats_enabled":false,"monthly_limit_bytes":0,"monthly_allowance_bytes":10737418240}`))

	rec := httptest.NewRecorder()
	handleCudyUsage(rec, httptest.NewRequest("GET", "/api/cudy/usage", nil))
	var body struct {
		Enforced bool                   `json:"enforced"`
		Drift    map[string]interface{} `json:"drift"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Enforced {
		t.Fatal("router monthly stats are disabled; enforced must be false")
	}

	handleCudyState("cudy/state/usage_config", []byte(`{"ts":1700000000,"monthly_stats_enabled":true,"monthly_limit_bytes":1000}`))
	rec = httptest.NewRecorder()
	handleCudyUsage(rec, httptest.NewRequest("GET", "/api/cudy/usage", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.Enforced {
		t.Fatal("enabled monthly stats with a positive limit must be enforced")
	}
}

func TestParseAggMembersMode(t *testing.T) {
	a := agg{C: 2, S: 51, Mn: 25, Mx: 26, L: 26, Lt: 200}
	mb, _ := json.Marshal(a)
	items := []redis.Z{{Score: 150, Member: string(mb)}}

	cases := map[string]float64{"avg": 25.5, "last": 26, "max": 26, "min": 25}
	for mode, want := range cases {
		pts := parseAggMembersMode(items, mode)
		if len(pts) != 1 || pts[0].val != want {
			t.Fatalf("%s: got %+v, want %v", mode, pts, want)
		}
		// "last" carries the newest sample's exact timestamp; bucket modes
		// keep the bucket boundary score.
		wantTS := int64(150)
		if mode == "last" {
			wantTS = 200
		}
		if pts[0].ts != wantTS {
			t.Fatalf("%s: ts = %d, want %d", mode, pts[0].ts, wantTS)
		}
	}
}

func TestCudyBurnDeltaAcrossResets(t *testing.T) {
	// 100 -> 150 (50), reset to 20 (+20), 20 -> 70 (50): 120 total.
	points := []point{{ts: 1, val: 100}, {ts: 2, val: 150}, {ts: 3, val: 20}, {ts: 4, val: 70}}
	total, reset := cudyBurnDelta(points)
	if total != 120 || !reset {
		t.Fatalf("delta = %v reset=%v, want 120 true", total, reset)
	}

	total, reset = cudyBurnDelta([]point{{ts: 1, val: 10}, {ts: 2, val: 15}, {ts: 3, val: 30}})
	if total != 20 || reset {
		t.Fatalf("delta = %v reset=%v, want 20 false", total, reset)
	}

	if total, reset := cudyBurnDelta([]point{{ts: 1, val: 10}}); total != 0 || reset {
		t.Fatalf("single point must not project: %v %v", total, reset)
	}
}

func TestCudyConfigGetFallsBackToRouter(t *testing.T) {
	resetCudyState()
	defer resetCudyState()
	cudyStoreOverride = nil
	defer func() { cudyStoreOverride = nil }()

	handleCudyState("cudy/state/usage_config", []byte(`{"ts":1700000000,"total_limit_bytes":21474836480,"start_date":"15"}`))
	rec := httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("GET", "/api/cudy/config", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var cfg cudyConfigResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if !cfg.Configured || cfg.Source != "router" || cfg.PlanCapGB != 20 {
		t.Fatalf("unexpected router fallback: %+v", cfg)
	}
	if cfg.PlanCapBytes != 21474836480 || cfg.ResetDay != 15 {
		t.Fatalf("unexpected router bytes/reset day: %+v", cfg)
	}
}

func TestCudyConfigPutAndGet(t *testing.T) {
	resetCudyState()
	defer resetCudyState()
	store := newFakeCudyStore()
	cudyStoreOverride = store
	defer func() { cudyStoreOverride = nil }()

	body := `{"plan_cap_gb":50,"reset_day":7}`
	rec := httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(body)))
	if rec.Code != 200 {
		t.Fatalf("PUT status = %d: %s", rec.Code, rec.Body.String())
	}
	var cfg cudyConfigResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Source != "redis" || cfg.PlanCapGB != 50 || cfg.ResetDay != 7 {
		t.Fatalf("unexpected saved config: %+v", cfg)
	}
	var saved map[string]interface{}
	if err := json.Unmarshal([]byte(store.vals[cudyConfigKey]), &saved); err != nil {
		t.Fatal(err)
	}
	if saved["plan_cap_gb"] != float64(50) || saved["reset_day"] != float64(7) || store.expirations[cudyConfigKey] != 0 {
		t.Fatalf("unexpected persisted JSON/TTL: %v, %v", saved, store.expirations)
	}

	// Redis values win over a different router config.
	handleCudyState("cudy/state/usage_config", []byte(`{"ts":1700000000,"total_limit_bytes":10737418240,"start_date":"1"}`))
	rec = httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("GET", "/api/cudy/config", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.PlanCapGB != 50 || cfg.ResetDay != 7 || cfg.Source != "redis" {
		t.Fatalf("redis override not used: %+v", cfg)
	}

	// Zero clears the cap override and falls back to the router again.
	rec = httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(`{"plan_cap_gb":0}`)))
	if rec.Code != 200 {
		t.Fatalf("clear status = %d: %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Source != "router" || cfg.PlanCapGB != 10 || cfg.ResetDay != 7 {
		t.Fatalf("clear did not fall back: %+v", cfg)
	}
	wantCalls := []string{
		"get " + cudyCyclesKey, "get " + cudyConfigKey, "set " + cudyConfigKey, "get " + cudyConfigKey,
		"get " + cudyCyclesKey, "get " + cudyConfigKey,
		"get " + cudyCyclesKey, "get " + cudyConfigKey, "set " + cudyConfigKey, "get " + cudyConfigKey,
	}
	if !reflect.DeepEqual(store.calls, wantCalls) {
		t.Fatalf("commands = %v, want %v", store.calls, wantCalls)
	}
}

func TestCudyConfigPutRejectsInvalid(t *testing.T) {
	store := newFakeCudyStore()
	cudyStoreOverride = store
	defer func() { cudyStoreOverride = nil }()

	cases := []string{
		`{"plan_cap_gb":-1}`,
		`{"plan_cap_gb":2000000}`,
		`{"reset_day":0}`,
		`{"reset_day":32}`,
		`{}`,
		`not json`,
	}
	for _, body := range cases {
		rec := httptest.NewRecorder()
		handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(body)))
		if rec.Code != 400 {
			t.Fatalf("%s: status = %d, want 400", body, rec.Code)
		}
	}
	if len(store.calls) != 0 {
		t.Fatalf("invalid requests accessed Redis: %v", store.calls)
	}
}

func TestCudyConfigLegacyHashMigration(t *testing.T) {
	resetCudyState()
	t.Cleanup(resetCudyState)
	store := newFakeCudyStore()
	store.hashes[cudyConfigKey] = map[string]string{"plan_cap_gb": "50", "reset_day": "7"}
	cudyStoreOverride = store
	t.Cleanup(func() { cudyStoreOverride = nil })
	rec := httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("GET", "/api/cudy/config", nil))
	var cfg cudyConfigResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 || cfg.PlanCapGB != 50 || cfg.ResetDay != 7 || cfg.Source != "redis" {
		t.Fatalf("legacy config not loaded: %d %+v", rec.Code, cfg)
	}
	rec = httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(`{"reset_day":15}`)))
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 || cfg.PlanCapGB != 50 || cfg.ResetDay != 15 {
		t.Fatalf("partial update lost legacy fields: %d %+v", rec.Code, cfg)
	}
	if !json.Valid([]byte(store.vals[cudyConfigKey])) || store.hashes[cudyConfigKey] != nil || store.expirations[cudyConfigKey] != 0 {
		t.Fatalf("legacy hash was not replaced with persistent JSON: %+v", store)
	}
	wantCalls := []string{
		"get " + cudyCyclesKey, "get " + cudyConfigKey, "hgetall " + cudyConfigKey,
		"get " + cudyCyclesKey, "get " + cudyConfigKey, "hgetall " + cudyConfigKey,
		"set " + cudyConfigKey, "get " + cudyConfigKey,
	}
	if !reflect.DeepEqual(store.calls, wantCalls) {
		t.Fatalf("commands = %v, want %v", store.calls, wantCalls)
	}
}

func TestCudyConfigPutPreservesOmittedCap(t *testing.T) {
	store := newFakeCudyStore()
	store.vals[cudyConfigKey] = `{"plan_cap_gb":50,"reset_day":7}`
	cudyStoreOverride = store
	t.Cleanup(func() { cudyStoreOverride = nil })
	rec := httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(`{"reset_day":15}`)))
	var saved map[string]interface{}
	if err := json.Unmarshal([]byte(store.vals[cudyConfigKey]), &saved); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 || saved["plan_cap_gb"] != float64(50) || saved["reset_day"] != float64(15) {
		t.Fatalf("partial update lost fields: %d %v", rec.Code, saved)
	}
}

func TestCudyConfigPutStoreFailure(t *testing.T) {
	for _, failure := range []string{"get", "set", "invalid JSON"} {
		t.Run(failure, func(t *testing.T) {
			store := newFakeCudyStore()
			original := `{"plan_cap_gb":50,"reset_day":7}`
			if failure == "invalid JSON" {
				original = "not JSON"
			}
			store.vals[cudyConfigKey] = original
			store.fail = failure == "get"
			store.failSet = failure == "set"
			cudyStoreOverride = store
			t.Cleanup(func() { cudyStoreOverride = nil })
			rec := httptest.NewRecorder()
			handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(`{"reset_day":15}`)))
			if rec.Code != 503 || store.vals[cudyConfigKey] != original {
				t.Fatalf("failed update changed saved config: %d %+v", rec.Code, store)
			}
			for _, call := range store.calls {
				if strings.HasPrefix(call, "hgetall ") {
					t.Fatalf("non-hash failure fell back to HGETALL: %v", store.calls)
				}
			}
		})
	}
}

func TestCudyConfigPutUnavailableWithoutStore(t *testing.T) {
	cudyStoreOverride = nil
	old := historyCache
	historyCache = nil
	defer func() { historyCache = old }()

	rec := httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(`{"plan_cap_gb":5}`)))
	if rec.Code != 503 {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestHandleHistoryRejectsInvalidAgg(t *testing.T) {
	req := httptest.NewRequest("GET", `/api/history?query={__name__="sensor_cudy_rsrp"}&start=1&end=2&agg=bogus`, nil)
	rec := httptest.NewRecorder()
	handleHistory(rec, req)
	if rec.Code != 400 {
		t.Fatalf("expected 400 for invalid agg, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestCudyDeviceUsageSummary(t *testing.T) {
	const gib = int64(1 << 30)
	const mac = "AA:BB:CC:DD:EE:FF"
	now := time.Date(2026, 12, 2, 3, 20, 0, 0, time.UTC)
	today := now.Truncate(24 * time.Hour).Unix()
	bucket := func(ts, wan, device int64) string {
		return fmt.Sprintf(`{"bucket_ts":%d,"wan_bytes":%d,"devices":[{"mac":%q,"hostname":"old","reconciled_bytes":%d},{"mac":"UNATTRIBUTED","reconciled_bytes":%d}]}`, ts, wan, mac, device, wan-device)
	}
	members := []string{
		bucket(today-3600, 4*gib, 2*gib),
		bucket(today, 2*gib, gib),
		bucket(today+3600, 2*gib, gib),
		bucket(today+7200, 4*gib, 2*gib),
		bucket(today+10800, 8*gib, 4*gib), // Still open.
	}
	clients := map[string]interface{}{
		"ts": float64(now.Unix()),
		"clients": []interface{}{map[string]interface{}{
			"mac": "aa-bb-cc-dd-ee-ff", "hostname": "new", "ip": "192.0.2.2", "conn_type": "Wired",
		}},
	}
	out := summarizeCudyDeviceUsage(members, clients, now, cudyActiveCycle{StartTS: today + 3600}, 7)
	if out.WANBytes != 6*gib || out.TotalReconciledBytes != out.WANBytes || out.CycleHours != 2 || out.TodayHours != 2 || out.BurnHours != 2 || len(out.Devices) != 2 {
		t.Fatalf("unexpected household summary: %+v", out)
	}
	device := out.Devices[0]
	if device.MAC != mac || device.Hostname != "new" || device.ConnType != "Wired" || device.IP != "192.0.2.2" || !device.Online {
		t.Fatalf("missing live enrichment: %+v", device)
	}
	if device.TodayGB != 3 || device.CycleGB != 3 || device.WANSharePct != 50 || *device.BurnRateGBDay != 36 {
		t.Fatalf("unexpected usage for %s: %+v", mac, device)
	}
	if *device.RecentMBPerHour["last_1h"] != 2048 || *device.RecentMBPerHour["last_3h"] != 1536 {
		t.Fatalf("unexpected recent rates: %v", device.RecentMBPerHour)
	}
}

func TestCudyCycleStartClampsToMonthInBillingZone(t *testing.T) {
	loc := time.FixedZone("Tripoli", 2*60*60)
	now := time.Date(2026, 3, 1, 0, 10, 0, 0, loc)
	want := time.Date(2026, 2, 28, 0, 0, 0, 0, loc)
	if got := cudyCycleStart(now, 31); !got.Equal(want) {
		t.Fatalf("cycle start = %v, want %v", got, want)
	}
}

func TestCudyConfigUsesLedger(t *testing.T) {
	store := newFakeCudyStore()
	store.vals[cudyConfigKey] = `{"plan_cap_gb":50,"reset_day":7}`
	store.vals[cudyCyclesKey] = `{"version":2,"payload":{"cycles":[{"start_ts":1796680837,"end_ts":null,"allowance_bytes":322122547200,"timezone":"Africa/Tripoli","label":"Dec 2026 · 300 GiB"}]}}`
	cudyStoreOverride = store
	t.Cleanup(func() { cudyStoreOverride = nil })

	rec := httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("GET", "/api/cudy/config", nil))
	var config cudyConfigResponse
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &config) != nil || config.ActiveCycle == nil ||
		config.ActiveCycle.StartTS != 1796680837 || config.PlanCapGB != 300 || config.Source != "labops" {
		t.Fatalf("unexpected ledger config: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	handleCudyConfig(rec, httptest.NewRequest("PUT", "/api/cudy/config", strings.NewReader(`{"plan_cap_gb":25}`)))
	if rec.Code != http.StatusConflict || len(store.calls) != 2 {
		t.Fatalf("legacy config mutation was not blocked: %d %v", rec.Code, store.calls)
	}
}
