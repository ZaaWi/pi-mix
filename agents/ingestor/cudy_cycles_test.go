package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCudyCycleOwnershipIntegration(t *testing.T) {
	db, rdb := testPG(t), testRedis(t)
	ctx := context.Background()
	reset := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, "TRUNCATE cudy_cycles; UPDATE cudy_cycle_ledger SET version=0"); err != nil {
			t.Fatal(err)
		}
		if err := rdb.Del(ctx, canonicalCudyCyclesKey, legacyCudyCyclesKey).Err(); err != nil {
			t.Fatal(err)
		}
	}
	reset()
	t.Cleanup(reset)

	store := cycleStore{db: db, rdb: rdb}
	original := time.Now().Add(-time.Hour).Unix()
	seed := fmt.Sprintf(`{"version":4,"payload":{"cycles":[{"id":"old-active","label":"Original","start_ts":%d,
		"allowance_bytes":322122547201,"night_window":{"enabled":true,"start_time":"23:30","end_time":"05:15","mode":"separate_pool",
		"night_allowance_bytes":1000}},{"id":"historical","start_ts":%d,"end_ts":%d,"allowance_bytes":741,
		"closed_billable_bytes":421}]}}`, original, original-3600, original)
	if err := rdb.Set(ctx, legacyCudyCyclesKey, seed, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.publish(ctx); err != nil {
		t.Fatal(err)
	}

	read := func(key string) cycleLedger {
		t.Helper()
		var ledger cycleLedger
		raw, err := rdb.Get(ctx, key).Bytes()
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &ledger); err != nil {
			t.Fatal(err)
		}
		return ledger
	}
	ledger := read(canonicalCudyCyclesKey)
	if ledger.Version != 4 || len(ledger.Payload.Cycles) != 2 || ledger.Payload.Cycles[0].AllowanceBytes != 322122547201 ||
		ledger.Payload.Cycles[0].Night.Start != "23:30" || *ledger.Payload.Cycles[1].ClosedBillableBytes != 421 {
		t.Fatalf("legacy ledger did not round trip: %+v", ledger)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/cudy/cycles", store.handleChange)
	mux.HandleFunc("PUT /internal/cudy/cycles/{id}", store.handleChange)
	apply := func(method, format, body string, status int) {
		t.Helper()
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, httptest.NewRequest(method, format, strings.NewReader(body)))
		if res.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, format, res.Code, status, res.Body)
		}
	}
	start := original + 120
	body := fmt.Sprintf(`{"version":4,"label":"Renewed","start_ts":%d,"allowance_bytes":200000000000}`, start)
	apply(http.MethodPost, "/internal/cudy/cycles", body, http.StatusCreated)
	apply(http.MethodPost, "/internal/cudy/cycles", body, http.StatusCreated)
	apply(http.MethodPut, "/internal/cudy/cycles/old-active", `{"version":4,"label":"Stale edit"}`, http.StatusConflict)
	apply(http.MethodPut, "/internal/cudy/cycles/old-active", fmt.Sprintf(`{"end_ts":%d}`, start+1), http.StatusConflict)
	apply(http.MethodPut, "/internal/cudy/cycles/historical", `{"version":5,"label":"Edited history"}`, http.StatusOK)

	// LabOps can keep publishing its stale mirror until Stage 4.
	if err := rdb.Set(ctx, legacyCudyCyclesKey, seed, 0).Err(); err != nil {
		t.Fatal(err)
	}
	ledger = read(canonicalCudyCyclesKey)
	if ledger.Version != 6 || len(ledger.Payload.Cycles) != 3 || ledger.Payload.Cycles[0].Label != "Renewed" ||
		*ledger.Payload.Cycles[1].EndTS != start || ledger.Payload.Cycles[2].Label != "Edited history" {
		t.Fatalf("canonical renewal or history changed: %+v", ledger)
	}
	if err := rdb.Del(ctx, canonicalCudyCyclesKey).Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.publish(ctx); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{canonicalCudyCyclesKey, legacyCudyCyclesKey} {
		if got := read(key); got.Version != 6 || len(got.Payload.Cycles) != 3 {
			t.Fatalf("database failed to rehydrate %s: %+v", key, got)
		}
	}
}
