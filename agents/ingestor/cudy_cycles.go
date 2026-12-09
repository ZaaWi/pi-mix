package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/redis/go-redis/v9"
)

const (
	legacyCudyCyclesKey    = "pi-mix:cudy:cycles"
	canonicalCudyCyclesKey = "pi-mix:cudy:cycles:canonical"
)

type cycleDetails struct {
	Timezone            string   `json:"timezone"`
	AllowanceUnit       string   `json:"allowance_unit,omitempty"`
	ResetDay            int      `json:"reset_day,omitempty"`
	ClosedUsedBytes     *int64   `json:"closed_used_bytes,omitempty"`
	ClosedBillableBytes *int64   `json:"closed_billable_bytes,omitempty"`
	ClosedNightBytes    *int64   `json:"closed_night_bytes,omitempty"`
	ClosedCoveragePct   *float64 `json:"closed_coverage_pct,omitempty"`
	ClosedAvgDailyBytes *float64 `json:"closed_avg_daily_bytes,omitempty"`
	ClosedSource        string   `json:"closed_source,omitempty"`
}

type cycleNightWindow struct {
	Enabled        bool   `json:"enabled"`
	Start          string `json:"start_time"`
	End            string `json:"end_time"`
	Mode           string `json:"mode"`
	AllowanceBytes *int64 `json:"night_allowance_bytes,omitempty"`
	DiscountPct    *int   `json:"discount_pct,omitempty"`
}

type billingCycle struct {
	cycleDetails
	ID             string           `json:"id"`
	Label          string           `json:"label"`
	StartTS        int64            `json:"start_ts"`
	EndTS          *int64           `json:"end_ts"`
	AllowanceBytes int64            `json:"allowance_bytes"`
	Night          cycleNightWindow `json:"night_window"`
	Notes          string           `json:"notes"`
}

type cycleLedger struct {
	Version int64 `json:"version"`
	Payload struct {
		Cycles []billingCycle `json:"cycles"`
	} `json:"payload"`
}

type cycleStore struct {
	db  *sql.DB
	rdb *redis.Client
}

func (s cycleStore) begin(ctx context.Context) (*sql.Tx, int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	var version int64
	if err := tx.QueryRowContext(ctx, "SELECT version FROM cudy_cycle_ledger FOR UPDATE").Scan(&version); err != nil {
		tx.Rollback()
		return nil, 0, err
	}
	return tx, version, nil
}

func cycleClock(raw string, required bool) (int, int, error) {
	if raw == "" && !required {
		return 0, 0, nil
	}
	t, err := time.Parse("15:04", raw)
	if err != nil || t.Format("15:04") != raw {
		return 0, 0, errors.New("night window times must use HH:MM")
	}
	return t.Hour(), t.Minute(), nil
}

func (n cycleNightWindow) validate() error {
	if (n.Start == "") != (n.End == "") {
		return errors.New("night window needs both start and end times")
	}
	if _, _, err := cycleClock(n.Start, n.Enabled); err != nil {
		return err
	}
	if _, _, err := cycleClock(n.End, n.Enabled); err != nil {
		return err
	}
	if n.Enabled && n.Start == n.End {
		return errors.New("night window start and end must differ")
	}
	if n.Mode != "" && n.Mode != "zero_rated" && n.Mode != "separate_pool" {
		return errors.New("invalid night window mode")
	}
	if n.AllowanceBytes != nil && (n.Mode != "separate_pool" || *n.AllowanceBytes <= 0) {
		return errors.New("night allowance requires a positive separate-pool allowance")
	}
	if n.DiscountPct != nil && (*n.DiscountPct < 0 || *n.DiscountPct > 100) {
		return errors.New("night discount must be between 0 and 100")
	}
	return nil
}

func (c billingCycle) validate(now int64) error {
	if c.ID == "" || c.StartTS <= 0 || c.StartTS > now ||
		(c.EndTS != nil && (*c.EndTS <= c.StartTS || *c.EndTS > now)) {
		return errors.New("cycle dates must be in order and at or before the current time")
	}
	if c.AllowanceBytes <= 0 {
		return errors.New("cycle allowance must be positive")
	}
	if c.Timezone != "" {
		if _, err := time.LoadLocation(c.Timezone); err != nil {
			return errors.New("invalid billing timezone")
		}
	}
	return c.Night.validate()
}

func writeCycle(ctx context.Context, tx *sql.Tx, c billingCycle) error {
	startHour, startMinute, _ := cycleClock(c.Night.Start, c.Night.Enabled)
	endHour, endMinute, _ := cycleClock(c.Night.End, c.Night.Enabled)
	discount := 100
	if c.Night.DiscountPct != nil {
		discount = *c.Night.DiscountPct
	}
	// Preserve optional legacy accounting fields with no dedicated SQL column.
	details, err := json.Marshal(struct {
		cycleDetails
		NightMode      string `json:"night_mode,omitempty"`
		NightAllowance *int64 `json:"night_allowance_bytes,omitempty"`
	}{c.cycleDetails, c.Night.Mode, c.Night.AllowanceBytes})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO cudy_cycles
		    (id,label,start_ts,end_ts,cap_gb,night_enabled,night_start_hour,night_start_minute,
		     night_end_hour,night_end_minute,night_discount_pct,notes,details)
		VALUES ($1,$2,$3,$4,$5::numeric/1000000000,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT (id) DO UPDATE SET
		    label=EXCLUDED.label,start_ts=EXCLUDED.start_ts,end_ts=EXCLUDED.end_ts,cap_gb=EXCLUDED.cap_gb,
		    night_enabled=EXCLUDED.night_enabled,night_start_hour=EXCLUDED.night_start_hour,
		    night_start_minute=EXCLUDED.night_start_minute,night_end_hour=EXCLUDED.night_end_hour,
		    night_end_minute=EXCLUDED.night_end_minute,night_discount_pct=EXCLUDED.night_discount_pct,
		    notes=EXCLUDED.notes,details=EXCLUDED.details,updated_at=NOW()`,
		c.ID, c.Label, c.StartTS, c.EndTS, c.AllowanceBytes, c.Night.Enabled,
		startHour, startMinute, endHour, endMinute, discount, c.Notes, details)
	return err
}

func readCycles(ctx context.Context, tx *sql.Tx) ([]billingCycle, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT id,label,start_ts,end_ts,(cap_gb*1000000000)::bigint,night_enabled,
		       night_start_hour,night_start_minute,night_end_hour,night_end_minute,night_discount_pct,notes,details
		FROM cudy_cycles ORDER BY start_ts DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cycles := []billingCycle{}
	for rows.Next() {
		var c billingCycle
		var sh, sm, eh, em, pct int
		var raw []byte
		err := rows.Scan(&c.ID, &c.Label, &c.StartTS, &c.EndTS, &c.AllowanceBytes,
			&c.Night.Enabled, &sh, &sm, &eh, &em, &pct, &c.Notes, &raw)
		if err != nil {
			return nil, err
		}
		var details struct {
			cycleDetails
			NightMode      string `json:"night_mode"`
			NightAllowance *int64 `json:"night_allowance_bytes"`
		}
		if err := json.Unmarshal(raw, &details); err != nil {
			return nil, err
		}
		c.cycleDetails = details.cycleDetails
		c.Night.Mode = details.NightMode
		c.Night.AllowanceBytes = details.NightAllowance
		if c.Night.Enabled || sh != eh || sm != em {
			c.Night.Start = fmt.Sprintf("%02d:%02d", sh, sm)
			c.Night.End = fmt.Sprintf("%02d:%02d", eh, em)
		}
		c.Night.DiscountPct = &pct
		cycles = append(cycles, c)
	}
	return cycles, rows.Err()
}

func updateCycleVersion(ctx context.Context, tx *sql.Tx, version int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE cudy_cycle_ledger SET version=$1", version)
	return err
}

func (s cycleStore) initialize(ctx context.Context) error {
	tx, version, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if version != 0 {
		return nil
	}

	// Consume the old LabOps mirror once, in the same transaction as the
	// initialization marker. A later LabOps publish cannot replace PG rows.
	raw, err := s.rdb.Get(ctx, legacyCudyCyclesKey).Bytes()
	switch {
	case errors.Is(err, redis.Nil):
		version = 1
	case err != nil:
		return err
	default:
		var ledger cycleLedger
		if err := json.Unmarshal(raw, &ledger); err != nil || ledger.Version <= 0 || ledger.Payload.Cycles == nil {
			return errors.New("invalid legacy cycle ledger")
		}
		now := time.Now().Unix()
		ids := make(map[string]bool, len(ledger.Payload.Cycles))
		for _, c := range ledger.Payload.Cycles {
			if c.ID == "" {
				c.ID = "cycle-" + strconv.FormatInt(c.StartTS, 10)
			}
			if ids[c.ID] {
				return fmt.Errorf("duplicate legacy cycle ID %q", c.ID)
			}
			ids[c.ID] = true
			cycleChange{}.apply(&c)
			if err := c.validate(now); err != nil {
				return fmt.Errorf("legacy cycle %q: %w", c.ID, err)
			}
			if err := writeCycle(ctx, tx, c); err != nil {
				return err
			}
		}
		version = ledger.Version
	}
	if err := updateCycleVersion(ctx, tx, version); err != nil {
		return err
	}
	return tx.Commit()
}

func (s cycleStore) publish(ctx context.Context) error {
	tx, version, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if version == 0 {
		return errors.New("cycle ledger is not initialized")
	}
	cycles, err := readCycles(ctx, tx)
	if err != nil {
		return err
	}
	ledger := cycleLedger{Version: version}
	ledger.Payload.Cycles = cycles
	raw, err := json.Marshal(ledger)
	if err != nil {
		return err
	}

	// Stage 4 will retire the LabOps publisher. Until then, the API reads
	// the pi-mix-owned copy, and older consumers can still use the old key.
	if err := s.rdb.Set(ctx, canonicalCudyCyclesKey, raw, 0).Err(); err != nil {
		return err
	}
	return s.rdb.Set(ctx, legacyCudyCyclesKey, raw, 0).Err()
}

func (s cycleStore) sync(ctx context.Context) {
	if err := s.initialize(ctx); err != nil {
		log.Printf("initialize Cudy cycle ledger: %v", err)
		return
	}
	if err := s.publish(ctx); err != nil {
		log.Printf("publish Cudy cycle ledger: %v", err)
	}
}

type cycleChange struct {
	Version        *int64            `json:"version"`
	Label          *string           `json:"label"`
	StartTS        *int64            `json:"start_ts"`
	EndTS          *int64            `json:"end_ts"`
	AllowanceBytes *int64            `json:"allowance_bytes"`
	Night          *cycleNightWindow `json:"night_window"`
	Notes          *string           `json:"notes"`
	PlanCapGB      *float64          `json:"plan_cap_gb"`
	ResetDay       *int              `json:"reset_day"`
}

func (p cycleChange) apply(c *billingCycle) {
	if p.Label != nil {
		c.Label = strings.TrimSpace(*p.Label)
	}
	if p.Notes != nil {
		c.Notes = *p.Notes
	}
	if p.StartTS != nil {
		c.StartTS = *p.StartTS
	}
	if p.EndTS != nil {
		c.EndTS = p.EndTS
	}
	if p.AllowanceBytes != nil {
		c.AllowanceBytes = *p.AllowanceBytes
	}
	if p.Night != nil {
		c.Night = *p.Night
	}
	if !c.Night.Enabled && c.Night.Start == "00:00" && c.Night.End == "00:00" {
		c.Night.Start, c.Night.End = "", ""
	}
	if c.Night.Mode == "" {
		c.Night.Mode = "zero_rated"
	}
	if c.Night.DiscountPct == nil {
		c.Night.DiscountPct = new(100)
	}
	if c.Timezone == "" {
		c.Timezone = env("CUDY_BILLING_TZ", "Africa/Tripoli")
	}
}

var (
	errCycleNotFound = errors.New("billing cycle not found")
	errCycleConflict = errors.New("billing cycle dates overlap or the ledger changed")
)

func (s cycleStore) mutate(ctx context.Context, id string, create, config bool, p cycleChange, now int64) (billingCycle, int64, error) {
	tx, version, err := s.begin(ctx)
	if err != nil {
		return billingCycle{}, 0, err
	}
	defer tx.Rollback()
	if version == 0 {
		return billingCycle{}, 0, errors.New("cycle ledger is not initialized")
	}
	cycles, err := readCycles(ctx, tx)
	if err != nil {
		return billingCycle{}, 0, err
	}

	selected := -1
	var active *billingCycle
	for i := range cycles {
		c := &cycles[i]
		if c.EndTS == nil {
			active = c
		}
		if c.ID == id || (config && c.EndTS == nil) {
			selected = i
		}
	}

	var next billingCycle
	if create {
		next = billingCycle{ID: id}
	} else {
		if selected < 0 {
			return next, 0, errCycleNotFound
		}
		next = cycles[selected]
	}
	p.apply(&next)
	if config {
		// Reset day controls the projected renewal, never a measured boundary.
		if p.ResetDay != nil {
			next.ResetDay = *p.ResetDay
		}
		if p.PlanCapGB != nil && *p.PlanCapGB > 0 {
			next.AllowanceBytes = int64(math.Round(*p.PlanCapGB * (1 << 30)))
		}
	}
	if err := next.validate(now); err != nil {
		return next, 0, cycleInputError{err}
	}
	if create && selected >= 0 {
		existing := cycles[selected]
		// An identical POST with the same start is safe to retry after a
		// timeout, even if the first request has already committed.
		if existing.EndTS == nil && reflect.DeepEqual(next, existing) {
			return existing, version, nil
		}
		return next, 0, errCycleConflict
	}
	if !create && reflect.DeepEqual(next, cycles[selected]) {
		return next, version, nil
	}
	if p.Version != nil && *p.Version != version {
		return next, 0, errCycleConflict
	}

	if create && active != nil {
		if next.StartTS <= active.StartTS {
			return next, 0, errCycleConflict
		}
		active.EndTS = new(next.StartTS)
		if err := writeCycle(ctx, tx, *active); err != nil {
			return next, 0, err
		}
	}
	for i, c := range cycles {
		if i != selected && (c.EndTS == nil || next.StartTS < *c.EndTS) &&
			(next.EndTS == nil || c.StartTS < *next.EndTS) {
			return next, 0, errCycleConflict
		}
	}
	if !create && next.EndTS != nil {
		old := cycles[selected]
		if next.StartTS != old.StartTS || !reflect.DeepEqual(next.EndTS, old.EndTS) || !reflect.DeepEqual(next.Night, old.Night) {
			// Closing summaries describe the original usage boundaries and rates.
			next.ClosedUsedBytes, next.ClosedBillableBytes, next.ClosedNightBytes = nil, nil, nil
			next.ClosedCoveragePct, next.ClosedAvgDailyBytes, next.ClosedSource = nil, nil, ""
		}
	}
	if err := writeCycle(ctx, tx, next); err != nil {
		return next, 0, err
	}
	version++
	if err := updateCycleVersion(ctx, tx, version); err != nil {
		return next, 0, err
	}
	return next, version, tx.Commit()
}

type cycleInputError struct{ error }

func (s cycleStore) handleChange(w http.ResponseWriter, r *http.Request) {
	create := r.Method == http.MethodPost
	config := r.URL.Path == "/internal/cudy/config"
	var change cycleChange
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&change); err != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid cycle change", http.StatusBadRequest)
		return
	}
	now := time.Now().Unix()
	id := r.PathValue("id")
	if create {
		if change.StartTS == nil || change.EndTS != nil || change.AllowanceBytes == nil {
			http.Error(w, "start_ts and allowance_bytes are required for a renewal", http.StatusBadRequest)
			return
		}
		id = "cycle-" + strconv.FormatInt(*change.StartTS, 10)
	}
	if config {
		if (change.PlanCapGB == nil && change.ResetDay == nil) ||
			(change.PlanCapGB != nil && (*change.PlanCapGB < 0 || *change.PlanCapGB > 1e6)) ||
			(change.ResetDay != nil && (*change.ResetDay < 1 || *change.ResetDay > 31)) {
			http.Error(w, "invalid legacy billing settings", http.StatusBadRequest)
			return
		}
		change = cycleChange{PlanCapGB: change.PlanCapGB, ResetDay: change.ResetDay}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	next, version, err := s.mutate(ctx, id, create, config, change, now)
	var invalid cycleInputError
	switch {
	case errors.As(err, &invalid):
		http.Error(w, invalid.Error(), http.StatusBadRequest)
		return
	case errors.Is(err, errCycleNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	case errors.Is(err, errCycleConflict):
		http.Error(w, err.Error(), http.StatusConflict)
		return
	case err != nil:
		log.Printf("save Cudy cycle: %v", err)
		http.Error(w, "cycle storage is unavailable", http.StatusServiceUnavailable)
		return
	}

	// The mutation is already durable. Periodic sync retries a failed publish.
	if err := s.publish(ctx); err != nil {
		log.Printf("publish saved Cudy cycle: %v", err)
	}
	w.Header().Set("Content-Type", "application/json")
	if create {
		w.WriteHeader(http.StatusCreated)
	}
	json.NewEncoder(w).Encode(struct {
		Version int64 `json:"version"`
		billingCycle
	}{version, next})
}
