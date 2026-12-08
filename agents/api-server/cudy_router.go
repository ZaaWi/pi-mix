package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const cudyRouterKey = "pi-mix:cudy:router"

var cudyPreviousInterfaces map[string]interface{} // guarded by cudyMu

type cudyInterfaceTraffic struct {
	RXBytes          *int64   `json:"rx_bytes"`
	TXBytes          *int64   `json:"tx_bytes"`
	RXBytesPerSecond *float64 `json:"rx_bytes_per_second"`
	TXBytesPerSecond *float64 `json:"tx_bytes_per_second"`
}

type cudyRouter struct {
	Model                string                          `json:"model"`
	TS                   int64                           `json:"ts"`
	InterfacesTS         int64                           `json:"interfaces_ts"`
	RSRP                 *int64                          `json:"rsrp"`
	RSRQ                 *int64                          `json:"rsrq"`
	RSSI                 *int64                          `json:"rssi"`
	RSSIUnit             string                          `json:"rssi_unit,omitempty"`
	SINR                 *int64                          `json:"sinr"`
	Carrier              string                          `json:"carrier"`
	NetworkMode          string                          `json:"network_mode"`
	Band                 *int64                          `json:"band"`
	PCC                  string                          `json:"pcc"`
	SCC                  []string                        `json:"scc"`
	CAActive             *bool                           `json:"ca_active"`
	CACount              *int64                          `json:"ca_count"`
	PCI                  *int64                          `json:"pci"`
	CellID               string                          `json:"cell_id"`
	SessionUptime        *int64                          `json:"session_uptime"`
	WANConnected         *bool                           `json:"wan_connected"`
	CellularConnected    *bool                           `json:"cellular_connected"`
	EthernetWANConnected *bool                           `json:"ethernet_wan_connected"`
	Interfaces           map[string]cudyInterfaceTraffic `json:"interfaces"`
}

func cudyRouterSnapshot(cell, wan, interfaces, previous map[string]interface{}) cudyRouter {
	number := func(m map[string]interface{}, key string) *int64 {
		v, ok := numericInt64(m[key])
		if !ok {
			return nil
		}
		return &v
	}
	flag := func(m map[string]interface{}, key string) *bool {
		v, ok := m[key].(bool)
		if !ok {
			return nil
		}
		return &v
	}
	field := func(key string) string {
		value, _ := cell[key].(string)
		return strings.TrimSpace(value)
	}
	out := cudyRouter{
		Model: "Cudy LT18", TS: cudyNumericTS(cell["ts"]), InterfacesTS: cudyNumericTS(interfaces["ts"]),
		RSRP: number(cell, "rsrp"), RSRQ: number(cell, "rsrq"), RSSI: number(cell, "rssi"), SINR: number(cell, "sinr"),
		Band: number(cell, "band"), PCI: number(cell, "pcid"), CellID: field("cell_id"),
		SessionUptime: number(cell, "connected_seconds"), CellularConnected: flag(cell, "connected"),
		EthernetWANConnected: flag(wan, "connected"), PCC: field("pcc"), SCC: []string{},
		CACount: number(cell, "ca_count"), CAActive: flag(cell, "ca_active"),
		Interfaces: make(map[string]cudyInterfaceTraffic, 4),
	}
	if out.RSSI != nil {
		switch n := *out.RSSI; {
		case n < 0:
			out.RSSIUnit = "dBm"
		case n <= 31:
			out.RSSIUnit = "CSQ"
		default:
			out.RSSI = nil // CSQ 99 means unknown.
		}
	}
	for _, key := range []string{"carrier", "operator", "mccmnc", "network_type"} {
		if candidate := field(key); candidate != "" {
			out.Carrier = candidate
			break
		}
	}
	out.NetworkMode = field("mode")
	if out.NetworkMode == "" {
		out.NetworkMode = field("network_type")
	}
	if raw, ok := cell["scc_list"].([]interface{}); ok {
		for _, value := range raw {
			if carrier, ok := value.(string); ok && strings.TrimSpace(carrier) != "" {
				out.SCC = append(out.SCC, carrier)
			}
		}
	}
	if len(out.SCC) == 0 && field("scc") != "" {
		out.SCC = append(out.SCC, field("scc"))
	}
	if out.CAActive == nil && out.CACount != nil {
		active := *out.CACount > 1
		out.CAActive = &active
	}
	cellUp := out.CellularConnected != nil && *out.CellularConnected
	wiredUp := out.EthernetWANConnected != nil && *out.EthernetWANConnected
	if cellUp || wiredUp || out.CellularConnected != nil && out.EthernetWANConnected != nil {
		connected := cellUp || wiredUp
		out.WANConnected = &connected
	}
	span := out.InterfacesTS - cudyNumericTS(previous["ts"])
	rate := func(before, after *int64) *float64 {
		if span <= 0 || span > 180 || before == nil || after == nil || *before < 0 || *after < *before {
			return nil
		}
		value := float64(*after-*before) / float64(span)
		return &value
	}
	for name, aliases := range map[string][]string{
		"cellular": {"Cellular", "cellular"}, "lan": {"LAN", "lan"},
		"wlan24": {"wlan24", "~${WN001}", "wn001"}, "wlan5": {"wlan5", "1"},
	} {
		row := func(snapshot map[string]interface{}) map[string]interface{} {
			for _, key := range aliases {
				if value, ok := snapshot[key].(map[string]interface{}); ok {
					return value
				}
			}
			return nil
		}
		current, prior := row(interfaces), row(previous)
		rx, tx := number(current, "rxbytes"), number(current, "txbytes")
		out.Interfaces[name] = cudyInterfaceTraffic{RXBytes: rx, TXBytes: tx,
			RXBytesPerSecond: rate(number(prior, "rxbytes"), rx), TXBytesPerSecond: rate(number(prior, "txbytes"), tx)}
	}
	return out
}

func mirrorCudyRouter() {
	store := cudyStore()
	if store == nil {
		return
	}
	cudyMu.RLock()
	snapshot := cudyRouterSnapshot(cudyAreas["cellular"], cudyAreas["wan"], cudyAreas["interfaces"], cudyPreviousInterfaces)
	cudyMu.RUnlock()
	raw, err := json.Marshal(snapshot)
	if err != nil {
		log.Printf("cudy router snapshot: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	if err := store.Set(ctx, cudyRouterKey, string(raw), 10*time.Minute).Err(); err != nil {
		log.Printf("cudy router mirror: %v", err)
	}
}

func handleCudyRouter(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	store := cudyStore()
	if store == nil {
		http.Error(w, "router telemetry unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	raw, err := store.Get(ctx, cudyRouterKey).Result()
	if err != nil || !json.Valid([]byte(raw)) {
		if err != nil && !errors.Is(err, redis.Nil) {
			log.Printf("cudy router read: %v", err)
		}
		http.Error(w, "router telemetry unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(raw))
}
