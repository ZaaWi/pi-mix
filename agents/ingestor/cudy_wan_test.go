package main

import "testing"

func TestIntegrateWANMinuteResetWhileFirmwareStalls(t *testing.T) {
	const hour = 3600
	series := [3][]wanReading{
		{{hour - 30, 1000, 1}, {hour + 30, 1500, 1}, {hour + 90, 20, 1}, {hour + 150, 70, 1}},
		{{hour - 30, 200, 1}, {hour + 30, 230, 1}, {hour + 90, 270, 1}, {hour + 150, 15, 1}},
		{{hour - 30, 9999, 1}, {hour + 30, 9999, 1}, {hour + 90, 9999, 1}, {hour + 150, 9999, 1}},
	}
	got := integrateWAN(series, hour, hour+3600, 900, 120, "raw")
	if len(got) != 1 {
		t.Fatalf("expected one measured hour, got %+v", got)
	}
	b := got[0]
	if b.RX != 570 || b.TX != 85 || b.Total != 655 || b.Samples != 3 || b.Resets != 2 ||
		b.Covered != 180 || b.Firmware == nil || *b.Firmware != 0 ||
		len(b.Quarters) != 1 || b.Quarters[0].Total != b.Total {
		t.Fatalf("reset integration lost recorded traffic: %+v", b)
	}
}
