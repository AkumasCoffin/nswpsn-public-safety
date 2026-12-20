package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/agentcfg"
)

func TestRemembersTheAutogainSetting(t *testing.T) {
	dir := t.TempDir()
	m := &aircraftManager{cfg: &agentcfg.Config{DataDir: dir}}
	if g := m.loadGain(); g != nil {
		t.Fatalf("fresh node remembered %v", *g)
	}
	m.saveGain(32.8)
	g := m.loadGain()
	if g == nil || *g != 32.8 {
		t.Fatalf("loadGain = %v, want 32.8", g)
	}
	for _, bad := range []string{`{"gainDb":-1}`, `{"gainDb":99}`, `nonsense`} {
		if err := os.WriteFile(filepath.Join(dir, gainFile), []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if g := m.loadGain(); g != nil {
			t.Errorf("loadGain(%s) = %v, want nil", bad, *g)
		}
	}
}

func TestImpossiblePositionIsDropped(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	if lat, lon := sanePosition(f(-33.9), f(151.2)); lat == nil || lon == nil {
		t.Fatal("a real position was dropped")
	}
	for _, p := range [][2]float64{{91, 151}, {-33, 181}, {-91, 0}, {0, -181}} {
		if lat, lon := sanePosition(f(p[0]), f(p[1])); lat != nil || lon != nil {
			t.Errorf("sanePosition(%v) kept it", p)
		}
	}
	if lat, lon := sanePosition(f(-33.9), nil); lat != nil || lon != nil {
		t.Error("half a position was kept")
	}
}

// A config push while Rescan holds the dongle must not start the decoder.
func TestLaunchWaitsForRescan(t *testing.T) {
	m := &aircraftManager{cfg: &agentcfg.Config{DataDir: t.TempDir()}, rescanning: true}
	if err := m.launchLocked(); err != nil {
		t.Fatal(err)
	}
	if m.sup != nil {
		t.Fatal("decoder was started mid-rescan")
	}
}
