package main

// aircraftManager owns everything about the receiver: the supervised dump1090
// child, the adaptive gain loop, and the snapshots shipped to the backend.
//
// It is the ADS-B counterpart of the pager agent's readerManager, and plays
// the same three roles — wsclient.ConfigApplier, status provider, and stats
// provider — so the shared WS client needs no knowledge of what kind of node
// it is running on.

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/agentcfg"
	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/autogain"
	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/decoder"
	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/decoderjson"
	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/sdrppm"
	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/supervise"
	"github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/wsclient"
)

const (
	// componentName is the supervised child's name. The staff UI keys its
	// restart button on this exact string.
	componentName = "dump1090"

	// decoderSwapSettle is how long to wait after killing the decoder before
	// starting the replacement, so the USB device is released first. Same
	// rationale as the pager agent's reader swap: without it the new process
	// hits "usb_claim_interface error" and crash-loops.
	decoderSwapSettle = 1500 * time.Millisecond
)

type aircraftManager struct {
	rootCtx context.Context
	cfg     *agentcfg.Config
	reader  *decoderjson.Reader

	mu        sync.Mutex
	sup       *supervise.Supervisor
	supCancel context.CancelFunc
	applied   wsclient.AdsbConfig
	hasConfig bool

	// gain is the autogain controller, non-nil only while gain is "auto".
	gain *autogain.Controller

	// measuredPPM is the dongle's crystal error as measured at startup, used
	// only when the backend has pushed no explicit ppm. nil until measured (or
	// if the measurement failed, which is not an error worth stopping for).
	measuredPPM *int

	// statsMu guards the figures the heartbeat reads, which are written by the
	// snapshot loop on a different goroutine.
	statsMu   sync.Mutex
	lastStats wsclient.AdsbStats

	rescanMu sync.Mutex
	// rescanning is set (under mu) while Rescan has the decoder stopped and
	// rtl_test holds the dongle. A config push or gain move in that window
	// only records its change; Rescan's own relaunch picks it up. Without this
	// a push mid-rescan started dump1090 on a device rtl_test still held.
	rescanning bool
}

// gainFile holds the gain the autogain loop last moved to, so a restart or a
// self-update resumes there instead of walking down from maximum again (a
// search that takes the best part of an hour at one step per five minutes).
const gainFile = "autogain.json"

// maxPlausiblePPM bounds a ppm correction. Real dongles are within a few tens;
// anything wider is a typo or a bad push and would detune the receiver.
const maxPlausiblePPM = 100

func (m *aircraftManager) gainPath() string { return filepath.Join(m.cfg.DataDir, gainFile) }

// loadGain returns the remembered gain, or nil when there is none or it is
// not a sane value.
func (m *aircraftManager) loadGain() *float64 {
	b, err := os.ReadFile(m.gainPath())
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log.Printf("autogain: read remembered gain: %v", err)
		}
		return nil
	}
	var v struct {
		GainDB float64 `json:"gainDb"`
	}
	if json.Unmarshal(b, &v) != nil || math.IsNaN(v.GainDB) || v.GainDB < 0 || v.GainDB > autogain.StartGain {
		return nil
	}
	log.Printf("autogain: resuming at remembered %.1f dB", v.GainDB)
	return &v.GainDB
}

// saveGain remembers g. Failure only costs a slower search after a restart.
func (m *aircraftManager) saveGain(g float64) {
	b, _ := json.Marshal(map[string]float64{"gainDb": g})
	tmp := m.gainPath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		log.Printf("autogain: remember gain: %v", err)
		return
	}
	if err := os.Rename(tmp, m.gainPath()); err != nil {
		log.Printf("autogain: remember gain: %v", err)
	}
}

// sanePosition returns lat/lon only when both are real coordinates.
func sanePosition(lat, lon *float64) (*float64, *float64) {
	if lat == nil || lon == nil {
		return nil, nil
	}
	if math.IsNaN(*lat) || math.IsNaN(*lon) || *lat < -90 || *lat > 90 || *lon < -180 || *lon > 180 {
		log.Printf("decoder: ignoring impossible antenna position %s,%s",
			strconv.FormatFloat(*lat, 'f', -1, 64), strconv.FormatFloat(*lon, 'f', -1, 64))
		return nil, nil
	}
	return lat, lon
}

func newAircraftManager(ctx context.Context, cfg *agentcfg.Config) *aircraftManager {
	return &aircraftManager{
		rootCtx: ctx,
		cfg:     cfg,
		reader:  decoderjson.NewReader(cfg.JSONDir),
	}
}

// Apply renders the decoder launch script for cfg and (re)starts it.
func (m *aircraftManager) Apply(cfg wsclient.AdsbConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.applied = cfg
	m.hasConfig = true
	return m.launchLocked()
}

// ApplyBoot applies the boot config only if nothing has been applied yet.
//
// The boot launch happens on a background goroutine, because it waits on a ppm
// measurement that holds the dongle for up to a minute. That leaves a window in
// which the backend can push a real config first, and applying the boot copy
// afterwards would quietly roll it back to whatever was on disk at startup.
// Reports whether it actually applied.
func (m *aircraftManager) ApplyBoot(cfg wsclient.AdsbConfig) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hasConfig {
		return false, nil
	}
	m.applied = cfg
	m.hasConfig = true
	return true, m.launchLocked()
}

// launchLocked builds the decoder params from the applied config and restarts
// the supervisor. Caller must hold m.mu.
func (m *aircraftManager) launchLocked() error {
	if m.rescanning {
		// Rescan relaunches with m.applied once the measurement is done.
		return nil
	}
	cfg := m.applied

	fixed, auto, ok := decoder.ParseGain(cfg.Gain)
	if !ok {
		// Refuse rather than silently falling back: a typo'd gain that quietly
		// became maximum would be invisible until someone wondered why the
		// receiver was over-driven.
		log.Printf("decoder: ignoring unparseable gain %q; using decoder default", cfg.Gain)
		fixed, auto = nil, false
	}

	var gainDB *float64
	switch {
	case auto:
		// Adaptive: the controller always hands the decoder a concrete value,
		// so from dump1090's point of view gain is fixed and only the agent
		// knows it is being adapted.
		if m.gain == nil {
			m.gain = autogain.New(m.loadGain())
		}
		g := m.gain.Gain()
		gainDB = &g
	default:
		// Fixed (or default): tear down any controller so a later switch back
		// to "auto" starts its search fresh rather than from a stale state.
		if m.gain != nil {
			// Leaving auto: forget the remembered gain too, so a later switch
			// back searches fresh rather than resuming a stale value.
			if err := os.Remove(m.gainPath()); err != nil && !errors.Is(err, fs.ErrNotExist) {
				log.Printf("autogain: forget remembered gain: %v", err)
			}
		}
		m.gain = nil
		gainDB = fixed
	}

	// A staff-set ppm always wins: someone who typed a number meant it, and
	// silently overriding it with our own measurement would make the control
	// look broken. The measured value fills in only when nothing was pushed.
	ppm := cfg.Ppm
	if ppm == nil && m.measuredPPM != nil {
		ppm = m.measuredPPM
	}
	if ppm != nil && (*ppm < -maxPlausiblePPM || *ppm > maxPlausiblePPM) {
		v := max(-maxPlausiblePPM, min(maxPlausiblePPM, *ppm))
		log.Printf("decoder: ppm %d is outside +/-%d; using %d", *ppm, maxPlausiblePPM, v)
		ppm = &v
	}
	lat, lon := sanePosition(cfg.Lat, cfg.Lon)

	scriptPath, err := decoder.Write(m.cfg.DecoderDir(), decoder.Params{
		Bin:     m.cfg.Dump1090Bin,
		JSONDir: m.cfg.JSONDir,
		GainDB:  gainDB,
		PPM:     ppm,
		Lat:     lat,
		Lon:     lon,
	})
	if err != nil {
		return err
	}

	if lat == nil || lon == nil {
		// Worth saying out loud: without a position the decoder reports no
		// range at all, and the staff Data tab's range cards stay empty. The
		// backend requires a pin at creation, so this means something upstream
		// went wrong rather than an ordinary configuration choice.
		log.Printf("decoder: no antenna position in config — range statistics will be unavailable")
	}

	m.rebuildLocked(map[string]agentcfg.ComponentCfg{
		componentName: {
			Enabled: cfg.CaptureEnabled,
			Command: "bash",
			Args:    []string{scriptPath},
		},
	})
	return nil
}

// rebuildLocked swaps in a fresh supervisor: cancels the current one (killing
// the decoder), waits for the USB device to be released, then starts the new
// one. Caller must hold m.mu.
func (m *aircraftManager) rebuildLocked(comps map[string]agentcfg.ComponentCfg) {
	if m.supCancel != nil {
		m.supCancel()
		time.Sleep(decoderSwapSettle)
	}
	ctx, cancel := context.WithCancel(m.rootCtx)
	sup := supervise.New(m.cfg.DataDir, comps)
	sup.Start(ctx)
	m.sup = sup
	m.supCancel = cancel
}

// MeasurePPM measures the dongle's crystal error and remembers it.
//
// Blocking because rtl_test holds the dongle for the duration, so this runs
// BEFORE the decoder starts rather than alongside it. It returns as soon as the
// reading settles — about thirty seconds on a healthy dongle — and gives up at
// sdrppm.MeasureDur. A failure is logged and otherwise ignored: an uncorrected
// receiver still works, while refusing to start over a missing calibration
// would be a self-inflicted outage.
func (m *aircraftManager) MeasurePPM() {
	ppm, err := sdrppm.Measure(0, sdrppm.MeasureDur)
	if err != nil {
		// The previously measured value is deliberately KEPT, so this is only
		// "without a correction" on a node that never had one. Saying so
		// plainly matters: the old wording claimed the correction had been
		// dropped, which sent people looking for a fault that was not there.
		m.mu.Lock()
		had := m.measuredPPM
		m.mu.Unlock()
		if had != nil {
			log.Printf("ppm: measurement failed (%v); keeping the previous correction of %d", err, *had)
		} else {
			log.Printf("ppm: measurement failed (%v); running without a correction", err)
		}
		return
	}
	log.Printf("ppm: settled at %d for the attached SDR", ppm)
	m.mu.Lock()
	m.measuredPPM = &ppm
	m.mu.Unlock()
}

// StopDecoder tears the decoder down and waits for the dongle to come free.
//
// Used on the self-update path. It deliberately leaves hasConfig alone: the
// replacement agent reads the same persisted config on boot, and clearing it
// here would make the node look unconfigured for the length of the swap.
func (m *aircraftManager) StopDecoder() {
	m.mu.Lock()
	if m.supCancel != nil {
		m.supCancel()
		m.supCancel = nil
		m.sup = nil
	}
	m.mu.Unlock()
	// The kernel does not release the USB interface the instant the process
	// dies, and the next thing to run is a fresh agent opening the same device.
	time.Sleep(decoderSwapSettle)
}

// ResumeDecoder starts the decoder again after StopDecoder, for a self-update
// that failed after stopping it. A no-op when it is already running or nothing
// has been applied yet; launchLocked honours a config with capture switched
// off, so this cannot start a decoder that was meant to be stopped.
func (m *aircraftManager) ResumeDecoder() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.hasConfig || m.sup != nil {
		return nil
	}
	log.Printf("decoder: restarting after a self-update that did not complete")
	return m.launchLocked()
}

// Restart restarts the decoder component (staff "Restart" button).
func (m *aircraftManager) Restart(component string) error {
	m.mu.Lock()
	sup := m.sup
	m.mu.Unlock()
	if sup == nil {
		return nil
	}
	return sup.Restart(component)
}

// Rescan re-measures the dongle and restarts the decoder — the staff
// "Recheck SDR" action, for hardware that was replugged or swapped.
//
// The ppm is re-measured because a different dongle has a different crystal,
// so carrying the old figure over would apply one board's correction to
// another's. That makes this slow — tens of seconds — so it is single-flighted:
// two clicks must not interleave two teardowns of the same device.
func (m *aircraftManager) Rescan() error {
	if !m.rescanMu.TryLock() {
		return nil
	}
	defer m.rescanMu.Unlock()

	m.mu.Lock()
	configured := m.hasConfig
	m.mu.Unlock()
	if !configured {
		return nil
	}

	log.Printf("decoder: rescan — stopping the decoder, re-measuring ppm, then restarting it")

	// STOP THE DECODER FIRST. rtl_test opens the same device, and it cannot
	// while dump1090 holds it — the measurement failed every time with
	// "usb_claim_interface error -6", so the button re-measured nothing and
	// relaunched exactly as it was. MeasurePPM's own contract says it runs
	// before the decoder starts; only the boot path was honouring it.
	m.mu.Lock()
	m.rescanning = true
	if m.supCancel != nil {
		m.supCancel()
		m.supCancel = nil
		m.sup = nil
	}
	m.mu.Unlock()
	// Same settle the config swap uses: the kernel does not release the USB
	// interface the instant the process dies.
	time.Sleep(decoderSwapSettle)

	// Deliberately outside m.mu: the measurement holds the dongle for tens of
	// seconds, and blocking every status heartbeat behind it would make the node
	// look hung.
	m.MeasurePPM()

	m.mu.Lock()
	defer m.mu.Unlock()
	m.rescanning = false
	return m.launchLocked()
}

// Status reports the decoder component's state for the heartbeat.
//
// Unlike the pager agent, crashlooped and disabled are NOT flattened into
// "stopped": a decoder that keeps dying is a different problem from one that
// was deliberately turned off, and the staff drawer should be able to say so.
func (m *aircraftManager) Status() map[string]string {
	m.mu.Lock()
	sup := m.sup
	m.mu.Unlock()
	if sup == nil {
		return map[string]string{componentName: "stopped"}
	}
	out := map[string]string{}
	for name, st := range sup.Status() {
		out[name] = string(st)
	}
	if _, ok := out[componentName]; !ok {
		out[componentName] = "stopped"
	}
	return out
}

// Stats returns the latest decoder figures for the heartbeat.
func (m *aircraftManager) Stats() wsclient.AdsbStats {
	m.statsMu.Lock()
	defer m.statsMu.Unlock()
	return m.lastStats
}

func (m *aircraftManager) setStats(s wsclient.AdsbStats) {
	m.statsMu.Lock()
	m.lastStats = s
	m.statsMu.Unlock()
}

// feedEnabled reports whether snapshots should be uploaded.
func (m *aircraftManager) feedEnabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hasConfig && m.applied.FeedEnabled
}

// considerGain feeds one stats window to the autogain controller and restarts
// the decoder if it decided to move. No-op unless gain is "auto".
func (m *aircraftManager) considerGain(w *decoderjson.StatsWindow, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gain == nil {
		return
	}
	g, moved := m.gain.Consider(autogain.Sample{
		Messages:       w.Messages,
		StrongFraction: w.StrongFraction(),
	}, now)
	if !moved {
		return
	}
	m.saveGain(g)
	// The new gain is read back out of the controller by launchLocked.
	if err := m.launchLocked(); err != nil {
		log.Printf("autogain: restart after gain change failed: %v", err)
	}
}
