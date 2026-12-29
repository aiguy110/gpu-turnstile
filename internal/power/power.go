// Package power tells a volatile node (ROADMAP §5.4) when its machine runs on
// battery and when it is about to sleep or shut down. It needs Linux: sysfs for
// the battery, systemd-logind for the rest.
package power

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/nodes"
)

const supplies = "/sys/class/power_supply"

// batteryPoll is how often the power supply is read. Two readings in a row must
// say battery, so that moving to another socket does not stop jobs.
const batteryPoll = 5 * time.Second

// Watcher keeps Availability up to date.
type Watcher struct {
	Availability *nodes.Availability
	Log          *slog.Logger

	dir  string        // "" means supplies
	poll time.Duration // 0 means batteryPoll
}

// Run watches until ctx is done. Availability knows about the battery once
// started closes.
func (w *Watcher) Run(ctx context.Context, started chan<- struct{}) {
	var wg sync.WaitGroup
	defer wg.Wait()
	on := w.onBattery(false)
	w.Availability.SetBattery(on)
	close(started)
	wg.Go(func() { w.watchSleep(ctx) })
	poll := w.poll
	if poll == 0 {
		poll = batteryPoll
	}
	tick := time.NewTicker(poll)
	defer tick.Stop()
	last := on
	for {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		now := w.onBattery(last)
		if next := now && last; next != on {
			on = next
			w.Log.Info("power supply changed", "on_battery", on)
			w.Availability.SetBattery(on)
		}
		last = now
	}
}

// onBattery reads the power supply; it returns last if it cannot.
func (w *Watcher) onBattery(last bool) bool {
	dir := w.dir
	if dir == "" {
		dir = supplies
	}
	s, err := read(dir)
	if err != nil {
		w.Log.Warn("read the power supply", "err", err)
		return last
	}
	return s.onBattery()
}

// HasBattery reports whether the machine itself can run on a battery.
func HasBattery() (bool, error) {
	s, err := read(supplies)
	return s.battery, err
}

type supply struct {
	battery     bool // there is one, for the machine rather than e.g. a mouse
	discharging bool
	online      bool // some external source delivers power
	offline     bool // some external source does not
}

func (s supply) onBattery() bool {
	return s.battery && !s.online && (s.offline || s.discharging)
}

func read(dir string) (s supply, err error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	for _, e := range entries {
		attr := func(name string) string {
			raw, _ := os.ReadFile(filepath.Join(dir, e.Name(), name))
			return strings.TrimSpace(string(raw))
		}
		if attr("scope") == "Device" {
			continue
		}
		switch attr("type") {
		case "":
		case "Battery":
			if attr("present") == "0" {
				continue
			}
			s.battery = true
			s.discharging = s.discharging || attr("status") == "Discharging"
		case "UPS":
		default: // Mains, USB, Wireless
			switch attr("online") {
			case "", "0":
				s.offline = true
			default:
				s.online = true
			}
		}
	}
	return s, nil
}
