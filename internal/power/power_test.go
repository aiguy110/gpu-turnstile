package power

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/godbus/dbus/v5"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// setSupplies fills a sysfs directory; each supply is "name attr=value ...".
func setSupplies(t *testing.T, dir string, supplies ...string) {
	t.Helper()
	for _, s := range supplies {
		f := strings.Split(s, " ")
		os.MkdirAll(filepath.Join(dir, f[0]), 0o755)
		for _, a := range f[1:] {
			k, v, _ := strings.Cut(a, "=")
			if err := os.WriteFile(filepath.Join(dir, f[0], k), []byte(strings.ReplaceAll(v, "_", " ")+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestOnBattery(t *testing.T) {
	const mouse = "hid type=Battery scope=Device status=Discharging"
	for _, c := range []struct {
		name             string
		supplies         []string
		battery, running bool
	}{
		{"desktop", nil, false, false},
		{"desktop with a wireless mouse", []string{mouse}, false, false},
		{"desktop with an empty USB-C port", []string{"ucsi type=USB online=0"}, false, false},
		{"plugged in", []string{"AC type=Mains online=1", "BAT0 type=Battery status=Charging", mouse}, true, false},
		{"plugged in, charge limit", []string{"AC type=Mains online=1", "BAT0 type=Battery status=Not_charging"}, true, false},
		{"weak charger", []string{"AC type=Mains online=1", "BAT0 type=Battery status=Discharging"}, true, false},
		{"USB-C charger", []string{"AC type=Mains online=0", "ucsi type=USB online=1", "BAT0 type=Battery status=Charging"}, true, false},
		{"just unplugged", []string{"AC type=Mains online=0", "BAT0 type=Battery status=Full"}, true, true},
		{"only a battery reported", []string{"BAT0 type=Battery status=Discharging"}, true, true},
		{"battery taken out", []string{"AC type=Mains online=0", "BAT0 type=Battery present=0"}, false, false},
	} {
		dir := t.TempDir()
		setSupplies(t, dir, c.supplies...)
		s, err := read(dir)
		if err != nil || s.battery != c.battery || s.onBattery() != c.running {
			t.Errorf("%s: battery %v, running on it %v, %v", c.name, s.battery, s.onBattery(), err)
		}
	}
	if s, err := read(filepath.Join(t.TempDir(), "none")); err != nil || s.onBattery() {
		t.Errorf("without sysfs: %+v, %v", s, err)
	}
}

// agent reports a's state to a controller that records it.
func agent(t *testing.T, a *nodes.Availability) *atomic.Value {
	var last atomic.Value
	last.Store("never reported")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rep nodes.Report
		json.NewDecoder(r.Body).Decode(&rep)
		last.Store(rep.Unavailable)
		io.WriteString(w, `{"heartbeat_s":60}`)
	}))
	t.Cleanup(srv.Close)
	ag := &nodes.Agent{Controller: srv.URL, Name: "n", Availability: a, Log: quiet,
		Probe: func(context.Context) ([]node.GPUInfo, error) { return nil, nil }}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); ag.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return &last
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func run(t *testing.T, w *Watcher) {
	ctx, cancel := context.WithCancel(context.Background())
	started, done := make(chan struct{}), make(chan struct{})
	go func() { defer close(done); w.Run(ctx, started) }()
	t.Cleanup(func() { cancel(); <-done })
	<-started
}

func TestBatteryReported(t *testing.T) {
	t.Setenv("DBUS_SYSTEM_BUS_ADDRESS", "unix:path="+filepath.Join(t.TempDir(), "none"))
	dir := t.TempDir()
	setSupplies(t, dir, "AC type=Mains online=0", "BAT0 type=Battery status=Discharging")
	a := nodes.NewAvailability()
	run(t, &Watcher{Availability: a, Log: quiet, dir: dir, poll: 5 * time.Millisecond})
	last := agent(t, a)
	eventually(t, "a report", func() bool { return last.Load() != "never reported" })
	if got := last.Load(); got != nodes.OnBattery {
		t.Errorf("first report = %q", got)
	}
	setSupplies(t, dir, "AC online=1")
	eventually(t, "power", func() bool { return last.Load() == "" })
	setSupplies(t, dir, "AC online=0")
	eventually(t, "battery", func() bool { return last.Load() == nodes.OnBattery })
}

// logind is a fake systemd-logind on a message bus of its own.
type logind struct {
	conn  *dbus.Conn
	locks chan *os.File // the reading end of each lock given out
}

func (l *logind) Inhibit(what, who, why, mode string) (dbus.UnixFD, *dbus.Error) {
	var p [2]int
	if what != "sleep:shutdown" || mode != "delay" {
		return 0, dbus.MakeFailedError(os.ErrInvalid)
	}
	if err := syscall.Pipe(p[:]); err != nil {
		return 0, dbus.MakeFailedError(err)
	}
	time.AfterFunc(100*time.Millisecond, func() { syscall.Close(p[1]) }) // sent by then
	l.locks <- os.NewFile(uintptr(p[0]), "lock")
	return dbus.UnixFD(p[1]), nil
}

func (l *logind) Get(iface, name string) (dbus.Variant, *dbus.Error) {
	return dbus.MakeVariant(uint64(5_000_000)), nil
}

func newLogind(t *testing.T) *logind {
	t.Helper()
	bin, err := exec.LookPath("dbus-daemon")
	if err != nil {
		t.Skip("no dbus-daemon")
	}
	cmd := exec.Command(bin, "--session", "--nofork", "--print-address")
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	addr, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DBUS_SYSTEM_BUS_ADDRESS", strings.TrimSpace(addr))
	conn, err := dbus.ConnectSystemBus()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	l := &logind{conn: conn, locks: make(chan *os.File, 9)}
	conn.Export(l, logindPath, logindManager)
	conn.Export(l, logindPath, "org.freedesktop.DBus.Properties")
	if _, err := conn.RequestName(logindName, 0); err != nil {
		t.Fatal(err)
	}
	return l
}

func (l *logind) lock(t *testing.T) *os.File {
	t.Helper()
	select {
	case f := <-l.locks:
		return f
	case <-time.After(5 * time.Second):
		t.Fatal("no lock was taken")
		return nil
	}
}

// The lock holds sleep up until the controller knows, and no longer; after
// waking up the node is available again and holds a new one.
func TestSleepAnnounced(t *testing.T) {
	l := newLogind(t)
	a := nodes.NewAvailability()
	run(t, &Watcher{Availability: a, Log: quiet, dir: t.TempDir()})
	lock := l.lock(t)
	last := agent(t, a)
	eventually(t, "a report", func() bool { return last.Load() == "" })
	for signal, reason := range map[string]string{"PrepareForSleep": nodes.GoingToSleep, "PrepareForShutdown": nodes.ShuttingDown} {
		l.conn.Emit(logindPath, logindManager+"."+signal, true)
		released := make(chan struct{})
		go func() { io.ReadAll(lock); close(released) }()
		select {
		case <-released:
		case <-time.After(4 * time.Second):
			t.Fatal("the lock is still held")
		}
		if got := last.Load(); got != reason {
			t.Errorf("the controller was told %q", got)
		}
		l.conn.Emit(logindPath, logindManager+"."+signal, false)
		lock = l.lock(t)
		eventually(t, "the node to be back", func() bool { return last.Load() == "" })
	}
}

// With nothing to save, a controller out of reach does not keep a laptop awake.
func TestSleepWithoutController(t *testing.T) {
	a := nodes.NewAvailability()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a.Leave(ctx, nodes.GoingToSleep)
	if ctx.Err() != nil {
		t.Error("held up")
	}
}
