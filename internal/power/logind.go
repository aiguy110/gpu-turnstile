package power

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/godbus/dbus/v5"

	"github.com/aiguy110/gpu-turnstile/internal/nodes"
)

const (
	logindName    = "org.freedesktop.login1"
	logindPath    = "/org/freedesktop/login1"
	logindManager = logindName + ".Manager"
	logindRetry   = time.Minute
)

// watchSleep announces sleep and shutdown until ctx is done. A delay lock makes
// logind wait for that, up to its InhibitDelayMaxSec.
func (w *Watcher) watchSleep(ctx context.Context) {
	for warned := false; ; {
		began := time.Now()
		err := w.followLogind(ctx)
		w.Availability.Stay()
		if ctx.Err() != nil {
			return
		}
		if !warned || time.Since(began) > logindRetry {
			w.Log.Warn("cannot follow systemd-logind; sleep and shutdown are not announced until that works", "err", err)
			warned = true
		}
		select {
		case <-time.After(logindRetry):
		case <-ctx.Done():
			return
		}
	}
}

func (w *Watcher) followLogind(ctx context.Context) error {
	conn, err := dbus.ConnectSystemBus()
	if err != nil {
		return err
	}
	defer conn.Close()
	signals := make(chan *dbus.Signal, 16)
	conn.Signal(signals)
	for _, member := range []string{"PrepareForSleep", "PrepareForShutdown"} {
		err := conn.AddMatchSignalContext(ctx, dbus.WithMatchSender(logindName), dbus.WithMatchObjectPath(logindPath),
			dbus.WithMatchInterface(logindManager), dbus.WithMatchMember(member))
		if err != nil {
			return err
		}
	}
	logind := conn.Object(logindName, logindPath)
	limit, err := logind.GetProperty(logindManager + ".InhibitDelayMaxUSec")
	if err != nil {
		return err
	}
	us, ok := limit.Value().(uint64)
	if !ok {
		return fmt.Errorf("InhibitDelayMaxUSec is a %T", limit.Value())
	}
	delay := time.Duration(us) * time.Microsecond
	lock, err := inhibit(ctx, logind)
	if err != nil {
		return err
	}
	defer func() { lock.Close() }()
	w.Log.Info("announcing sleep and shutdown", "time_to_drain", delay)
	for {
		var s *dbus.Signal
		select {
		case s = <-signals:
		case <-conn.Context().Done():
			return fmt.Errorf("disconnected: %w", context.Cause(conn.Context()))
		case <-ctx.Done():
			return ctx.Err()
		}
		var starting bool
		if s == nil || dbus.Store(s.Body, &starting) != nil {
			continue
		}
		var reason string
		switch s.Name {
		case logindManager + ".PrepareForSleep":
			reason = nodes.GoingToSleep
		case logindManager + ".PrepareForShutdown":
			reason = nodes.ShuttingDown
		default:
			continue
		}
		if starting {
			began := time.Now()
			w.Log.Info("machine is " + reason)
			lctx, cancel := context.WithTimeout(ctx, delay)
			w.Availability.Leave(lctx, reason)
			w.Log.Info("letting it go", "took", time.Since(began).Round(time.Millisecond), "drained", lctx.Err() == nil)
			cancel()
			lock.Close()
			continue
		}
		w.Log.Info("machine is back, was " + reason)
		w.Availability.Stay()
		lock.Close()
		if lock, err = inhibit(ctx, logind); err != nil {
			return err
		}
	}
}

// inhibit takes a delay lock, held until the file is closed.
func inhibit(ctx context.Context, logind dbus.BusObject) (*os.File, error) {
	var fd dbus.UnixFD
	err := logind.CallWithContext(ctx, logindManager+".Inhibit", 0,
		"sleep:shutdown", "turnstile", "moving GPU jobs to another machine", "delay").Store(&fd)
	if err != nil {
		return nil, fmt.Errorf("take a delay lock: %w", err)
	}
	return os.NewFile(uintptr(fd), "logind lock"), nil
}
