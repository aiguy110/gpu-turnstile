package nodes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// ErrUnauthorized means the controller rejected the node name or token.
// Retrying cannot fix that, so Agent.Run stops.
var ErrUnauthorized = errors.New("controller rejected the node name or token")

const (
	probeTimeout  = 10 * time.Second
	probeRetryMin = 30 * time.Second
	probeRetryMax = 10 * time.Minute
	retryMin      = 2 * time.Second
	retryMax      = time.Minute
)

// Agent reports a node's inventory to the controller. It probes the GPUs once
// at startup and reports that cached inventory on every heartbeat: polling
// NVML keeps a hybrid laptop's discrete GPU from suspending (ROADMAP §5.4).
// Only a failed probe is retried, with backoff.
type Agent struct {
	Controller string // controller base URL
	Name       string // node name in the controller config
	Token      string // that node's token
	Hostname   string
	Version    string
	Probe      func(context.Context) ([]node.GPUInfo, error)
	// Runtime and Jobs report the node's jobs, at once when a status changes.
	// Empty and nil on a node that does not run jobs.
	Runtime string
	Jobs    *Reconciler
	// Availability makes it a volatile node, which is reported as such; nil on
	// a machine that neither sleeps nor runs on battery.
	Availability *Availability
	// Reported is called after every report the controller took; nil for none.
	Reported func()
	Client   *http.Client // nil uses a client with a 30 s timeout
	Log      *slog.Logger

	now   func() time.Time
	sleep func(context.Context, time.Duration) error
}

// Run reports until ctx is done (returning nil) or the controller rejects
// the node's credentials (returning an error wrapping ErrUnauthorized).
// Network errors and other failed reports are retried with capped backoff.
func (a *Agent) Run(ctx context.Context) error {
	if a.Client == nil {
		a.Client = &http.Client{Timeout: 30 * time.Second}
	}
	if a.Log == nil {
		a.Log = slog.Default()
	}
	if a.now == nil {
		a.now = time.Now
	}
	var wake <-chan struct{}
	if a.Jobs != nil {
		wake = a.Jobs.Wake()
	}
	if a.sleep == nil {
		a.sleep = func(ctx context.Context, d time.Duration) error {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			select {
			case <-wake:
				return nil
			case <-a.Availability.changes():
				return nil
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return nil
				}
				return ctx.Err()
			}
		}
	}
	gpus, probeErr := a.probe(ctx)
	probeDelay := probeRetryMin
	nextProbe := a.now().Add(probeDelay)
	var backoff time.Duration
	connected := false
	for {
		rep := Report{Hostname: a.Hostname, Version: a.Version, GPUs: gpus, Runtime: a.Runtime, Jobs: []JobStatus{},
			Volatile: a.Availability != nil, Unavailable: a.Availability.unavailable()}
		if a.Jobs != nil {
			rep.DesiredRevision, rep.Jobs = a.Jobs.Status()
			rep.Caches, rep.DiskFreeMB = a.Jobs.Capacity()
			rep.Inputs, rep.Ports, rep.SharesGPU = a.Jobs.TakesInputs(), a.Jobs.ServesPorts(), a.Jobs.SharesGPU()
		}
		if probeErr != nil {
			rep.GPUs, rep.ProbeError = []node.GPUInfo{}, probeErr.Error()
		}
		a.Availability.reporting(rep)
		heartbeat, err := a.report(ctx, rep)
		var wait time.Duration
		switch {
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, ErrUnauthorized):
			return err
		case err != nil:
			backoff = min(max(2*backoff, retryMin), retryMax)
			a.Log.Warn("node report failed", "controller", a.Controller, "err", err, "retry_in", backoff)
			connected, wait = false, backoff
		default:
			if !connected {
				a.Log.Info("reporting to controller", "controller", a.Controller, "node", a.Name, "gpus", len(rep.GPUs), "heartbeat", heartbeat)
			}
			connected, backoff, wait = true, 0, heartbeat
			a.Availability.reported(rep)
			if a.Reported != nil {
				a.Reported()
			}
		}
		if a.sleep(ctx, wait) != nil {
			return nil
		}
		if probeErr != nil && !a.now().Before(nextProbe) {
			if gpus, probeErr = a.probe(ctx); probeErr != nil {
				probeDelay = min(2*probeDelay, probeRetryMax)
				nextProbe = a.now().Add(probeDelay)
			}
		}
	}
}

func (a *Agent) probe(ctx context.Context) ([]node.GPUInfo, error) {
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	gpus, err := a.Probe(pctx)
	if err != nil && pctx.Err() != nil {
		err = pctx.Err()
	}
	if err != nil {
		a.Log.Warn("GPU inventory probe failed", "err", err)
		return nil, err
	}
	a.Log.Info("GPU inventory", "gpus", len(gpus))
	return gpus, nil
}

// report PUTs rep and returns the heartbeat interval the controller asks for.
func (a *Agent) report(ctx context.Context, rep Report) (time.Duration, error) {
	body, err := json.Marshal(rep)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, nodeURL(a.Controller, a.Name), bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+a.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		var reply struct {
			HeartbeatS int `json:"heartbeat_s"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil {
			return 0, fmt.Errorf("decode controller reply: %w", err)
		}
		if reply.HeartbeatS < 1 {
			return 0, fmt.Errorf("controller asked for heartbeat_s %d", reply.HeartbeatS)
		}
		return time.Duration(reply.HeartbeatS) * time.Second, nil
	case http.StatusUnauthorized:
		return 0, fmt.Errorf("%w (node %q at %s)", ErrUnauthorized, a.Name, a.Controller)
	default:
		return 0, fmt.Errorf("controller replied %s: %s", resp.Status, bytes.TrimSpace(raw))
	}
}

// nodeURL is the controller's URL for the node called name.
func nodeURL(controller, name string) string {
	return strings.TrimRight(controller, "/") + "/nodes/" + url.PathEscape(name)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
