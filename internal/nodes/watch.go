package nodes

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// watchIdle is how long a stream may be silent before it counts as dead,
	// e.g. after the machine slept or changed networks.
	watchIdle = 3 * streamKeepalive
	// maxEvent bounds one line of the stream, and so one snapshot.
	maxEvent = 16 << 20
)

// Watcher follows a node's desired state on the controller.
type Watcher struct {
	Controller string // controller base URL
	Name       string // node name in the controller config
	Token      string // that node's token
	// Apply receives every snapshot, in order, including a repeat of the
	// current revision after a reconnect. It must not block: nothing is read
	// from the stream meanwhile.
	Apply func(Desired)
	// Connect opens a connection to a job port that the controller asked for.
	// It runs in a goroutine of its own, until the context of Run is done at the
	// latest. nil opens none.
	Connect func(context.Context, Connection)
	// Sample answers the controller's request id for a GPU memory sample, in a
	// goroutine of its own like Connect. nil answers none.
	Sample func(ctx context.Context, id int64)
	Client *http.Client // nil uses http.DefaultClient; must have no timeout
	Log    *slog.Logger

	idle  time.Duration // 0 means watchIdle
	sleep func(context.Context, time.Duration) error
}

// Run follows the stream until ctx is done, reconnecting with capped backoff.
// A lost stream leaves the last applied state in force.
func (w *Watcher) Run(ctx context.Context) {
	sleep := w.sleep
	if sleep == nil {
		sleep = sleepCtx
	}
	last := int64(-1) // nothing received yet
	var backoff time.Duration
	for {
		received, err := w.stream(ctx, &last)
		if ctx.Err() != nil {
			return
		}
		// Warn once per outage; the retries of a long one are debug noise.
		level := slog.LevelDebug
		if received || backoff == 0 {
			level = slog.LevelWarn
		}
		if received {
			backoff = 0
		}
		backoff = min(max(2*backoff, retryMin), retryMax)
		w.Log.Log(ctx, level, "desired-state stream lost", "controller", w.Controller, "err", err, "retry_in", backoff)
		if sleep(ctx, backoff) != nil {
			return
		}
	}
}

// stream follows one connection until it ends, updating last to the newest
// revision applied. received reports whether it delivered a snapshot.
func (w *Watcher) stream(ctx context.Context, last *int64) (received bool, err error) {
	run := ctx // connections outlive the stream
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := w.idle
	if idle == 0 {
		idle = watchIdle
	}
	watchdog := time.AfterFunc(idle, func() { cancel(fmt.Errorf("no data for %s", idle)) })
	defer watchdog.Stop()
	defer func() {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, nodeURL(w.Controller, w.Name)+"/desired", nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+w.Token)
	req.Header.Set("Accept", "text/event-stream")
	if *last >= 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(*last, 10))
	}
	client := w.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return false, fmt.Errorf("controller replied %s: %s", resp.Status, bytes.TrimSpace(raw))
	}

	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, maxEvent)
	var event, data string
	for lines.Scan() {
		watchdog.Reset(idle)
		line := lines.Text()
		if line != "" {
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				event = value
			case "data":
				data = value // the controller sends each event's data on one line
			}
			continue
		}
		switch event {
		case "connect":
			c, err := decodeConnection(data)
			if err != nil {
				return received, err
			}
			if w.Connect != nil {
				go w.Connect(run, c)
			}
		case "gpu_memory":
			var s sampleRequest
			if err := json.Unmarshal([]byte(data), &s); err != nil {
				return received, fmt.Errorf("decode GPU memory request: %w", err)
			}
			if w.Sample != nil {
				go w.Sample(run, s.ID)
			}
		case "desired":
			var d Desired
			if err := json.Unmarshal([]byte(data), &d); err != nil {
				return received, fmt.Errorf("decode desired state: %w", err)
			}
			if d.Revision != *last {
				w.Log.Info("desired state", "revision", d.Revision, "jobs", len(d.Jobs))
			}
			w.Apply(d)
			*last, received = d.Revision, true
		}
		event, data = "", ""
	}
	if err := lines.Err(); err != nil {
		return received, err
	}
	return received, errors.New("controller closed the stream")
}
