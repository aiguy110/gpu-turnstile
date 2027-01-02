package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	// Images often lack root certificates, without which neither a relay nor
	// vast.ai could be reached. Used only where the system has none.
	_ "golang.org/x/crypto/x509roots/fallback"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
	"github.com/aiguy110/gpu-turnstile/internal/vast"
)

// inviteEnv holds the invite of a rented machine.
const inviteEnv = "TURNSTILE_INVITE"

// cmdNodeRented is the entrypoint of a rented container. It is the node that
// runs the one job the machine was rented for, and however that ends, it
// destroys the machine: nothing else here would stop its cost.
func cmdNodeRented(args []string) int {
	flags := flag.NewFlagSet("node rented", flag.ContinueOnError)
	r := rentedLife{invite: os.Getenv(inviteEnv)}
	flags.DurationVar(&r.life, "max-life", 0, "destroy the machine this long after the first start (required)")
	flags.DurationVar(&r.lost, "lost-after", 10*time.Minute, "destroy the machine after this long without contact to the controller")
	flags.StringVar(&r.dataDir, "data-dir", "", "directory for the node's state and job output (default ~/.local/share/turnstile/node-jobs/<name>)")
	err := flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	self, selfErr := vast.NewSelf(os.Getenv)
	if selfErr != nil {
		fmt.Fprintln(os.Stderr, "turnstile node rented:", selfErr)
		return 2
	}
	r.log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	r.inventory = node.NvidiaSMI{}.Inventory
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err == nil && flags.NArg() > 0 {
		err = fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if err == nil {
		err, _ = r.run(ctx)
	}
	r.log.Warn("destroying this machine", "reason", err)
	destroy(context.Background(), self, r.log)
	return 1
}

// destroy asks for the machine's end until that comes, or ctx is done.
func destroy(ctx context.Context, self vast.Self, log *slog.Logger) {
	wait := 2 * time.Second
	for ctx.Err() == nil {
		dctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := self.Destroy(dctx)
		cancel()
		if err == nil {
			log.Info("vast.ai accepted the request to destroy this machine")
		} else {
			log.Error("destroy this machine", "err", err, "retry_in", wait)
		}
		pause(ctx, wait)
		wait = min(2*wait, time.Minute)
	}
}

// pause waits for d or until ctx is done.
func pause(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// rentedLife is a rented machine's time as a node.
type rentedLife struct {
	invite     string
	dataDir    string
	life, lost time.Duration
	inventory  func(context.Context) ([]node.GPUInfo, error)
	log        *slog.Logger
}

// run is a node until there is a reason to destroy the machine, which it
// returns, with the job killed. It does not wait for the rest of the node to
// end, which could take long or fail; stopped closes when it has.
func (r rentedLife) run(ctx context.Context) (why error, stopped <-chan struct{}) {
	done := make(chan struct{})
	fail := func(err error) (error, <-chan struct{}) {
		close(done)
		return err, done
	}
	if r.life <= 0 || r.lost <= 0 {
		return fail(errors.New("--max-life and --lost-after must be positive"))
	}
	invite, err := tunnel.ParseInvite(r.invite)
	if err != nil {
		return fail(fmt.Errorf("$%s: %w", inviteEnv, err))
	}
	dir, err := nodeDataDir(r.dataDir, invite.Node)
	if err != nil {
		return fail(err)
	}
	left, err := timeLeft(filepath.Join(dir, "rental", "started"), r.life, time.Now())
	if err != nil {
		return fail(err)
	}
	// The job must not get what controls the machine.
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == inviteEnv || name == vast.KeyEnv
	})
	jobs, err := node.NewProcesses(filepath.Join(dir, "logs"), env)
	if err != nil {
		return fail(err)
	}
	defer jobs.Close()

	ctx, cancel := context.WithCancelCause(ctx)
	deadline := time.AfterFunc(left, func() { cancel(fmt.Errorf("its time is up (--max-life %s)", r.life)) })
	defer deadline.Stop()
	contact := time.AfterFunc(r.lost, func() { cancel(fmt.Errorf("no contact to the controller for %s", r.lost)) })
	defer contact.Stop()
	r.log.Info("rented machine started", "node", invite.Node, "version", version, "time_left", left.Round(time.Second), "lost_after", r.lost)
	go func() {
		defer close(done)
		cancel(r.serve(ctx, invite.Node, dir, jobs, contact))
	}()
	<-ctx.Done()
	return context.Cause(ctx), done
}

// timeLeft returns what is left of life, which began when the file path was
// written: now, if there is none. The container may restart.
func timeLeft(path string, life time.Duration, now time.Time) (time.Duration, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return 0, err
		}
		if err := os.WriteFile(path+".tmp", []byte(now.UTC().Format(time.RFC3339Nano)), 0o600); err != nil {
			return 0, err
		}
		return life, os.Rename(path+".tmp", path)
	}
	if err != nil {
		return 0, err
	}
	started, err := time.Parse(time.RFC3339Nano, string(raw))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}
	return min(life, life-now.Sub(started)), nil
}

// serve joins the controller as the node called name and runs the job it sends,
// until ctx is done or the controller refuses this node. Each report puts
// contact off.
func (r rentedLife) serve(ctx context.Context, name, dir string, jobs *node.Processes, contact *time.Timer) error {
	_, err := os.Stat(membershipFile(dir))
	for wait := 2 * time.Second; err != nil; wait = min(2*wait, 30*time.Second) {
		_, err = nodeJoin(ctx, r.invite, dir)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, tunnel.ErrRefused):
			return err
		case err != nil:
			r.log.Warn("join the controller", "err", err, "retry_in", wait)
			pause(ctx, wait)
		}
	}
	client, token, err := joinedController(dir, 0, nil, r.log)
	if err != nil {
		return err
	}
	defer client.Close()
	hostname, err := os.Hostname()
	if err != nil {
		return err
	}
	store, err := blobs.Open(filepath.Join(dir, "blobs"))
	if err != nil {
		return err
	}
	requests, streams, tunnels := clientsVia(overIroh(client))
	rec, err := nodes.NewReconciler(nodes.ReconcilerConfig{
		Node: name, Exec: jobs, Dir: dir, Blobs: store, Log: r.log,
		Results: &nodes.Results{Controller: tunnel.BaseURL, Name: name, Token: token, Client: streams, Tunnels: tunnels, Slow: client.SlowTransfers},
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	reconciled := make(chan struct{})
	go func() { defer close(reconciled); rec.Run(ctx) }()
	defer func() { cancel(); <-reconciled }()
	watcher := &nodes.Watcher{Controller: tunnel.BaseURL, Name: name, Token: token, Apply: rec.Apply, Connect: rec.Connect, Client: streams, Log: r.log}
	go watcher.Run(ctx)
	agent := &nodes.Agent{
		Controller: tunnel.BaseURL, Name: name, Token: token, Hostname: hostname, Version: version,
		Probe: r.inventory, Runtime: "process", Jobs: rec, Client: requests, Log: r.log,
		Reported: func() { contact.Reset(r.lost) },
	}
	return agent.Run(ctx)
}
