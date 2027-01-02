package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/loopback"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
	"github.com/aiguy110/gpu-turnstile/internal/power"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// exitUnauthorized is node run's exit status when the controller rejects the
// node's credentials, so a service manager can stop restarting it
// (systemd: RestartPreventExitStatus=3).
const exitUnauthorized = 3

func cmdNode(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "inventory":
			return cmdNodeInventory(args[1:])
		case "join":
			return cmdNodeJoin(args[1:])
		case "rented":
			return cmdNodeRented(args[1:])
		case "run":
			return cmdNodeRun(args[1:])
		}
	}
	fmt.Fprint(os.Stderr, usage)
	return 2
}

func cmdNodeInventory(args []string) int {
	fs := flag.NewFlagSet("node inventory", flag.ContinueOnError)
	bin := fs.String("nvidia-smi", "", "path to nvidia-smi (default: resolve on PATH)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gpus, err := (node.NvidiaSMI{Bin: *bin}).Inventory(ctx)
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(gpus)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile node inventory:", err)
		return 1
	}
	return 0
}

// nodeDataDir is where the node called name keeps its files, by default when
// dir is empty.
func nodeDataDir(dir, name string) (string, error) {
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(home, ".local", "share", "turnstile", "node-jobs", name)
	}
	return filepath.Abs(dir)
}

// membership is what a node keeps after joining over iroh, next to its key.
type membership struct {
	Controller tunnel.Address `json:"controller"`
	Token      string         `json:"token"`
}

func irohKeyFile(dir string) string    { return filepath.Join(dir, "iroh", "node.key") }
func membershipFile(dir string) string { return filepath.Join(dir, "iroh", "controller.json") }

func cmdNodeJoin(args []string) int {
	fs := flag.NewFlagSet("node join", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "", "the node's --data-dir (default ~/.local/share/turnstile/node-jobs/<name>)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 1 {
		fs.Usage()
		return 2
	}
	text, err := fs.Arg(0), error(nil)
	if text == "" {
		text, err = promptSecret("Invite: ")
	}
	var name string
	if err == nil {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		name, err = nodeJoin(ctx, text, *dataDir)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile node join:", err)
		return 1
	}
	fmt.Fprintf(os.Stderr, "joined as node %s; now run turnstile node run --name %s\n", name, name)
	return 0
}

func nodeJoin(ctx context.Context, text, dataDir string) (name string, err error) {
	invite, err := tunnel.ParseInvite(text)
	if err != nil {
		return "", err
	}
	dir, err := nodeDataDir(dataDir, invite.Node)
	if err != nil {
		return "", err
	}
	key, err := tunnel.LoadKey(irohKeyFile(dir))
	if err != nil {
		return "", err
	}
	reply, err := tunnel.Join(ctx, key, invite)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(membership{Controller: invite.Controller, Token: reply.Token})
	if err != nil {
		return "", err
	}
	path := membershipFile(dir)
	if err := os.WriteFile(path+".tmp", raw, 0o600); err != nil {
		return "", err
	}
	return reply.Node, os.Rename(path+".tmp", path)
}

// joinedController returns the way to the controller that the node with the
// data directory dir joined, and its token.
func joinedController(dir string, port uint16, advertise []netip.AddrPort, log *slog.Logger) (*tunnel.Client, string, error) {
	raw, err := os.ReadFile(membershipFile(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, "", errors.New("pass --controller, or join one with turnstile node join")
	}
	if err != nil {
		return nil, "", err
	}
	var m membership
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, "", fmt.Errorf("%s: %w", membershipFile(dir), err)
	}
	key, err := tunnel.LoadKey(irohKeyFile(dir))
	if err != nil {
		return nil, "", err
	}
	return tunnel.NewClient(tunnel.ClientConfig{Key: key, Controller: m.Controller, Port: port, Advertise: advertise, Log: log}), m.Token, nil
}

// unauthorized is a transport over iroh. That the controller refuses the
// node's key means the same as that it refuses its token.
type unauthorized struct{ http.RoundTripper }

func (t unauthorized) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(req)
	if errors.Is(err, tunnel.ErrRefused) {
		err = fmt.Errorf("%w: %w", nodes.ErrUnauthorized, err)
	}
	return resp, err
}

// overIroh makes transports that reach the controller through client.
func overIroh(client *tunnel.Client) func(*http.Transport) http.RoundTripper {
	return func(t *http.Transport) http.RoundTripper { return unauthorized{client.Transport(t)} }
}

// clientsVia returns what a node uses over via: clients for short requests and
// for streams, and the transport for connections to job ports.
func clientsVia(via func(*http.Transport) http.RoundTripper) (requests, streams *http.Client, tunnels http.RoundTripper) {
	streams = &http.Client{Transport: via(http.DefaultTransport.(*http.Transport))}
	requests = &http.Client{Transport: streams.Transport, Timeout: 30 * time.Second}
	return requests, streams, via(portfwd.TunnelTransport(10 * time.Second))
}

// nodeReconciler prepares the node to run job containers with runtime.
func nodeReconciler(results *nodes.Results, runtime, dataDir string, volatile bool, devices []string, smi node.NvidiaSMI, caches map[string]types.CacheCfg, log *slog.Logger) (*nodes.Reconciler, error) {
	if len(devices) == 0 {
		log.Warn("no --device: job containers get no GPU")
	}
	if err := resolveCaches(caches); err != nil {
		return nil, err
	}
	for name, c := range caches {
		if err := os.MkdirAll(c.Path, 0o755); err != nil {
			return nil, fmt.Errorf("cache %s: %w", name, err)
		}
	}
	store, err := blobs.Open(filepath.Join(dataDir, "blobs"))
	if err != nil {
		return nil, fmt.Errorf("blob store: %w", err)
	}
	log.Info("running jobs", "runtime", runtime, "data", dataDir, "devices", devices, "caches", len(caches))
	cfg := nodes.ReconcilerConfig{
		Node: results.Name, Exec: node.CLI{Bin: runtime}, Dir: dataDir, Devices: devices, Caches: caches, Results: results, Blobs: store, Volatile: volatile, Log: log,
	}
	if len(devices) > 0 {
		cfg.VRAM = smi
	}
	return nodes.NewReconciler(cfg)
}

// parseCache parses a --cache value, NAME=PATH[:ro].
func parseCache(v string) (string, types.CacheCfg, error) {
	name, path, ok := strings.Cut(v, "=")
	if !ok || name == "" || path == "" {
		return "", types.CacheCfg{}, fmt.Errorf("want NAME=PATH or NAME=PATH:ro")
	}
	path, readOnly := strings.CutSuffix(path, ":ro")
	return name, types.CacheCfg{Path: path, ReadOnly: readOnly}, nil
}

// flagSet reports whether name was given on the command line.
func flagSet(fs *flag.FlagSet, name string) (set bool) {
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}

func cmdNodeRun(args []string) int {
	fs := flag.NewFlagSet("node run", flag.ContinueOnError)
	controller := fs.String("controller", "", "controller base URL (default: the controller joined with turnstile node join)")
	name := fs.String("name", "", "this node's name in the controller's nodes: config (required)")
	tokenFile := fs.String("token-file", "", "file holding the node token (default: $TURNSTILE_NODE_TOKEN)")
	runtime := fs.String("runtime", "", "container runtime to run jobs with, podman or docker (default: run no jobs)")
	dataDir := fs.String("data-dir", "", "directory for the node's state and job output (default ~/.local/share/turnstile/node-jobs/<name>)")
	listen := fs.String("listen", "", "loopback address to serve the controller's API and job ports on, e.g. 127.0.0.1:8080 (default: none)")
	volatile := fs.Bool("volatile", false, "this machine sleeps, runs on battery or roams (a laptop): it takes only jobs that tolerate interruption, only on external power; required, or --volatile=false, to run jobs on a machine with a battery")
	var devices []string
	fs.Func("device", "device given to every job container, e.g. nvidia.com/gpu=all (repeatable)", func(v string) error {
		devices = append(devices, v)
		return nil
	})
	caches := make(map[string]types.CacheCfg)
	fs.Func("cache", "shared cache jobs can mount, as `NAME=PATH[:ro]` (repeatable)", func(v string) error {
		name, c, err := parseCache(v)
		caches[name] = c
		return err
	})
	irohPort := fs.Uint("iroh-port", 0, "UDP port for iroh (default: any)")
	var advertise []netip.AddrPort
	fs.Func("iroh-advertise", "public `IP:PORT` forwarded to --iroh-port, offered for direct connections instead of this machine's own addresses (repeatable)", func(v string) error {
		a, err := netip.ParseAddrPort(v)
		advertise = append(advertise, a)
		return err
	})
	bin := fs.String("nvidia-smi", "", "path to nvidia-smi (default: resolve on PATH)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *irohPort > math.MaxUint16 || len(advertise) > tunnel.MaxAdvertised {
		fmt.Fprintf(os.Stderr, "turnstile node run: --iroh-port must be a UDP port, and --iroh-advertise given at most %d times\n", tunnel.MaxAdvertised)
		return 2
	}
	if fs.NArg() != 0 || *name == "" {
		fmt.Fprintln(os.Stderr, "turnstile node run: --name is required")
		fs.Usage()
		return 2
	}
	if *runtime != "" && !flagSet(fs, "volatile") {
		battery, err := power.HasBattery()
		if err != nil {
			fmt.Fprintln(os.Stderr, "turnstile node run:", err)
			return 1
		}
		if battery {
			fmt.Fprintln(os.Stderr, "turnstile node run: this machine has a battery: pass --volatile to let it run jobs while it has external power, or --volatile=false to treat it like any other")
			return 2
		}
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	dir, err := nodeDataDir(*dataDir, *name)
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile node run:", err)
		return 1
	}
	token := os.Getenv("TURNSTILE_NODE_TOKEN")
	var via func(*http.Transport) http.RoundTripper
	var slow func() string
	if *controller == "" {
		var client *tunnel.Client
		client, token, err = joinedController(dir, uint16(*irohPort), advertise, log)
		if err != nil {
			fmt.Fprintln(os.Stderr, "turnstile node run:", err)
			return 2
		}
		defer client.Close()
		*controller, slow = tunnel.BaseURL, client.SlowTransfers
		via = overIroh(client)
	}
	if *tokenFile != "" {
		raw, err := os.ReadFile(*tokenFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "turnstile node run:", err)
			return 1
		}
		token = string(raw)
	}
	token = strings.TrimSpace(token)
	if token == "" {
		fmt.Fprintln(os.Stderr, "turnstile node run: no node token: set TURNSTILE_NODE_TOKEN or pass --token-file")
		return 2
	}
	hostname, err := os.Hostname()
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile node run:", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var requests, streams *http.Client // nil: the defaults
	var tunnels http.RoundTripper
	if via != nil {
		requests, streams, tunnels = clientsVia(via)
	}
	agent := &nodes.Agent{
		Controller: *controller,
		Name:       *name,
		Token:      token,
		Hostname:   hostname,
		Version:    version,
		Probe: func(ctx context.Context) ([]node.GPUInfo, error) {
			return jobGPUs(ctx, node.NvidiaSMI{Bin: *bin}, devices)
		},
		Client: requests,
		Log:    log,
	}
	var connect func(context.Context, nodes.Connection)
	var sample func(context.Context, int64)
	apply := func(d nodes.Desired) {
		if len(d.Jobs) > 0 {
			log.Warn("ignoring jobs: this node runs none without --runtime", "jobs", len(d.Jobs))
		}
	}
	if *listen != "" {
		ln, err := loopback.Listen(*listen)
		if err != nil {
			fmt.Fprintln(os.Stderr, "turnstile node run: --listen:", err)
			return 1
		}
		access, err := loopback.New(*controller, token, filepath.Join(dir, "loopback", "ports.json"), via, log)
		if err != nil {
			fmt.Fprintln(os.Stderr, "turnstile node run: --listen:", err)
			return 1
		}
		log.Info("loopback access", "addr", ln.Addr().String(), "controller", *controller)
		done := make(chan struct{})
		go func() { defer close(done); access.Run(ctx, ln) }()
		defer func() { stop(); <-done }()
	}
	if *volatile {
		agent.Availability = nodes.NewAvailability()
		watcher := &power.Watcher{Availability: agent.Availability, Log: log}
		started, done := make(chan struct{}), make(chan struct{})
		go func() { defer close(done); watcher.Run(ctx, started) }()
		defer func() { stop(); <-done }()
		<-started // the first report has to be right
	}
	if *runtime != "" {
		results := &nodes.Results{Controller: *controller, Name: *name, Token: token, Client: streams, Tunnels: tunnels, Slow: slow}
		rec, err := nodeReconciler(results, *runtime, dir, *volatile, devices, node.NvidiaSMI{Bin: *bin}, caches, log)
		if err != nil {
			fmt.Fprintln(os.Stderr, "turnstile node run:", err)
			return 1
		}
		agent.Runtime, agent.Jobs, apply, connect, sample = *runtime, rec, rec.Apply, rec.Connect, rec.SendGPUMemory
		done := make(chan struct{})
		go func() { defer close(done); rec.Run(ctx) }()
		defer func() { stop(); <-done }() // job states are on disk by then
	}
	// The agent decides when to stop (the watcher only retries), so it runs in
	// the foreground.
	watcher := &nodes.Watcher{Controller: *controller, Name: *name, Token: token, Apply: apply, Connect: connect, Sample: sample, Client: streams, Log: log}
	go watcher.Run(ctx)
	if err := agent.Run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "turnstile node run:", err)
		if errors.Is(err, nodes.ErrUnauthorized) {
			fmt.Fprintln(os.Stderr, "check --name and the token against the controller's nodes: config; over iroh, join again with a new invite")
			return exitUnauthorized
		}
		return 1
	}
	return 0
}
