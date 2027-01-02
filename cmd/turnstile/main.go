// Command turnstile is a single-GPU arbitration service: one priority queue
// for on-demand model servers, container jobs, and cooperative GPU leases.
// See internal/types/doc.go for the wiring and scheduling policy.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/activity"
	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/install"
	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/keys"
	"github.com/aiguy110/gpu-turnstile/internal/lease"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/proxy"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/rental"
	"github.com/aiguy110/gpu-turnstile/internal/router"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
	"github.com/aiguy110/gpu-turnstile/internal/types"
	"github.com/aiguy110/gpu-turnstile/internal/web"
	"github.com/aiguy110/gpu-turnstile/skills"

	"gopkg.in/yaml.v3"
)

// version is overridden at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	args := os.Args[1:]
	if len(args) > 0 {
		if cmd, ok := commands[args[0]]; ok {
			os.Exit(cmd(args[1:]))
		}
		if args[0] == "serve" {
			os.Args = append(os.Args[:1], args[1:]...)
		}
	}
	flag.Usage = func() { fmt.Fprint(flag.CommandLine.Output(), usage); flag.PrintDefaults() }
	configPath := flag.String("config", "config.yaml", "path to config file")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "turnstile %s: unknown command %q (run turnstile -h for commands)\n", version, flag.Arg(0))
		os.Exit(2)
	}

	if *showVersion {
		fmt.Printf("turnstile %s\n", version)
		return
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	if err := run(*configPath, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(configPath string, log *slog.Logger) error {
	cfg, err := loadConfig(configPath)
	if err != nil {
		return fmt.Errorf("config %q: %w", configPath, err)
	}

	// Construct the components (hub-and-spoke around internal/types).
	ks, err := keys.Open(cfg.KeysDB, cfg.Keys, cfg.AnonymousPriority, log)
	if err != nil {
		return fmt.Errorf("key database %q: %w", cfg.KeysDB, err)
	}
	defer ks.Close()
	if ok, err := ks.HasAdminPassword(); err != nil {
		return fmt.Errorf("key database %q: %w", cfg.KeysDB, err)
	} else if !ok {
		log.Warn("no admin password is set: the console cannot manage keys or show LLM activity; run turnstile admin passwd")
	}
	scfg := types.SchedulerConfig{
		TTL:            cfg.TTL,
		Preemption:     cfg.Preemption,
		Lease:          cfg.Lease,
		HistoryPath:    cfg.HistoryLog,
		DefaultMaxWait: time.Duration(cfg.DefaultMaxWaitSeconds) * time.Second,
		VRAMPoll:       time.Duration(cfg.Jobs.VRAMPollSeconds * float64(time.Second)),
		VRAMReserveMB:  cfg.Jobs.VRAMReserveMB,
	}
	// Packing needs a GPU in the job containers to share and a way to measure it.
	if cfg.Jobs.Runtime != "" && len(cfg.Jobs.Devices) > 0 {
		scfg.GPU = node.NvidiaSMI{Bin: cfg.Jobs.NvidiaSMI}
	}
	sched := queue.New(scfg, log)
	activityStore, err := activity.New(cfg.Activity, log)
	if err != nil {
		return fmt.Errorf("activity history: %w", err)
	}

	nodeReg, err := nodes.Open(cfg.NodesDB)
	if err != nil {
		return fmt.Errorf("node registry %q: %w", cfg.NodesDB, err)
	}
	defer nodeReg.Close()
	nodesH := nodes.NewHandler(nodeReg, cfg.Nodes, time.Duration(cfg.NodeTimeoutSeconds)*time.Second, log)
	// Each node has a GPU queue of its own, under the same rules.
	nodeQueues := make(map[string]types.Scheduler, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		nodeQueues[n.Name] = queue.New(types.SchedulerConfig{
			TTL: cfg.TTL, Preemption: cfg.Preemption, Lease: cfg.Lease, DefaultMaxWait: scfg.DefaultMaxWait,
			GPU: nodesH.GPU(n.Name), VRAMPoll: scfg.VRAMPoll, VRAMReserveMB: scfg.VRAMReserveMB,
		}, log.With("node", n.Name))
	}

	// The job manager runs the model jobs behind /v1; without it no model
	// serves.
	var jobMgr *jobs.Manager
	var specs *jobs.Specs
	var blobStore *blobs.Store
	var keeper *rental.Keeper // nil unless this server rents machines
	var plans *rental.Store
	if cfg.Jobs.Runtime != "" {
		blobStore, err = blobs.Open(filepath.Join(cfg.Jobs.DataDir, "blobs"))
		if err != nil {
			return fmt.Errorf("blob store: %w", err)
		}
		specs = &jobs.Specs{Dir: cfg.Jobs.SpecsDir, Caches: cfg.Jobs.Caches}
		var rent jobs.Renter
		var rented rentedSources // what only rented jobs read from
		if cfg.Rental.APIKeyFile != "" {
			if keeper, plans, err = newKeeper(cfg, nodeReg, nodesH, log); err != nil {
				return fmt.Errorf("rental: %w", err)
			}
			defer plans.Close()
			rent = keeper
			rented = newRentedSources(cfg.Rental, nodesH)
		} else {
			warnForgottenRentals(cfg.Jobs.DataDir, log)
		}
		jobStore, mgr, err := startJobs(cfg.Jobs, specs, blobStore, scfg.DefaultMaxWait, sched, nodesH, nodeQueues, rent, rented, log)
		if err != nil {
			return fmt.Errorf("jobs: %w", err)
		}
		defer jobStore.Close()
		jobMgr = mgr
	} else {
		log.Warn("jobs.runtime is not set: no model serves on /v1")
	}
	var modelJobs router.Jobs
	var modelQueue proxy.Queue = sched
	if jobMgr != nil {
		modelJobs, modelQueue = jobMgr, jobMgr.ModelQueue()
	}
	models, err := router.New(modelJobs, specs, log)
	if err != nil {
		return fmt.Errorf("model router: %w", err)
	}
	defer models.Close()
	checkVirtual(cfg, models, log)

	routing := types.RoutingCfg{Virtual: cfg.Virtual, Upstreams: cfg.Upstreams, UpstreamModels: cfg.UpstreamModels}
	proxyH := proxy.New(modelQueue, ks, models, routing, activityStore, log)
	leaseH := lease.New(sched, ks, cfg.Lease, log)
	webH := web.NewObserved(sched, ks, activityStore, log)
	installH := install.New(ks, version, siteFor(cfg, log), log)

	// Mount on one root mux. More-specific patterns win, so /v1/, /lease,
	// /nodes/ and /api/nodes take precedence over the web console's catch-all "/".
	mux := http.NewServeMux()
	mux.Handle("/v1/", proxyH)
	mux.Handle("/lease", leaseH)
	mux.Handle("/lease/", leaseH)
	mux.Handle("/install.sh", installH)
	mux.Handle("/dl/", installH)
	mux.Handle("/skill", installH)
	mux.Handle("/whoami", installH)
	mux.Handle("/nodes/", nodesH)
	mux.Handle("/api/nodes", nodesH)
	mux.HandleFunc("/healthz", serveHealthz)
	mux.Handle("/", webH)

	if jobMgr != nil {
		jobsH := jobs.NewHandler(jobMgr, ks, log)
		mux.Handle("/jobs", jobsH)
		mux.Handle("/jobs/", jobsH)
		isKey := func(token string) bool { _, ok := ks.Lookup(token); return ok }
		blobsH := blobs.NewHandler(blobStore, isKey, nodesH.MayRead, log)
		mux.Handle("/blobs", blobsH)
		mux.Handle("/blobs/", blobsH)
	}

	api := nodesH.Guard(mux)
	srv := &http.Server{
		Addr:    cfg.Listen,
		Handler: api,
	}
	srv.RegisterOnShutdown(nodesH.Close)
	var irohSrv *tunnel.Server
	if cfg.Iroh.Enabled {
		irohSrv, err = listenIroh(cfg.Iroh, api, nodesH, log)
		if err != nil {
			return fmt.Errorf("iroh: %w", err)
		}
		irohSrv.OnShutdown(nodesH.Close)
		nodesH.SetPath(irohSrv.Path)
	}

	// Graceful shutdown on SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Rented machines are watched until the jobs have stopped.
	keeperCtx, stopKeeper := context.WithCancel(context.Background())
	keeperDone := make(chan struct{})
	if keeper != nil {
		go func() {
			defer close(keeperDone)
			keeper.Run(keeperCtx, func(id string) (bool, error) {
				j, ok, err := jobMgr.Get(id)
				return ok && !j.State.Terminal(), err
			})
		}()
	} else {
		close(keeperDone)
	}
	defer func() {
		stopKeeper()
		<-keeperDone
	}()

	errCh := make(chan error, 1)
	go func() {
		log.Info("turnstile listening",
			"version", version, "addr", cfg.Listen)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("listen: %w", err)
	case <-ctx.Done():
		log.Info("shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Warn("http shutdown", "err", err)
	}
	if irohSrv != nil {
		if err := irohSrv.Shutdown(shutdownCtx); err != nil {
			log.Warn("iroh shutdown", "err", err)
		}
	}
	if jobMgr != nil {
		jobMgr.Shutdown()
	}
	if err := activityStore.Close(); err != nil {
		log.Warn("flush activity history", "err", err)
	}
	if err := sched.Shutdown(shutdownCtx); err != nil {
		log.Warn("scheduler shutdown", "err", err)
	}
	for name, q := range nodeQueues {
		if err := q.Shutdown(shutdownCtx); err != nil {
			log.Warn("scheduler shutdown", "node", name, "err", err)
		}
	}
	return nil
}

// listenIroh serves api to nodes over iroh.
func listenIroh(cfg types.IrohCfg, api http.Handler, nodesH *nodes.Handler, log *slog.Logger) (*tunnel.Server, error) {
	key, err := tunnel.LoadKey(cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	return tunnel.Listen(tunnel.ServerConfig{
		Key: key, Relays: cfg.Relays, Port: cfg.Port, Advertise: irohAddrs(cfg),
		RelayLimit: int64(cfg.RelayLimitKiBps) << 10,
		Handler:    api, Node: nodesH.NodeOfKey, Join: nodesH.Join, Log: log,
	})
}

// irohAddrs are the configured addresses for direct connections.
func irohAddrs(cfg types.IrohCfg) []netip.AddrPort {
	var out []netip.AddrPort
	for _, ip := range cfg.Advertise {
		out = append(out, netip.AddrPortFrom(ip, cfg.Port))
	}
	return out
}

// irohDefaults completes cfg; dir is the config file's directory.
func irohDefaults(cfg *types.IrohCfg, dir string) error {
	if cfg.KeyFile == "" {
		cfg.KeyFile = "iroh.key"
	}
	if !filepath.IsAbs(cfg.KeyFile) {
		cfg.KeyFile = filepath.Join(dir, cfg.KeyFile)
	}
	if cfg.Port == 0 {
		cfg.Port = 7844
	}
	if len(cfg.Relays) == 0 {
		cfg.Relays = tunnel.DefaultRelays()
	}
	if err := tunnel.CheckRelays(cfg.Relays); err != nil {
		return fmt.Errorf("iroh.relays: %w", err)
	}
	if len(cfg.Advertise) > tunnel.MaxAdvertised {
		return fmt.Errorf("iroh.advertise: at most %d addresses", tunnel.MaxAdvertised)
	}
	if cfg.RelayLimitKiBps < 0 {
		return errors.New("iroh.relayLimitKiBps must be >= 0")
	}
	if cfg.RelayLimitKiBps == 0 {
		cfg.RelayLimitKiBps = tunnel.DefaultRelayLimit >> 10
	}
	return nil
}

// startJobs opens the job store and resumes unfinished jobs. It runs before
// the HTTP server starts so an adopted running job gets the GPU back first.
func startJobs(cfg types.JobsCfg, specDir *jobs.Specs, blobStore *blobs.Store, defaultMaxWait time.Duration, sched types.Scheduler, nodesH *nodes.Handler, nodeQueues map[string]types.Scheduler, rent jobs.Renter, rented rentedSources, log *slog.Logger) (*jobs.SQLite, *jobs.Manager, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, nil, err
	}
	store, err := jobs.OpenSQLite(filepath.Join(cfg.DataDir, "jobs.db"))
	if err != nil {
		return nil, nil, err
	}
	if len(cfg.Devices) == 0 {
		log.Warn("jobs.devices is empty: job containers get no GPU")
	}
	for name, c := range cfg.Caches {
		if err := os.MkdirAll(c.Path, 0o755); err != nil {
			store.Close()
			return nil, nil, fmt.Errorf("jobs.caches.%s: %w", name, err)
		}
	}
	jcfg := jobs.Config{
		DataDir:         cfg.DataDir,
		Devices:         cfg.Devices,
		StopGrace:       time.Duration(cfg.StopGraceSeconds) * time.Second,
		VRAMInterval:    time.Duration(cfg.VRAMPollSeconds * float64(time.Second)),
		VRAMToleranceMB: cfg.VRAMToleranceMB,
		DefaultMaxWait:  defaultMaxWait,
		Caches:          cfg.Caches,
		Specs:           specDir,
		Blobs:           blobStore,
		Nodes:           nodesH,
		NodeQueues:      nodeQueues,
		Rent:            rent,
		HF:              rented.hf,
		PinImage:        rented.pinImage,
	}
	specs, err := jcfg.Specs.List()
	if err != nil {
		log.Warn("jobs.specsDir unreadable", "dir", cfg.SpecsDir, "err", err)
	}
	for _, s := range specs {
		if s.Error != "" {
			log.Warn("invalid named spec", "name", s.Name, "err", s.Error)
		}
	}
	if len(cfg.Devices) > 0 {
		smi := node.NvidiaSMI{Bin: cfg.NvidiaSMI}
		jcfg.VRAM = smi
		jcfg.ProbeGPUs = func(ctx context.Context) ([]node.GPUInfo, error) {
			return jobGPUs(ctx, smi, cfg.Devices)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		jcfg.LocalGPUs, err = jcfg.ProbeGPUs(ctx)
		cancel()
		if err != nil {
			log.Warn("cannot list this machine's GPUs yet; until then no job with GPU requirements runs here", "err", err)
		}
	}
	mgr := jobs.NewManager(store, sched, node.CLI{Bin: cfg.Runtime}, jcfg, log)
	if err := mgr.Recover(); err != nil {
		store.Close()
		return nil, nil, fmt.Errorf("recover jobs: %w", err)
	}
	log.Info("job API enabled", "runtime", cfg.Runtime, "data", cfg.DataDir, "devices", cfg.Devices, "caches", len(cfg.Caches), "specs", len(specs), "specsDir", cfg.SpecsDir)
	return store, mgr, nil
}

// jobGPUs lists the machine's GPUs, telling which ones job containers given
// devices get.
func jobGPUs(ctx context.Context, smi node.NvidiaSMI, devices []string) ([]node.GPUInfo, error) {
	gpus, err := smi.Inventory(ctx)
	node.MarkForJobs(gpus, devices)
	return gpus, err
}

// siteFor collects the facts the consumer skill reports about this server:
// the operator's site config, the effective scheduler and job settings, and
// the GPU as nvidia-smi names it (left out when nvidia-smi is unavailable).
func siteFor(cfg types.Config, log *slog.Logger) skills.Site {
	s := skills.Site{
		URL:              cfg.Site.URL,
		Operator:         cfg.Site.Operator,
		Description:      cfg.Site.Description,
		Notes:            cfg.Site.Notes,
		DefaultMaxWaitS:  cfg.DefaultMaxWaitSeconds,
		PreemptionGraceS: cfg.Preemption.GraceSeconds,
		WarmGraceS:       cfg.TTL.GraceSeconds,
		LeaseHeartbeatS:  cfg.Lease.HeartbeatTimeoutSeconds,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if gpu, err := (node.NvidiaSMI{Bin: cfg.Jobs.NvidiaSMI}).Describe(ctx); err != nil {
		log.Warn("cannot describe the GPU for the consumer skill", "err", err)
	} else {
		s.GPU = gpu
	}
	if j := cfg.Jobs; j.Runtime != "" {
		caches := slices.Sorted(maps.Keys(j.Caches))
		s.Jobs = &skills.SiteJobs{
			Runtime: j.Runtime, Devices: j.Devices, StopGraceS: j.StopGraceSeconds,
			VRAMPollS: j.VRAMPollSeconds, VRAMReserveMB: j.VRAMReserveMB,
			VRAMToleranceMB: j.VRAMToleranceMB, Caches: caches,
		}
	}
	return s
}

// loadConfig reads and parses the YAML config, applying a few defaults.
func loadConfig(path string) (types.Config, error) {
	var cfg types.Config
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("parse yaml: %w", err)
	}
	// The llama-swap blocks would otherwise be ignored silently.
	var retired struct {
		LlamaSwap any `yaml:"llamaSwap"`
		Models    any `yaml:"models"`
	}
	_ = yaml.Unmarshal(raw, &retired)
	for key, v := range map[string]any{"llamaSwap": retired.LlamaSwap, "models": retired.Models} {
		if v != nil {
			return cfg, fmt.Errorf("%s: is no longer supported: models are named job specs with a model block in jobs.specsDir (docs/operations.md)", key)
		}
	}
	if cfg.Listen == "" {
		cfg.Listen = ":8080"
	}
	if cfg.TTL.GraceSeconds == 0 {
		cfg.TTL.GraceSeconds = 300
	}
	if cfg.Preemption.GraceSeconds == 0 {
		cfg.Preemption.GraceSeconds = 30
	}
	if cfg.DefaultMaxWaitSeconds == 0 {
		cfg.DefaultMaxWaitSeconds = 300
	}
	if cfg.Lease.HeartbeatTimeoutSeconds == 0 {
		cfg.Lease.HeartbeatTimeoutSeconds = 30
	}
	if cfg.Lease.PollAfterMs == 0 {
		cfg.Lease.PollAfterMs = 1000
	}
	if cfg.Activity.HistoryPath == "" {
		cfg.Activity.HistoryPath = ".turnstile-activity.json"
	}
	if cfg.Activity.MaxRequests == 0 {
		cfg.Activity.MaxRequests = 500
	}
	if cfg.Activity.MaxOutputBytes == 0 {
		cfg.Activity.MaxOutputBytes = 1 << 20
	}
	if cfg.Activity.RetentionHours == 0 {
		cfg.Activity.RetentionHours = 168
	}
	if err := validateRouting(cfg); err != nil {
		return cfg, err
	}
	if err := loadUpstreamKeys(cfg.Upstreams, filepath.Dir(path)); err != nil {
		return cfg, err
	}
	switch cfg.HistoryLog {
	case "":
		cfg.HistoryLog = filepath.Join(filepath.Dir(path), "history.jsonl")
	case "none", "-":
		cfg.HistoryLog = ""
	}
	if err := validateNodes(cfg); err != nil {
		return cfg, err
	}
	if cfg.NodeTimeoutSeconds == 0 {
		cfg.NodeTimeoutSeconds = 60
	}
	if cfg.NodeTimeoutSeconds < 0 {
		return cfg, errors.New("nodeTimeoutSeconds must be >= 0")
	}
	if cfg.NodesDB == "" {
		cfg.NodesDB = "nodes.db"
	}
	if !filepath.IsAbs(cfg.NodesDB) {
		cfg.NodesDB = filepath.Join(filepath.Dir(path), cfg.NodesDB)
	}
	if err := irohDefaults(&cfg.Iroh, filepath.Dir(path)); err != nil {
		return cfg, err
	}
	if cfg.KeysDB == "" {
		cfg.KeysDB = "keys.db"
	}
	if !filepath.IsAbs(cfg.KeysDB) {
		cfg.KeysDB = filepath.Join(filepath.Dir(path), cfg.KeysDB)
	}
	if err := rentalDefaults(&cfg, filepath.Dir(path)); err != nil {
		return cfg, err
	}
	if cfg.Jobs.Runtime != "" {
		if cfg.Jobs.DataDir == "" {
			cfg.Jobs.DataDir = filepath.Join(filepath.Dir(path), "jobs")
		}
		// Bind mounts need absolute host paths.
		abs, err := filepath.Abs(cfg.Jobs.DataDir)
		if err != nil {
			return cfg, fmt.Errorf("jobs.dataDir: %w", err)
		}
		cfg.Jobs.DataDir = abs
		if cfg.Jobs.StopGraceSeconds == 0 {
			cfg.Jobs.StopGraceSeconds = 10
		}
		if cfg.Jobs.VRAMReserveMB == 0 {
			cfg.Jobs.VRAMReserveMB = 512
		}
		if cfg.Jobs.VRAMPollSeconds == 0 {
			cfg.Jobs.VRAMPollSeconds = 2
		}
		if err := resolveCaches(cfg.Jobs.Caches); err != nil {
			return cfg, err
		}
		if cfg.Jobs.SpecsDir == "" {
			cfg.Jobs.SpecsDir = "specs"
		}
		if !filepath.IsAbs(cfg.Jobs.SpecsDir) {
			cfg.Jobs.SpecsDir = filepath.Join(filepath.Dir(path), cfg.Jobs.SpecsDir)
		}
	}
	return cfg, nil
}

// resolveCaches expands "~/" in jobs.caches paths and requires them absolute
// (they are bind-mounted).
func resolveCaches(caches map[string]types.CacheCfg) error {
	for name, c := range caches {
		if name == "" {
			return errors.New("jobs.caches: empty cache name")
		}
		var err error
		if c.Path, err = expandHome(c.Path); err != nil {
			return fmt.Errorf("jobs.caches.%s: %w", name, err)
		}
		if !filepath.IsAbs(c.Path) {
			return fmt.Errorf("jobs.caches.%s: path %q must be absolute", name, c.Path)
		}
		c.Path = filepath.Clean(c.Path)
		caches[name] = c
	}
	return nil
}

func expandHome(path string) (string, error) {
	rest, ok := strings.CutPrefix(path, "~/")
	if !ok {
		return path, nil
	}
	home, err := os.UserHomeDir()
	return filepath.Join(home, rest), err
}

// loadUpstreamKeys reads every upstream's keyFile, relative to dir.
func loadUpstreamKeys(upstreams map[string]types.UpstreamCfg, dir string) error {
	for name, u := range upstreams {
		var err error
		if u.Key, err = readKeyFile(u.KeyFile, dir); err != nil {
			return fmt.Errorf("upstreams.%s: keyFile: %w", name, err)
		}
		upstreams[name] = u
	}
	return nil
}

// readKeyFile reads the API key that file, relative to dir, holds.
func readKeyFile(file, dir string) (string, error) {
	file, err := expandHome(file)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(file) {
		file = filepath.Join(dir, file)
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return "", err
	}
	key := strings.TrimSpace(string(b))
	if key == "" || strings.ContainsAny(key, " \t\r\n") {
		return "", errors.New("the file must hold the API key and nothing else")
	}
	return key, nil
}

// validateNodes checks the nodes: block. Node names are URL path segments;
// node tokens must be unique and must not double as an API key.
func validateNodes(cfg types.Config) error {
	names := make(map[string]bool, len(cfg.Nodes))
	tokens := make(map[string]bool, len(cfg.Nodes))
	for _, k := range cfg.Keys {
		if k.Key != "" {
			tokens[k.Key] = false
		}
	}
	for i, n := range cfg.Nodes {
		switch {
		case n.Name == "":
			return fmt.Errorf("nodes[%d]: empty name", i)
		case strings.ContainsAny(n.Name, "/?#%") || strings.TrimSpace(n.Name) != n.Name:
			return fmt.Errorf("nodes[%d]: name %q must not contain / ? # %% or surrounding spaces", i, n.Name)
		case strings.HasPrefix(n.Name, nodes.RentedPrefix):
			return fmt.Errorf("nodes[%d]: name %q: names with %s are for rented nodes", i, n.Name, nodes.RentedPrefix)
		case names[n.Name]:
			return fmt.Errorf("nodes[%d]: duplicate name %q", i, n.Name)
		case n.Token == "":
			return fmt.Errorf("nodes.%s: empty token", n.Name)
		}
		if isNode, used := tokens[n.Token]; used {
			if isNode {
				return fmt.Errorf("nodes.%s: token is shared with another node", n.Name)
			}
			return fmt.Errorf("nodes.%s: token is also an API key", n.Name)
		}
		names[n.Name] = true
		tokens[n.Token] = true
	}
	return nil
}

// serveHealthz answers liveness probes without touching the scheduler.
func serveHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok", "version": version})
}

// validateRouting checks the virtual: and upstream blocks and the keys'
// upstream policy on their own; checkVirtual checks the virtual models against
// the model specs, which can change while the server runs.
func validateRouting(cfg types.Config) error {
	for name, v := range cfg.Virtual {
		switch {
		case v.Backend == "":
			return fmt.Errorf("virtual.%s: backend is required", name)
		case v.Backend == name:
			return fmt.Errorf("virtual.%s: backend is the virtual model itself", name)
		case v.MaxCtx < 0 || v.DefaultMaxTokens < 0:
			return fmt.Errorf("virtual.%s: maxCtx and defaultMaxTokens must be >= 0", name)
		case v.Wait != nil && *v.Wait < 0:
			return fmt.Errorf("virtual.%s: wait must be >= 0", name)
		case v.Upstream != "" && v.Upstream != types.UpstreamNever && v.Upstream != types.UpstreamAllow:
			return fmt.Errorf("virtual.%s: upstream must be %s or %s", name, types.UpstreamNever, types.UpstreamAllow)
		}
	}
	for _, k := range cfg.Keys {
		if !types.ValidKeyUpstream(k.Upstream) {
			return fmt.Errorf("keys.%s: upstream must be %s, %s or %s", k.Name,
				types.UpstreamNever, types.UpstreamAllow, types.UpstreamForbid)
		}
	}
	for name, u := range cfg.Upstreams {
		base, err := url.Parse(u.URL)
		switch {
		case !jobs.ValidSpecName(name) || name == "cluster":
			return fmt.Errorf("upstreams: %q is not a usable name", name)
		case err != nil || base.Scheme != "https" && base.Scheme != "http" || base.Host == "":
			return fmt.Errorf("upstreams.%s: url must be an http(s) URL", name)
		case u.KeyFile == "":
			return fmt.Errorf("upstreams.%s: keyFile is required", name)
		}
	}
	for name, m := range cfg.UpstreamModels {
		if _, ok := cfg.Virtual[name]; ok {
			return fmt.Errorf("upstreamModels.%s: is a virtual model; map its backend", name)
		}
		if len(m.At) == 0 {
			return fmt.Errorf("upstreamModels.%s: at must name an upstream", name)
		}
		if m.Wait != nil && *m.Wait < 0 {
			return fmt.Errorf("upstreamModels.%s: wait must be >= 0", name)
		}
		for _, at := range m.At {
			if _, ok := cfg.Upstreams[at.Upstream]; !ok {
				return fmt.Errorf("upstreamModels.%s: %q is not in upstreams", name, at.Upstream)
			}
			if at.Model == "" {
				return fmt.Errorf("upstreamModels.%s: model at %s is required", name, at.Upstream)
			}
		}
	}
	return nil
}

// checkVirtual warns about virtual models that will not serve as configured
// with the model specs as they are at startup: requests for one whose
// backend is no model are answered 404, and a virtual name hides a model
// spec of the same name. A backend may also exist only upstream.
func checkVirtual(cfg types.Config, models *router.Router, log *slog.Logger) {
	for _, name := range slices.Sorted(maps.Keys(cfg.Virtual)) {
		v := cfg.Virtual[name]
		ns, err := models.Spec(v.Backend)
		_, upstream := cfg.UpstreamModels[v.Backend]
		switch {
		case errors.Is(err, router.ErrUnknownModel) && upstream:
		case err != nil:
			log.Warn("virtual model's backend is not a model spec", "virtual", name, "backend", v.Backend, "err", err)
		case ns.Model.CtxPool > 0 && v.MaxCtx > ns.Model.CtxPool:
			log.Warn("virtual model's maxCtx exceeds its backend's ctx_pool", "virtual", name, "maxCtx", v.MaxCtx,
				"backend", v.Backend, "ctx_pool", ns.Model.CtxPool)
		}
		if _, err := models.Spec(name); err == nil {
			log.Warn("virtual model hides the model spec of the same name", "virtual", name)
		}
	}
}
