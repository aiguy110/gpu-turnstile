package types

// Wiring contract
// ===============
//
// cmd/turnstile/main.go owns a single http.ServeMux and constructs each package,
// then mounts their handlers. To keep independently-authored packages
// integrable, every package MUST match these constructor signatures and mount
// points exactly.
//
// Constructors
// ------------
//
//	keys.Open(path string, seed []types.KeyInfo, anon types.Priority, log *slog.Logger) (*keys.Store, error)
//	queue.New(cfg types.SchedulerConfig, log *slog.Logger) types.Scheduler
//	router.New(j router.Jobs, specs *jobs.Specs, log *slog.Logger) (*router.Router, error)
//	proxy.New(sched proxy.Queue, ks types.KeyStore, models *router.Router, routing types.RoutingCfg, activity types.ActivityStore, log *slog.Logger) *proxy.Handler
//	lease.New(sched types.Scheduler, ks types.KeyStore, cfg types.LeaseCfg, log *slog.Logger) *lease.Handler
//	web.New(sched types.Scheduler, ks *keys.Store, log *slog.Logger) *web.Handler
//	web.NewObserved(sched types.Scheduler, ks *keys.Store, activity types.ActivityStore, log *slog.Logger) *web.Handler
//
// Each of *proxy.Handler, *lease.Handler, *web.Handler implements http.Handler
// (has ServeHTTP) AND additionally exposes:
//
//	Routes() http.Handler   // a handler pre-routed for that package's paths
//
// so main can mount them without knowing internal paths.
//
// Mount points (main wires these onto the root mux)
// -------------------------------------------------
//
//	proxy:  "/v1/"                       OpenAI-compatible endpoints (chat/completions, models, ...)
//	lease:  "/lease" and "/lease/"       the cooperative lease API (see below)
//	web:    "/"                          console UI, queue/key APIs, and "/api/activity[/stream|/{id}]"
//	jobs:   "/jobs" and "/jobs/"         container job API (package jobs; only when jobs.runtime is set)
//
// The lease API surface (all JSON)
// --------------------------------
//
//	POST /lease                       body {api_key?, est_seconds?} (key may also come via Authorization: Bearer)
//	                                  -> 200 {lease_id, status:"granted"} | 202 {lease_id, status:"queued", poll_after_ms}
//	GET  /lease/{id}                  -> {status, position, revoke_requested, ahead:[...]}   (poll to wait)
//	POST /lease/{id}/heartbeat        -> {revoke_requested}                                  (keepalive + yield signal)
//	POST /lease/{id}/release          -> 200 (idempotent)
//
// Auth
// ----
// Both proxy and lease resolve the caller's priority from the API key via
// KeyStore.Lookup(bearerToken). On miss, use KeyStore.AnonymousPriority().
// Nothing hard-fails on auth. The console's key and activity APIs instead need an
// admin session (package web). The proxy reads the model from the request body's
// "model" field to set AcquireSpec.Model. When that name is a virtual model
// (RoutingCfg.Virtual), the proxy routes to the backend spec, merges its
// inject fields, sets AcquireSpec.Model to the backend and AcquireSpec.Alias to
// the virtual name, and may reject over-long requests (400) before Acquire.
// It forwards the spec's served_name, and sets AcquireSpec.CtxTokens when
// budgeting a model's ctx_pool or virtual maxCtx.
//
// Upstream providers (RoutingCfg.Upstreams, ROADMAP.md §2.4): a /v1 POST may
// go to a third party only when its model has an UpstreamModels entry and the
// caller's key, X-Turnstile-Upstream header, virtual model and key default (in
// that order) allow it; unknown keys never may. It goes when the model has no
// valid spec, its job fails before the first response byte, or the wait limit
// (Prefer: wait, the virtual model's, the mapping's) is estimated to be missed
// or runs out.
//
// Scheduler policy that package queue MUST implement
// ==================================================
//
// A single goroutine owns all state.
//
// Service order (start-by): every waiter has a StartBy (submit time + its
// max_wait). Waiters still before their StartBy go earliest StartBy first;
// waiters already past it (overload) go ahead of them, by priority, then
// StartBy. Remaining ties go by priority, then FIFO by enqueue sequence.
// Admission rule: only the front eligible waiter is admitted, except as a
// backfill (below). A model job inherits the earliest start-by, highest
// priority and earliest sequence among its waiting requests. A request
// with no model job queued or holding cannot block the front.
//
// Holder sets. Holders are empty, or one of:
//   - one lease or one exclusive job, with its LLM requests if it is a model job;
//   - packed jobs and LLM requests for those jobs' models.
//
// LLM co-admission: a request joins a non-revoking holder serving its
// model. A model job's Slots cap concurrent requests (0 or 1 means one).
// When joining another request and CtxPool > 0, the held CtxTokens plus
// its own must fit in CtxPool. Unknown size (0) counts as the whole pool.
//
// Packing: a job with VRAMMB and a configured GPU sampler is packable.
// FreeMB = total - VRAMReserveMB - resident - sum of packed holders' VRAMMB,
// where resident is the sampled memory used outside job containers. A
// lease or exclusive job invalidates the sample on grant, and every holder but
// an LLM request on release.
// A sample also expires after some seconds. The GPU is sampled only while it
// has holders and a packable job waits, or CanStart asks for one.
// A packable waiter with compatible holders waits for a current sample.
// If it does not fit, the scheduler can evict idle model jobs, least
// recently used first, if that would free enough space.
//
// Spare model jobs (AcquireSpec.Spare) are started for requests to come. They
// are never the front waiter, and are admitted only when there is no other
// eligible waiter and they fit beside the holders without evicting. A
// request waiting for the model makes its job an ordinary waiter.
//
// Backfill: when the front waiter cannot be admitted, later packable jobs with
// an estimate (EstSeconds > 0) are admitted ahead of it if they fit the VRAM
// budget now and are expected to end by the front's reservation: the latest
// estimated end of the current holders (a holder without an estimate ends
// "now", so nothing backfills), pushed to the end of the warm-model grace when
// that holds the front back, capped at the front's StartBy. Leases, LLM
// requests, exclusive jobs and jobs without an estimate never backfill.
//
// Holds & release:
//   - KindLLM: granted, the proxy reverse-proxies one request, then Release().
//     Never revoked.
//   - KindLease: granted until the client calls release, OR its heartbeat TTL
//     (Lease.HeartbeatTimeoutSeconds) lapses with no heartbeat (reaped as dead).
//   - KindJob: granted to the job manager, which starts the container and
//     releases when it exits (or is stopped at its deadline, on cancel, or on
//     preemption or idle stop). Never heartbeat-reaped; only preemptible
//     jobs are cooperatively preempted, and idle model jobs can be evicted.
//
// Dynamic-TTL eviction: only a model job with no in-flight LLM request can
// be evicted. Its warm tier starts at the job priority; the first request on
// an idle model sets the tier, and overlapping requests can only raise it.
// An equal-or-higher-priority waiter needing its GPU space skips the grace.
// A lower-priority waiter waits through TTL.GraceSeconds or until its own
// start-by, whichever comes first. A positive TTL.IdleFloorSeconds also
// evicts unused models with no requests pending for them. Eviction revokes
// the ticket; the job manager stops the container and releases the ticket
// without requeueing it.
//
// Cooperative preemption:
//   - Applies only while every holder is preemptible (a lease, or a job with
//     Preemptible). Any LLM request or non-preemptible job among the holders
//     blocks it for all of them.
//   - The top waiter in service order must have priority strictly greater
//     than every holder's, be unable to join or pack now (nor be awaiting a
//     VRAM sample that might let it pack), and be due: within
//     Preemption.GraceSeconds of its StartBy.
//   - Then the scheduler closes each holder's RevokeRequested channel and sets
//     RevokeRequested=true in its status. A lease that has not released once
//     the grace has elapsed AND its heartbeat TTL has lapsed is force-released.
//     A job is never force-released: the job manager stops its container and
//     releases the ticket itself.
//
// Logging: every constructor takes a *slog.Logger (log/slog). Packages must not
// call log.Fatal or os.Exit; return errors instead.
