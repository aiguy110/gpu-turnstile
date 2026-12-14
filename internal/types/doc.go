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
//	keys.New(seed []types.KeyInfo, anon types.Priority) (types.KeyStore, error)
//	llamaswap.New(cfg types.LlamaSwapCfg, log *slog.Logger) types.Evictor
//	queue.New(cfg types.SchedulerConfig, ev types.Evictor, log *slog.Logger) types.Scheduler
//	proxy.New(sched types.Scheduler, ks types.KeyStore, cfg types.LlamaSwapCfg, log *slog.Logger) *proxy.Handler
//	proxy.NewObserved(sched types.Scheduler, ks types.KeyStore, cfg types.LlamaSwapCfg, routing types.RoutingCfg, activity types.ActivityStore, log *slog.Logger) *proxy.Handler
//	lease.New(sched types.Scheduler, ks types.KeyStore, cfg types.LeaseCfg, log *slog.Logger) *lease.Handler
//	web.New(sched types.Scheduler, ks types.KeyStore, log *slog.Logger) *web.Handler
//	web.NewObserved(sched types.Scheduler, ks types.KeyStore, activity types.ActivityStore, log *slog.Logger) *web.Handler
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
// Nothing hard-fails on auth. The proxy reads the model from the request body's
// "model" field to set AcquireSpec.Model. When that name is a virtual model
// (RoutingCfg.Virtual), the proxy rewrites the body to the backend, merges its
// inject fields, sets AcquireSpec.Model to the backend and AcquireSpec.Alias to
// the virtual name, and may reject over-long requests (400) before Acquire.
// For models with a ctxPool (or virtual maxCtx) it sets AcquireSpec.CtxTokens.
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
// Admission rule: only the front waiter in service order is admitted, except
// as a backfill (below).
//
// Holder sets. Holders are empty, or one of:
//   - exactly one lease or one exclusive job (a job without VRAMMB), alone;
//   - LLM requests for the warm model plus packed jobs (jobs with VRAMMB),
//     either part possibly empty.
//
// LLM co-admission: the front waiter joins the holders if it is an LLM request
// for the warm model, no holder has the GPU alone, and, when LLM requests
// already hold it, SchedulerConfig.Models gives the model Slots > 1, fewer than
// Slots requests are held and (when CtxPool > 0) the held CtxTokens plus its
// own fit in CtxPool, where an unknown size (0) counts as the whole pool. With
// only packed jobs holding, a warm-model request joins without a slot check.
// A joiner never lowers WarmTier.
//
// Packing: a job with VRAMMB (and a configured GPU sampler) is packable. It is
// admitted beside the holders, or onto an idle GPU without evicting the warm
// model, when the VRAM budget has room: FreeMB = total - VRAMReserveMB -
// resident - sum of packed holders' VRAMMB, where resident is the sampled
// used memory minus job containers' processes (the loaded model). A sample
// is valid only until the GPU's contents change (model load/unload, a lease or
// exclusive job granted or released) and, with a warm model, only once that
// model has finished a request (fully loaded). While a packable front waiter
// has no valid sample it waits for one rather than evicting, unless sampling
// is failing. A packable job
// that does not fit is treated like an exclusive one: it waits for the
// holders to drain and evicts the warm model if needed.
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
//     preemption). Never heartbeat-reaped; revoked only when Preemptible.
//
// Warm-model tracking:
//   - WarmModel = the llama-swap model most recently served; WarmTier = the
//     priority of that LLM user. Cleared to "" when the model is unloaded.
//
// Dynamic-TTL eviction (deciding when to unload the warm model to hand an idle
// GPU to the front waiter). "Eviction" is needed when that waiter is a lease,
// an exclusive job, a packable job that does not fit beside the model, or an
// LLM needing a different model. Let W = WarmTier and P = priority of the
// pending waiter:
//   - No pending waiter                -> never unload; model stays warm.
//   - Pending waiter with P <  W       -> keep warm until TTL.GraceSeconds have
//                                         elapsed since the last LLM request
//                                         completed, or until the waiter's
//                                         StartBy, whichever is first; any new
//                                         LLM request from a tier >= W resets
//                                         that timer; then Evictor.Unload
//                                         (warmModel) and grant.
//   - Pending waiter with P >= W       -> grace collapses to 0: Evictor.Unload
//                                         immediately, then grant. (Equal tier is
//                                         that tier itself moving on; holding its
//                                         own stale warm model would only block
//                                         it — e.g. pi switching models.)
//   - Optional: TTL.IdleFloorSeconds>0 -> unload after that much total silence
//                                         even with nothing pending.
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
