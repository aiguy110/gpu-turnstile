# Operating turnstile

How to run, inspect and debug a turnstile server. Scheduling policy itself is
specified in `internal/types/doc.go`; client-facing behaviour is in
`skills/turnstile/SKILL.md`.

## Running

```sh
turnstile -config /path/to/config.yaml     # default: ./config.yaml
turnstile -version
```

Start from `config.example.yaml`. turnstile logs to stderr (`log/slog`), so
under a service manager the scheduler log is in its journal.

- **llama-swap must not unload models on its own.** Set every model's TTL to
  `0` in llama-swap's config so turnstile owns eviction; otherwise llama-swap
  can unload a model turnstile believes is warm.
- **Keys are in memory.** Keys minted or revoked through the console or
  `POST /api/keys` / `DELETE /api/keys/{nameOrKey}` are lost on restart; the
  store is reseeded from `keys:` in the config. Put durable keys there.
- **The console has no authentication** and can mint and revoke keys. Expose
  `listen` only on a network you trust.
- **Site facts for consumers** (public URL, who issues keys, network notes,
  reference clients) go in the `site:` block of the config. The consumer skill
  served at `GET /skill` renders them, with the effective settings, the GPU
  and the named keys, into its "This server" section. Keep them out of the
  repo. Consumers pick changes up with `turnstile skill update`.

### GPU node preflight

On a candidate NVIDIA worker, run this as the non-root runtime user, with
no scheduled GPU work in flight:

```sh
turnstile node inventory
podman info --format '{{.Host.Security.Rootless}}'
podman run --rm --device nvidia.com/gpu=all docker.io/library/ubuntu:24.04 \
  nvidia-smi --query-gpu=uuid,driver_version --format=csv,noheader
```

The inventory command reports GPU UUIDs, driver versions and total/free
VRAM in MiB. It does not need a controller or a config file. A failed
probe exits nonzero rather than reporting an empty inventory, and carries
nvidia-smi's own message: "Driver/library version mismatch" means the
driver was upgraded without a reboot. Podman must report `true` for
rootless mode, and the container must see the expected GPU UUIDs. On a
hybrid laptop, let the discrete GPU return to its normal low-power state,
then run the container command first to see whether CDI can attach it
without a host inventory query waking it first.

Known setup problems on Ubuntu 24.04:

- Podman 4.9 (the distro package) rejects the CDI spec from current
  NVIDIA container toolkits ("unresolvable CDI devices"); use Podman 5 or
  later.
- A Podman installed outside the distro package fails rootless with
  "failed to reexec: Permission denied" until an AppArmor profile grants it
  `userns`. Remove the distro `crun`/`conmon` so the matching ones are used.
- The CDI spec mounts `/run/nvidia-persistenced/socket` if that daemon was
  running when the spec was generated; stopping the daemon later makes every
  GPU container fail. Regenerate the spec after changing host GPU daemons.
- The CDI spec also names `/dev/dri/cardN`; reloading the NVIDIA modules can
  renumber them. Regenerate the spec (`nvidia-ctk cdi generate`) after a
  module reload.
- On a hybrid laptop, anything that queries NVML periodically (monitoring
  agents, `nvidia-smi` in a loop) keeps the discrete GPU from suspending.

### Restarting and upgrading

Build with `-ldflags "-X main.version=<short sha>"` so `/whoami` and
`turnstile -version` identify the build. Restart while `GET /api/queue` shows
no holders or pending work. A restart cuts off in-flight proxied requests and
drops leases; a lease client can keep using the GPU without knowing it lost
its hold. Running jobs are adopted and queued jobs resume (log lines
`adopting running job` / `resuming job`). After a restart, smoke-test `GET /v1/models`, a lease, and a
`/jobs` job that touches the GPU.

## Inspecting state

| What | Where |
|---|---|
| Live queue (holders, waiters, warm model, VRAM budget) | console `/`, `GET /api/queue`, SSE `GET /api/queue/stream` |
| Which key a token resolves to | `GET /whoami` with the token as Bearer |
| Recent jobs, one job, its logs and artifacts | console Jobs view, `GET /jobs`, `/jobs/{id}`, `/jobs/{id}/logs` |
| Learned VRAM and runtime per image | `GET /jobs/images` |
| LLM request/response history | console activity view, `GET /api/activity` |

`/api/queue` fields worth knowing: `holders` (all current holders; `holder` is
the first, for old clients), each waiter's `start_by` and `est_start_at`,
`warm_model` / `warm_tier`, and `vram` (the packing budget, present only while
a valid sample exists).

## Scheduler log

The scheduler logs every decision so a waiter is never silently stuck.

| Line | Meaning |
|---|---|
| `enqueued` | joined the queue |
| `granted` | admitted onto an idle GPU; `waited` is the queue time |
| `joined` | admitted beside current holders (LLM co-admission or a packed job); `holders`, and for LLM `ctx_used`/`ctx_pool` |
| `backfilled` | a packed job admitted ahead of the blocked front waiter (`ahead_of`, `reservation_in`) |
| `deferring grant to keep model warm` | front waiter held back by the warm-model grace; `grace_remaining` is the ETA |
| `deferring: slots full` / `deferring: context budget` | front LLM waiter can't join: model slots or `ctxPool` exhausted |
| `deferring: VRAM budget` | front packed job doesn't fit free VRAM (`free_mb`, `resident_mb`, `packed_mb`) |
| `unloading warm model` | eviction; `reason` is `grace-expired`, `equal-or-higher-priority-waiter` or `idle-floor` |
| `unload failed` | llama-swap's unload endpoint errored; the scheduler proceeds as if unloaded |
| `revoke requested` | a preemptible holder (lease or job) was asked to yield to `waiter` |
| `forcing revoke after grace + heartbeat lapse` | a revoked lease neither released nor heartbeated |
| `reaping dead lease holder` / `reaping dead queued lease` | a lease missed its heartbeat TTL |
| `VRAM sample failed; packable jobs will run alone` | `nvidia-smi` failed; packing is off until it recovers |
| `job <state>` | job transition, with `code` (`reason_code`) and `msg` |
| `proxy: rejected` | request refused before queueing (e.g. `context_length_exceeded`) |
| `proxy: client canceled before grant` | the client gave up while queued |
| `proxy: upstream error` | llama-swap failed the proxied request |

## Diagnosing

**"My request/lease/job is waiting."** Usually correct. Check, in order:

1. `GET /api/queue`: who holds the GPU and where the waiter sits. Order is by
   start-by, not priority; a waiter with a long `max_wait` correctly sits
   behind later arrivals with short ones.
2. The latest `deferring…` line for that waiter: warm-model grace (lower
   priority than the warm tier; bounded by its start-by), slots/context, or
   VRAM budget.
3. A holder that is not preemptible (an LLM request, a job without
   `preemption.mode`) blocks revocation for everyone, however urgent the
   waiter.

**A client shows up as `anon` (priority 0).** Its key never reached
turnstile; the key itself is rarely wrong. Test the key alone with
`curl -H "Authorization: Bearer <key>" <server>/whoami`. If that resolves but
the client is still `anon`, the client is not sending the header (some
clients only send their API key to hosts they recognise; configure the key
where the client sends it unconditionally).

**A lease persists after its client died.** It is reaped one heartbeat TTL
(`lease.heartbeatTimeoutSeconds`) after the last poll or heartbeat. If it
isn't, something is still heartbeating it: look for open connections to the
listen port.

**A job was killed unexpectedly.** `reason_code` on `GET /jobs/{id}`:
`vram_exceeded` (compare `peak_vram_mb` with `resources.vram_mb`), `max_s`,
`runtime` (the container runtime failed; check the job's logs and the server
log).
