---
name: turnstile
description: >-
  How to use turnstile, a GPU scheduler, as a consumer — sending LLM requests through its OpenAI-compatible proxy, holding the GPU with a lease, or running a container job on the GPU (/jobs), and what happens to your data on each path. Consult whenever code you are writing or changing needs the GPU turnstile schedules or its local LLMs, talks to turnstile (/v1, /lease, /jobs), or holds a turnstile API key; when migrating a consumer between those paths; or when a turnstile request waits, fails, or is rejected and you need to know why.{{with .Description}} {{.}}{{end}}
---

# Using turnstile

turnstile owns a GPU. Everything that uses that GPU goes through it, one
consumer at a time unless the work can share (see "Sharing" under
Scheduling). The server's address, its GPU, its keys and its settings are
under **This server** at the end of this file; the rest describes every
turnstile server. The server's error messages describe fields that are
invalid or not yet supported.

Do not use the GPU or the model server behind turnstile directly. Anything
that bypasses turnstile can load weights while someone else holds the card,
and both crash with out-of-memory errors.

## Pick a path

| You need | Use | You hold the GPU for |
|---|---|---|
| Chat/completions from a local model | **LLM proxy** `/v1/*` | one request |
| GPU work inside a process you already run (a server, a pipeline worker) | **Lease** `/lease` | from grant to release |
| Run-to-completion GPU work you can package as a container | **Job** `/jobs` | the container's lifetime |
| A GPU-backed server you can package as a container | **Service job** `/jobs` with `kind: service` | until cancelled, idle, or `max_s` |

- Prefer a **job** when the work is batch: input in, files out, then exit.
  turnstile starts the container, enforces the time and VRAM limits, collects
  outputs, and cleans up. A crashed client can't leave the GPU held.
- A GPU-backed server (an inference server, a notebook kernel) can run as a
  **service job**: turnstile starts it, tells you its address once it answers,
  and stops it when idle. Its address is on localhost, for consumers on the
  server's machine or on a node with loopback access (see "Service jobs").
- Use a **lease** when the GPU work has to happen inside a process you
  already run and can't package, or the service must be reachable from
  other machines.
- One process can use several paths. For example, a service can call the LLM
  proxy and submit jobs for heavy batch steps. It must never call the proxy
  **while holding a lease or from inside a running job**: see "Deadlock" below.

## Keys and priority

Every call carries `Authorization: Bearer <key>`. Each key has a name, a
**priority**, and a **maxWait**. Keys are issued by the server's operator
(see **This server**): ask the user for one and give the consumer name, a
suggested priority relative to the named keys listed there, and how long a
request can sensibly wait. Store yours in the consumer's own env file, not in
code. `TURNSTILE_KEY` is a convention; turnstile only sees the HTTP header.

- The proxy and leases accept unknown or missing keys as `anon`, at the
  anonymous priority (below every named key by default) with the default
  maxWait. Nothing fails, but you lose to every named key. If
  the console or the logs show your consumer as `anon`, your key is not being
  sent.
- `/jobs` submit and cancel require a known key (401 otherwise). Only the
  owner can cancel a job.
- `GET /whoami` with your header shows which key the server resolved it to:
  `{name, anonymous, priority, max_wait_s, min_max_wait_s, server_version,
  skill_version}`. Use it to check a key before relying on it.

## Installing on a new machine

```sh
curl -fsSL <server>/install.sh | sh
curl -fsSL <server>/install.sh | sh -s -- --key <key>
```

This puts the `turnstile` binary in `~/.local/bin` (no sudo; checksum
verified), then runs `turnstile setup`, which:

- copies this skill into every agent harness it finds: `~/.claude/skills`
  (Claude Code), `~/.codex/skills` (Codex), `~/.config/opencode/skills`
  (OpenCode), and `~/.agents/skills` (pi and omp). A copy you edited is
  backed up to `~/.local/share/turnstile/skill-backups/` before it's
  replaced; a symlinked skill (a dev checkout) is left alone.
- writes `~/.config/turnstile/client.yaml` (`server`, `key`, mode 0600) and
  checks the key with `/whoami`. The key comes from `--key`, else
  `$TURNSTILE_KEY`, else the existing file, else a prompt (skipped without a
  terminal or with `--yes`).
- installs bash, zsh and fish completion.

Every step is idempotent; `--json` reports them as JSON. The server only
serves its own platform (see **This server**). `turnstile skill update`
refreshes the skill from the server named in `client.yaml` and adds it to
harnesses installed since; run it when `/whoami`'s `skill_version` differs
from `.turnstile-skill.json` in your installed copy.

## Scheduling: when you get the GPU

- **Start-by.** Each request's start-by is its arrival time plus `maxWait`.
  turnstile admits the earliest start-by first, so a short `maxWait` means
  "urgent" and a long one means "whenever". Priority only decides between
  requests that are already past their start-by (overload).
- LLM requests and leases use the key's `maxWait`. Jobs can set `max_wait` per
  job. A job can ask for a longer wait freely, but not one shorter than the
  key's `minMaxWait`; a smaller request is raised to that floor silently. Keys
  without a maxWait get the server's default max_wait.
- A start-by is a target, not a guarantee. With `on_miss: "run"` (the default)
  a late job keeps waiting. With `"fail"` it ends with `max_wait_exceeded`.
- With `on_miss: "fail"`, a job whose estimated start is already past its
  start-by is rejected at submit with `409` (rough estimate, see below), so
  you can fall back or reschedule immediately instead of waiting to fail.
- **Queue preemption does not interrupt LLM requests.** A lease, and a job
  that sets `preemption.mode`, can be asked
  to yield when a *strictly higher-priority* waiter is due: within
  `preemption.graceSeconds` of its start-by, or past it. A
  waiter whose key has a `maxWait` of a few seconds is therefore due at once.
  It also has to be one that can't share the GPU with the current holders, and
  every current holder has to be preemptible (one LLM request
  or non-preemptible job in the mix means nobody is revoked). A lease sees
  `revoke_requested: true`; a job is stopped by turnstile and requeued (see
  "Preemption and retries").
- **Warm model grace.** After an LLM request, a lower-priority waiter can wait
  up to the warm-model grace (never past its start-by) so an agent's next turn finds the
  model still loaded. A lease or job that waits a few minutes after LLM
  traffic is usually this, not a bug.
- `est_start_at` (on queued jobs' `queue` and in `GET /api/queue`) is a
  **lower bound**. Holders
  and waiters that gave no estimate (`est_seconds` / `time.expected_s`) count
  as zero. Give estimates so others' estimates are useful.
- **Sharing.** A shareable job with `resources.vram_mb` can run beside other
  shareable jobs (including model jobs) when they fit the VRAM budget.
  A lease or an exclusive job needs the GPU to itself; an exclusive model
  job can still serve requests for its own model. A job that does not fit
  waits or evicts idle model jobs under the grace policy. `GET /api/queue`
  shows the packing budget under `vram`. The same goes for jobs on other
  machines (see "Jobs on other machines"), so set `vram_mb` there too.
- **Backfill.** When the waiter at the front can't start yet, a later
  packed job runs ahead of it if it fits in free VRAM now *and* its
  `time.expected_s` says it finishes before the front waiter's estimated
  start. So short packed jobs with an honest `expected_s` start sooner.
  Jobs without an estimate, exclusive jobs and leases never backfill, and a
  holder without an estimate blocks all backfill. A backfilled job that
  overruns its estimate is not stopped; it delays the waiter it jumped, so
  don't understate `expected_s`. turnstile fills a missing `expected_s` from
  the image's slowest recent successful run.

## LLM proxy

Point any OpenAI client at `http://<host>:8080/v1` and pass the key as the API
key. Streaming works. Your request waits in the queue with the connection
held open until the model job is ready and a slot is free. Set timeouts to
cover queueing, a possible image pull or weights download, and generation.
If you want a shorter startup wait, send `Prefer: wait=<seconds>`. If the
wait can't be met, turnstile returns `503 model_not_ready` with `Retry-After`;
the model job continues starting. It answers at once when its estimate for the
queue plus the model's start is already longer. A forwarded response has
`X-Turnstile-Job` (the job ID) and `X-Turnstile-Wait` (milliseconds waited for
admission and readiness).

**Upstream providers.** The operator may have connected third-party providers
(such as OpenRouter) that serve some models when the cluster can't, or not soon
enough. A model's `turnstile.upstreams` in the catalog lists them. **Your
request stays in the cluster unless you allow otherwise**, because an upstream
sees your prompt and costs money:

```sh
curl -i <server>/v1/chat/completions -H "Authorization: Bearer $TURNSTILE_KEY" \
  -H "X-Turnstile-Upstream: allow" -H "Prefer: wait=10" \
  -d '{"model": "<model>", "messages": [{"role": "user", "content": "hi"}]}'
```

- `X-Turnstile-Upstream: never | allow`. Without it, the virtual model's or
  your key's default applies, normally `never`. Send `never` for prompts that
  must not leave. A key can be barred from upstreams, and requests without a
  known key never go there. OpenAI SDKs can set both headers per client
  (`default_headers`) or per request.
- `Prefer: wait=<s>` is how long the cluster gets. If it can't start answering
  in time, the request goes upstream instead of returning `503`; `wait=0` uses
  the cluster only if the model is ready now. A model that isn't running and
  has no known start time counts as too slow. Without `Prefer`, a limit set by
  the operator applies; if there is none, you wait for the cluster.
- If no model job can serve the model, the request goes upstream at once. A
  model with `state: "upstream"` exists only there; without permission it gets
  `403 upstream_not_allowed`.
- The response says who answered: `X-Turnstile-Served-By` (`cluster` or the
  provider's name) and `X-Turnstile-Served-Model` (the exact model there).
  Weights and quantization may differ from the cluster's.
- An error from the provider is passed on as it came. `502
  upstream_unavailable` means none could be reached.
- Going upstream also starts the model in the cluster when there is free room,
  so a later request may stay.
- Fields only the cluster's model server knows (such as `chat_template_kwargs`)
  are passed on and may be ignored or rejected there.

`GET /v1/models` (and `GET /v1/models/{id}`) answers at once without queueing,
even while the GPU is busy. Each row carries the standard discovery metadata
the operator configured: `context_length` (per request), `max_output_tokens`,
`input_modalities`, `reasoning`, `supported_reasoning_levels`,
`default_reasoning_level`, `metadata.display_name`. Unconfigured fields are
absent. `turnstile` contains `state` (`cold`, `queued`, `loading`, `ready`),
`warm`, `vram_mb` when configured, `backend` for a virtual model, and
`upstreams` when providers have the model (`state` is `upstream` when only they
do).
`ready_in_s` is 0 when ready, omitted before the first observation, and a
rough estimate from the previous start otherwise. It does not include queue
or image pull time. `GET /healthz` checks liveness without queueing.

Some names are **virtual models** (e.g. `bonsai-agent`, `bonsai-mem`). They
map to a real model with fixed settings. A virtual model has its own context
limit: requests over it get `400 context_length_exceeded` immediately (prompt
estimated pessimistically as chars/3). Model switches cost load time, so keep
to one model when you can.

Use a model ID listed by the catalog: unknown models receive
`404 model_not_found`. `503 no_compatible_gpu` means no machine has the GPU or
driver the model needs; retrying does not help, tell the operator. Send a JSON body containing `model`; invalid JSON
or a missing model gets `400`, and bodies over 64 MiB get `413`.

## Lease API

```
POST /lease                {"est_seconds": 120}        -> 200 {lease_id, status:"granted"}
                                                       or 202 {lease_id, status:"queued", poll_after_ms}
GET  /lease/{id}           -> {status, position, ahead, revoke_requested}
POST /lease/{id}/heartbeat -> {revoke_requested}
POST /lease/{id}/release   (idempotent)
```

Rules that bite:

1. **While queued, poll** `GET /lease/{id}` every `poll_after_ms` (from the
   `POST` response; `GET` does not repeat it). Polling is the heartbeat.
2. **While granted, heartbeat** from a background thread, well inside the
   server's lease heartbeat timeout (a third of it is safe). Once it passes
   without a heartbeat or poll, turnstile assumes you died and gives the GPU
   to someone else *while you are still using it*.
3. **Release in a `finally`.** A leaked lease blocks everyone until it is
   reaped.
4. When `revoke_requested` turns true, stop GPU work at the next safe point,
   free VRAM, and release. Take a new lease to continue.
5. If turnstile is unreachable, proceed best-effort and log it. Don't wedge.

## Jobs API

```sh
curl -H "Authorization: Bearer $TURNSTILE_KEY" http://localhost:8080/jobs -d '{
  "image": "localhost/myjob:latest",
  "command": ["python", "/app/run.py", "--out", "/out"],
  "env": {"MODE": "fast"},
  "resources": {"vram_mb": 4000, "cpu": 4, "mem_mb": 8000},
  "time": {"max_s": 1800, "expected_s": 600},
  "max_wait": 3600,
  "on_miss": "run",
  "outputs": [{"container": "/out"}],
  "idempotency_key": "batch-2026-12-11",
  "labels": {"app": "myjob"},
  "retries": 1,
  "preemption": {"mode": "signal", "grace_s": 30, "checkpoint_dir": "/ckpt"},
  "caches": [{"name": "hf", "container": "/root/.cache/huggingface"}]
}'
```

`201` returns the new job. A valid submission with a reused `idempotency_key`
for the same owner name returns `200` with the existing job, even if it
failed or was cancelled. The key is stored with the job record across
restarts and has no TTL. Generate one key per logical attempt and reuse it
only to retry that submission (e.g. after losing the `POST` response). Use a
new key to run the work again after a terminal failure; a key based only on
an input's hash would return the old job. Unknown fields are rejected (`400`).

**Named specs.** The operator can keep specs on the server under a name
(`GET /jobs/specs` lists them). Submit one with `{"spec": "<name>"}`; the
body may also set `max_wait`, `on_miss`, `idempotency_key` and `labels`
(merged over the spec's), and nothing else. The job's `spec` shows the
resolved fields and `spec.spec` the name. Use `/v1` for specs with a `model`
block: turnstile starts them on demand and stops them when idle or evicted;
they are not submitted through `POST /jobs`.

| Endpoint | |
|---|---|
| `GET /jobs/{id}` | status. `state`: `pending` → `queued` → `running` → `succeeded`/`failed`/`timed_out`/`cancelled`. While queued it includes `queue` (position, `start_by`, `est_start_at`). |
| `GET /jobs/{id}/events` | SSE: replays from the start, then streams updates until a terminal event. Use it instead of polling. |
| `GET /jobs/{id}/logs[?follow=1]` | stdout and stderr together |
| `GET /jobs/{id}/artifacts` | `[{path, size, mod_time}]` |
| `GET /jobs/{id}/artifacts/{path}` · `/artifacts.tar` | one file (Range supported), or all of them as a tar |
| `DELETE /jobs/{id}` | cancel (owner only) |
| `GET /jobs?limit=N` | recent jobs, everyone's |
| `GET /jobs/images` | learned stats per `image` string: `runs`, `peak_vram_mb`, `runtime_p50_s`, `runtime_max_s`, `suggested_vram_mb` (peak × 1.2) |
| `GET /jobs/caches` | the node's shared caches: `[{name, read_only}]` |
| `GET /jobs/specs` | the server's named specs: `[{name, spec, model?, error?}]` (`error` marks an invalid file) |
| `POST /blobs` | upload an input file (the request body): `201 {digest, size}` |
| `GET`/`HEAD /blobs/sha256/{hex}` | read an input file (Range supported), or check that it is there |

Submit status codes: `201` created, `200` existing job (idempotency key),
`400` invalid spec (message names the field), `401` unknown key, `409` the
job can't run as asked: `on_miss: "fail"` and the estimated start is past its
start-by, `resources.disk_gb` exceeds the node's free space, or no machine
meets its GPU requirements (the message says why for each).

SSE sends a `: keepalive` comment every 15 s while open. Allow more than
15 s of read idle time. On disconnect, reconnect to the same job and
ignore events already processed using their numeric `id`; the server
ignores `Last-Event-ID` and replays from the beginning.

Disconnecting does not cancel the job. If you abandon a still-live job
rather than reconnecting or handing it off, send `DELETE /jobs/{id}` with
your key. A `202` acknowledges the request, not that the job has stopped.

Fields:

- `image` (required). See "Images" below.
- `command` replaces **both** ENTRYPOINT and CMD: element 0 becomes the
  entrypoint. Omit it to run the image's own entrypoint and CMD.
- `time.max_s` (required): a hard deadline per attempt, after which the job
  ends as `timed_out` (`max_s`). `time.expected_s` feeds queue estimates and
  backfill; if omitted, turnstile uses the image's slowest recent successful
  runtime and sets `expected_s_learned: true` on the job.
- `resources.vram_mb`: the packing budget and an enforced limit. turnstile
  samples per-container GPU memory at the server's sampling interval and
  kills the job if a sample exceeds the limit plus the server's tolerance
  (`vram_exceeded`). `peak_vram_mb` is the
  largest observed sample, on `GET /jobs/{id}` rather than in SSE events.
  It includes CUDA context overhead but can miss brief spikes or be absent
  if no usage was observed. Measure representative runs and leave headroom.
  Without `vram_mb` the job can still report a peak, but has no VRAM limit.
  `cpu` and `mem_mb` map to `--cpus` / `--memory`; unset means no limit.
  `GET /jobs/{id}` includes `learned` for the image once it has a succeeded
  run; `learned.suggested_vram_mb` is a starting point for `vram_mb`, never
  applied automatically (it is a kill limit, so you decide the headroom).
- `resources.disk_gb`: checked against free space on the node's job
  data disk at submit (`409` if short). Not enforced while running.
- `resources.min_compute_capability` (a number, e.g. `8.6`) and
  `resources.min_nvidia_driver` (a string, e.g. `"580.95.05"`): the oldest GPU
  generation and host driver the image works with. The job only goes to
  machines known to meet them and waits while those are busy. Set them when
  your CUDA build needs it: without them the job may go to any GPU, and
  turnstile does not look at the image to find out.
- `caches`: `[{name, container, read_only}]` mounts a node-configured cache
  (`GET /jobs/caches`) at an absolute `container` path. **Contents are
  shared by every job and owner**: use them for public downloads (model
  weights, pip/HF caches), never for private data, and expect another job may
  have written there. `read_only: true` (or a node-side read-only cache)
  mounts it read-only. An unknown name is a 400 listing the available ones.
- `inputs`: `[{src, container}]` mounts an uploaded file read-only at the
  absolute file path `container`. `src` is its digest, `sha256:<64 hex>`. See
  "Data handling" for uploading.
- `retries`, `preemption`: see "Preemption and retries".
- `max_wait`, `on_miss`: see "Scheduling".
- `env`: plain values. turnstile adds `TURNSTILE_JOB_ID`,
  `TURNSTILE_MAX_S`, `TURNSTILE_ATTEMPT` (1-based) and, with
  `checkpoint_dir`, `TURNSTILE_CHECKPOINT_DIR`; the `TURNSTILE_` prefix is
  reserved.
- `sharing` defaults to `shareable` when `vram_mb` is set (packed, see
  "Scheduling") and `exclusive` otherwise; set `exclusive` to keep a job with
  a VRAM limit alone on the GPU. `shareable` without `vram_mb` is a 400.
- `kind` defaults to `batch`. `placement` is `prefer_local` (default) or
  `local_only`: see "Jobs on other machines". `rented_only`: see "Rented
  machines".

Rejected with `400 … not supported yet (planned for Mx)`:

| Field | Milestone |
|---|---|
| `outputs[].sync: periodic` | M4 |
| `inputs[].src` other than `sha256:…` (or `hf:…` of a `rented_only` job), `outputs[].deliver_to` | M5 |
| `secrets` | M6 |
| `sharing: latency_sensitive`, `ports[].proto: udp` | M7 |
| `gpus` ≠ 1, `nodes`, `gpus_per_node`, `gang` | M8 |

`reason_code` on a finished job: `exited` (see `exit_code`), `max_s`,
`cancelled`, `vram_exceeded`, `max_wait_exceeded`, `no_compatible_gpu` (while
it waited, the last machine that met its GPU requirements was changed; not
retried), `idle` (a service stopped
by `time.max_idle_s`; state `succeeded`), `image` (couldn't resolve the
image), `start` (container failed to start, or its node couldn't fetch an
input), or `runtime` (the runtime failed
mid-run, its node was lost, or a port couldn't be published). `reason` is the human-readable
detail.

Jobs survive turnstile restarts: running containers are adopted and queued
jobs keep their place.

### Rented machines

A job with `"placement": "rented_only"` runs on a GPU machine rented for it
from vast.ai, which costs the operator money. Only for keys the operator allows
(403 otherwise; 400 where the server rents nothing): do not use it unless you
were told to. The job goes to a stranger's machine with its `env` and inputs,
so put no secrets or private data in them.

- Required: `"kind": "service"`, `max_cost_usd`, `command`, and an `image` that
  anyone can pull (a public registry, no login; 400 otherwise) and that
  contains the `turnstile` program:
  `COPY --from=ghcr.io/aiguy110/gpu-turnstile:latest /usr/local/bin/turnstile /usr/local/bin/turnstile`.
- Model files: `"inputs": [{"src": "hf:<owner>/<repo>/<path>", "container":
  "/models/x"}]` (`@<revision>` after the repo; one file each; only for rented
  jobs). The machine downloads them from Hugging Face itself. Prefer this to
  uploading a blob, which reaches the machine slowly. A gated or private file
  needs the operator's token; you need none.
- `max_cost_usd` bounds the worst case (price over the machine's whole life,
  including its start and downloads, plus traffic for its disk). The server has its
  own limit for it (400 above that) and one over all jobs; a job that does not
  fit them is `failed` with `start`, and its message says which limit.
- Not available: model specs, `caches`, `retries`, `preemption`,
  `on_miss: "fail"`.
- `resources.vram_mb`, `disk_gb`, `min_compute_capability` and
  `min_nvidia_driver` choose the machine. CPU, memory and VRAM limits are not
  enforced there. `time.max_s` is limited by the server.
- The job is `queued` until the machine reports (often under a minute, longer
  for a large image); `GET /jobs/{id}/events` says what is happening. Failing
  to get one is `failed` with `start`. The machine is destroyed when the job
  ends, so set `time.max_idle_s` or `DELETE` the job when you are done.

### Jobs on other machines

A server can have more GPU machines (nodes; `GET /api/nodes`, often none).
While its own GPU is busy, a batch or service job may run on a node instead. So may
the model behind a `/v1` request, which changes nothing for you. The job API is
the same wherever it runs; `node` on the job names the node and is absent for
the server's own machine. What differs on a node:

- `endpoints` of a service or of `ports` are on localhost as always; traffic
  passes through the server, so it is slower than on the server's own machine.
- `host.containers.internal` is the node, not the server. A job that needs the
  server machine (such as a service listening there) must set
  `"placement": "local_only"`.
- Shared caches are the node's own, so a download may repeat there. The job
  only goes to nodes that have every cache it names.
- Artifacts appear once an attempt has ended, not while it runs.
- If the node reaches the server via an iroh relay, bulk transfers (like
  inputs and artifacts) are rate-limited and job events report the slow path.
  Pull large datasets and weights directly from their sources on the node.
- If the node is lost, the attempt fails with `runtime` and is retried per
  `retries`, starting without its checkpoint and earlier outputs. The lost
  attempt may still be running for a while, so external side effects must
  tolerate that.
- Some nodes are laptops (`volatile` in `GET /api/nodes`). They only get jobs
  that tolerate interruption: with `retries` ≥ 1 or a `preemption.mode` other
  than `none`. When one is unplugged or goes to sleep, your job is stopped as in
  a preemption (SIGTERM, then SIGKILL after its grace) and requeued, on any machine,
  with its checkpoint and outputs. That adds to `preemptions` and uses no retry.
  Only regular files move, not symlinks (such as a `latest` link), and only files
  the node can read, so write them as the container's root user or
  world-readable. Set neither field to keep a job off laptops.

`localhost/…` images always stay on the server's machine.

### Service jobs

```sh
curl -H "Authorization: Bearer $TURNSTILE_KEY" http://localhost:8080/jobs -d '{
  "image": "localhost/myserver:latest",
  "kind": "service",
  "resources": {"vram_mb": 9000},
  "time": {"max_s": 86400, "max_idle_s": 900},
  "ports": [{"name": "api", "container": 8000, "proto": "http"}],
  "ready": {"http": "/health"}
}'
```

- `ports`: `[{name, container, proto}]`. `proto` is `tcp` (default) or
  `http` (forwarded as TCP for now). Ports work on batch jobs too.
- `ready`: `{"http": "/path"}` (a GET answered 2xx) or `{"tcp": true}` (a
  connection the container accepts and keeps open), checked every 0.5 s on
  `port` (may be left out when there is one port). Without `ready`, the job
  is ready as soon as its ports are published.
- Once ready, `GET /jobs/{id}` has `ready_at` and `endpoints`
  (`{"api": "127.0.0.1:40123"}`), and the events stream a `running` event
  `ready: api=127.0.0.1:40123`. Wait for that event instead of polling the
  container. `endpoints` is empty before ready and after the job ends.
- **Endpoints are on localhost**, forwarded by turnstile. They work on the
  server's machine and on a node with loopback access: there, talk to turnstile
  at the node's own address (such as `http://localhost:8080`) and the
  `endpoints` you read are the node's, valid on that machine only. Don't pass
  them to another machine; have it ask for itself. Machines without a node
  agent can't reach them yet (planned, M4). turnstile does not authenticate them: any
  process on the server's machine or such a node can connect, so a service
  holding private data must check its own credentials. They stop accepting while turnstile itself
  restarts; the adopted job usually gets the same address back, but re-read
  `endpoints` after a reconnect rather than caching it forever.
- `time.max_idle_s` (services only, needs ports): the job is stopped once no
  connection to any of its endpoints has been open for that long, counted
  from ready. It finishes `succeeded` with `reason_code: idle` and is never
  retried. **An open connection counts as traffic even when quiet**: an HTTP
  client's keep-alive pool keeps the service up. Close idle connections, or
  disable keep-alive, if you rely on idle stop.
- A service still needs `time.max_s`; set it to the longest you would ever
  want it up. A service is never preempted unless it opts in with
  `preemption`, so a long `max_s` without preemption holds its VRAM against
  everyone.

### Preemption and retries

Both rerun the same job (same id, same start-by, same output and checkpoint
directories, unless its node was lost; on another machine they are copies);
`attempt` counts runs from 1 whatever ended the previous one
(a retry and a preemption both add 1; `TURNSTILE_ATTEMPT` matches it), and
`GET /jobs/{id}/logs` holds
every attempt, each after a `--- attempt N ---` line. Outputs are **not**
cleared between attempts, so write them idempotently (or under a
per-attempt name) and treat the job's terminal state as the only signal of
success. The SSE stream stays open across attempts (`state: queued` events
between them); size whole-job client timeouts for queue + every attempt.

- `retries` (0–5, default 0): rerun after `exited` with a non-zero code,
  `start`, or `runtime`. Never after `cancelled`, `max_s`, `vram_exceeded`,
  `image` or `max_wait_exceeded`. Use it for transient failures (a flaky
  fetch); a deterministic bug just fails N+1 times.
- `preemption.mode`: `none` (default, never interrupted), `signal` (SIGTERM,
  then SIGKILL after `grace_s`; default the server's job stop grace, max 300) or `kill`
  (no warning). Opting in lets higher-priority work take the GPU from you;
  a laptop node that is unplugged does the same. In exchange you're requeued with your original start-by (by then usually
  past, so you rank by priority among overdue waiters, ahead of everything
  not yet due). Preemptions don't consume `retries`
  (`preemptions` counts them).
- `preemption.checkpoint_dir`: an absolute container path backed by a
  per-job host directory that persists across all attempts (also usable with
  mode `none` for retries). On start, read your progress from it; save
  progress there as you go (after each chunk) and on SIGTERM, then exit.
  The process is PID 1 in the container, so install a SIGTERM handler
  yourself — without one SIGTERM is ignored and you'll be SIGKILLed after
  `grace_s`. Write checkpoints atomically (write a temp file, then rename).
  A checkpoint holds your progress. `inputs` are mounted again on every
  attempt; anything the job downloads itself is not, so if that is expensive,
  keep it in `checkpoint_dir` too (it lasts the whole job).

## Data handling

**What goes in: the image.** Jobs run under the container runtime of the
user the turnstile server runs as (see **This server**), on the server's
machine. turnstile resolves `image` as follows:

- `localhost/...` images are used as built (no pull). For anything else it
  tries a pull first. If the pull fails, it uses the local image
  with that name. Either way the job is pinned to the resolved digest
  (`image_ref`) before it queues, so retagging later doesn't change a queued
  job.
- For your own code, build as the server's user on the server's machine and
  submit the local tag, e.g. `podman build -t localhost/myjob:latest .` with
  `"image": "localhost/myjob:latest"`. No registry or push is needed. Images
  in another user's (or root's) storage are invisible to turnstile.
- `localhost/...` images never run on other nodes. If **This server** names an
  image registry, push there instead (`podman push <registry>/myjob:v1`) and
  submit that name; the job can then run on any node. Pushing needs a password
  from the operator, and everyone who reaches the registry can pull the image,
  so keep secrets out of it.
- A public image (`docker.io/...`) is pulled fresh on every submit, so pin a
  digest for reproducibility.

**The GPU inside the container.** It is attached as the device listed under
**This server**, normally through CDI (`nvidia.com/gpu=all`), which adds the
device nodes, the driver's userspace libraries (`libcuda`, NVML) and
`nvidia-smi`, and nothing else. The image must bring its own CUDA runtime,
cuDNN and so on: an `nvidia/cuda` base image or pip wheels. Pick a CUDA
runtime no newer than the server's driver supports (driver version under
**This server**; NVIDIA's CUDA compatibility table maps it), and match
library versions to your framework.

**Network.** With rootless Podman, jobs use its default network (pasta).
They have outbound internet and LAN access. Inbound connections reach only
declared `ports`, through turnstile's loopback endpoints (see "Service
jobs"). From inside a job, the server machine's own services are at
`host.containers.internal`. Those services see the connection coming from
the machine's **LAN address**, not 127.0.0.1 or a VPN/tailnet IP. A host
service that only listens on loopback, or only trusts loopback or tailnet
sources, won't accept job traffic. Bind it so the job can reach it, and
authenticate each request. A bind to `0.0.0.0` also exposes the listener on
the LAN; don't treat a random port as access control.

**What goes in: data.** Upload the file, then name it by digest in `inputs`.
Both calls need a known key:

```sh
hex=$(sha256sum data.bin | cut -d' ' -f1)
auth="Authorization: Bearer $TURNSTILE_KEY"
curl -sfI -H "$auth" <server>/blobs/sha256/$hex >/dev/null ||
  curl -sf -H "$auth" -X POST -T data.bin <server>/blobs
# in the job: "inputs": [{"src": "sha256:'$hex'", "container": "/in/data.bin"}]
```

- An input is one file; for a directory, upload a tar and unpack it in the
  job. The mount is read-only, so copy the file if you need to change it.
- The job gets the file on whichever machine it runs, with the digest
  verified. It is there again on every attempt.
- A file nobody used for 14 days is deleted; submitting a job with it or
  checking for it counts as use, and an unfinished job keeps its inputs. A
  submit naming a deleted file is a `400` ("the server has no blob"): upload it
  again. Do the check above before each submit.
- Anyone with a key **and the digest** can read an input, and `GET /jobs` shows
  digests to everyone. Encrypt a file that other consumers must not read.

Also:

- Put code and model weights **in the image**, or download public weights
  into a shared cache (`caches`, see Jobs API) so later runs reuse them.
  Nothing else persists between jobs (a job's own `checkpoint_dir` persists
  only across its own attempts).
- Pass small parameters through `command` or `env`. The whole spec must be
  under 1 MiB.
- There are no bind mounts of arbitrary host paths. A job sees only its
  outputs, its inputs, its checkpoint dir and the caches it names.

**What comes out.** Every `outputs[].container` directory starts empty and
world-writable. When the job ends, whatever it wrote there is served at
`/jobs/{id}/artifacts`, under the directory name with `/` replaced by `_`
(`/out` → `out/`, `/data/res` → `data_res/`). Write only what you want to keep
there. Everything else in the container is discarded when it is removed.
Artifacts and logs stay on the server until deleted by hand; there is no
expiry yet. `deliver_to` (push results elsewhere) is M5.

**Who can see it.** Treat everything as visible to anyone who can reach the
server:

- `GET /jobs`, `/jobs/{id}`, logs, and artifacts need **no key**. The job
  record includes the full spec, **including `env` and every `command`
  argument**. URLs in either field are visible too, including tokens in the
  path or query string.
- **Never put private credentials or data in the spec, logs, or artifacts.**
  `secrets` is M6. Until you have a separate secure delivery channel, keep
  credentialed work outside the job.
- LLM traffic through the proxy is recorded in the console's **activity
  history**: prompts, model output, and tool calls, for the server's
  retention (7 days by default), viewable by its admins. API keys and auth
  headers are never recorded. Don't send data through the proxy that
  shouldn't sit on the server's disk.
- A request you allow to go upstream is also sent to that third party (see
  "LLM proxy").

## Deadlock: calling turnstile from GPU work

While you hold the GPU (a granted lease or a running job), any `/v1/*` call
from your own work waits in the queue behind **you**, so it hangs until your
client times out (`GET /v1/models` is the exception: it never queues). Never
call the proxy while holding the GPU, and never call the model
server directly to get around it. Split the work instead: do the LLM calls before or
after the GPU section, or submit them as separate requests from outside the
job.

## Migrating a lease consumer to jobs

1. Split the GPU work into a script with a clear input → output contract.
2. Containerize it with the weights baked in. Build it as the server's user
   on the server's machine.
3. Measure representative runs with no `vram_mb`. Read `peak_vram_mb` on
   the job record (or `GET /jobs/images` once there are a few runs), then
   set `vram_mb` with headroom for unseen spikes and workload variation.
4. In the calling process, swap the lease block for submit → wait for the
   terminal event over SSE → fetch artifacts. Map `reason_code` to your own
   error handling. Reuse `idempotency_key` for submission retries only; use
   a new key for a new run. If you abandon a live job, cancel it.
5. If the work is long and can resume, opt into `preemption` with a
   `checkpoint_dir` so higher-priority work can interrupt it without losing
   progress; add `retries` for transient failures.
6. A lease client that only exists to serve requests from a GPU process can
   become a service job when its callers run on the server machine; keep the
   lease path for anything that must stay in-process or be reachable from
   other machines.

{{.Section}}
