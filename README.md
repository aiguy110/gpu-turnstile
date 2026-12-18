# turnstile

A single-GPU arbitration service. `turnstile` owns **one priority queue** for a
shared GPU and hands access out one consumer at a time.

It presents two front doors over the same queue:

- **Transparent OpenAI-compatible proxy** — sits in front of
  [`llama-swap`](https://github.com/mostlygeek/llama-swap) at `:11434`. LLM
  clients (e.g. `pi`, `hermes`) point their base URL at turnstile and need no
  other change; turnstile holds the connection until the client wins the GPU,
  then reverse-proxies to llama-swap.
- **Cooperative lease API** — non-LLM GPU jobs (e.g. `transcriber` Whisper,
  `reconstructor` 3D reconstruction) `POST /lease`, poll until granted, do their work,
  and `POST /lease/{id}/release`. Advisory (not enforced), poll-based (no
  client-side HTTP server required).

## Scheduling

- **Start-by ordering.** Every waiter has a start-by: when it was submitted plus
  its `max_wait`. The queue admits the earliest start-by first. LLM requests
  and leases get their key's `maxWait`; jobs may set `max_wait` but never below
  their key's `minMaxWait`. Keys without `maxWait` (and anonymous callers) get
  `defaultMaxWait` (300 s). Under overload — waiters already past their
  start-by — the key's **priority** decides.
- In-progress LLM requests are never killed. In-progress **leases** and jobs
  that opt in with `preemption.mode` can be asked to yield
  (`revoke_requested`) when a strictly higher-priority waiter would otherwise
  miss its start-by (it is due within `preemption.graceSeconds`) — only when
  every holder is preemptible. turnstile stops such a job itself and requeues
  it.
- **Backfill:** while the front waiter is blocked, a later packable job with an
  estimate (`time.expected_s`) runs ahead of it if it fits in free VRAM now and
  is expected to finish before the front waiter's estimated start.
- **Demand-driven dynamic TTL:** the resident LLM model stays warm indefinitely
  while nothing is waiting. Once a competitor is pending, a configurable grace
  TTL protects multi-call agent turns before the model is evicted (via
  llama-swap's synchronous `POST /api/models/unload/{model}`). Only a *strictly
  lower*-priority waiter waits out that grace, and never past its own start-by;
  an equal-or-higher-priority waiter collapses it to zero (so a client never
  blocks behind its own stale warm cache when switching models).
- `GET /api/queue` shows each waiter's `start_by` and a rough `est_start_at`.
- **Co-admission (opt-in per model):** a model listed under `models:` with
  `slots: N` runs up to N LLM requests at once (llama-server `--parallel N`). The
  front waiter joins the current holders when it is an LLM request for the same
  model, a slot is free, and (with `ctxPool`) the in-flight requests' estimated
  `prompt + max_tokens` plus its own fits the pool. It never skips ahead: if the
  front waiter can't join, everyone behind it waits too. Leases and other models
  still need an idle GPU. Models without an entry behave exactly as before.
- **Model catalog:** `GET /v1/models` and `GET /v1/models/{id}` are answered from
  `models:` and `virtual:` without queueing, with standard discovery metadata
  (`context_length`, `max_output_tokens`, `input_modalities`, `reasoning`,
  `supported_reasoning_levels`, `metadata.display_name`) and the model's state
  under `turnstile` (`cold` / `loading` / `ready`). `GET /healthz` is a cheap
  liveness check.
- **Virtual models:** names under `virtual:` map to a real `models:` entry. The
  proxy rewrites `model` to the backend, deep-merges `inject` into the body
  (e.g. turn thinking off, pin `id_slot`), and answers 400
  `context_length_exceeded` without queueing when the estimate exceeds `maxCtx`.
  Eviction, warm tracking, and slots all use the real name; the alias shows in the
  console and activity history. Prompt tokens are estimated as `ceil(chars/3)`
  (pessimistic) over messages, tool definitions, and `prompt`/`input`; bodies over
  4 MiB are forwarded untouched and budgeted as the whole pool.

## Layout

```
cmd/turnstile      entrypoint
internal/types     shared types + interfaces (the frozen contract)
internal/queue     priority queue + scheduler goroutine
internal/proxy     OpenAI reverse proxy + admission
internal/lease     lease / poll API
internal/keys      API-key store + priority mapping
internal/web       console + live queue visualization
internal/llamaswap unload client
internal/jobs      container jobs: spec, SQLite job store, lifecycle, /jobs API
internal/node      container runtime driver (podman/docker CLI), GPU inventory
internal/nodes     cluster node registration: controller registry, node agent
internal/install   /install.sh, /dl/{os}-{arch}, /skill, /whoami
internal/setup     client side: turnstile setup, skill update, completion
internal/update    client side: turnstile update (replace binary from a release)
skills/turnstile   the consumer skill (embedded in the binary)
```

The console's **LLM activity** view follows running responses live and retains a
bounded local history. It shows normalized model text plus generic, expandable
tool-call arguments/results; it never records authorization headers or API keys.
Retention, history size, and per-output capture limits are configured under
`activity`.

## Installing on a consumer machine

`curl -fsSL http://<server>:8080/install.sh | sh` downloads the server's own
binary (it serves only its own platform), verifies its sha256, installs it to
`~/.local/bin`, then runs `turnstile setup`: it installs the server's consumer
skill (the repo's contract plus a "This server" section the server renders
from its `site:` config, settings, GPU and named keys)
into every detected agent harness, writes `~/.config/turnstile/client.yaml`,
checks the key with `GET /whoami`, and installs shell completion. Pass a key
with `| sh -s -- --key <key>` or `TURNSTILE_KEY`. `turnstile skill update`
refreshes the skill from the server later. `turnstile update` replaces the
binary with the latest CI build from GitHub Releases (sha256-verified) and
refreshes the skill. Details are in `skills/turnstile/SKILL.md`.

## Config

Copy `config.example.yaml` to `config.yaml` and edit. See that file for the
key → priority map, llama-swap upstream URL, listen port, and TTL knobs.
Running, inspecting and debugging a server: [docs/operations.md](docs/operations.md).

## Cluster nodes (experimental)

Other GPU machines can register with a turnstile controller and report their
GPU inventory with `turnstile node run`; each node authenticates with its own
token from the controller's `nodes:` config. Nothing is scheduled on them yet.
Setup: [Adding a node](docs/operations.md#adding-a-node).

## Container jobs (experimental)

With `jobs.runtime` set, turnstile also runs OCI container jobs itself. A job
goes through the same queue as LLM requests and leases and is stopped at its
`time.max_s` deadline. A job with `resources.vram_mb` is packed: it runs next
to other such jobs and next to llama-swap's resident model (counted at its
measured footprint) when its `vram_mb` fits in free GPU memory, less
`jobs.vramReserveMB` (default 512); otherwise it waits, or evicts the model
under the usual grace rules. A job without `vram_mb` holds the GPU alone. It
survives a turnstile restart: running containers are adopted, queued jobs
resume. The console's **Jobs** view lists recent jobs.

```sh
curl -H "Authorization: Bearer $KEY" localhost:8080/jobs -d '{
  "image": "ubuntu:24.04",
  "command": ["sh", "-c", "nvidia-smi > /out/gpu.txt"],
  "time": {"max_s": 600},
  "max_wait": 1800,
  "outputs": [{"container": "/out"}]
}'
```

`max_wait` (seconds, optional) sets the job's start-by; omitted, it is the
key's default. With `"on_miss": "fail"` a job still queued at its start-by
fails with `reason_code: max_wait_exceeded`; the default `"run"` keeps it
queued, and with `"fail"` a job whose rough estimated start is already past its
start-by is rejected at submit (409). While queued, `GET /jobs/{id}` includes
`queue` (position, `est_start_at`).

- `retries` (0–5) reruns a job after a non-zero exit, a start failure or a
  runtime failure (not after `max_s`, `vram_exceeded`, cancel or image
  errors). `attempt` and `TURNSTILE_ATTEMPT` count runs from 1; logs append
  per attempt; `time.max_s` applies per attempt.
- `preemption: {mode: signal|kill, grace_s, checkpoint_dir}` makes a job
  preemptible: it gets SIGTERM (then SIGKILL after `grace_s`) or is killed,
  and is requeued with its original start-by (`preemptions` counts). The
  host directory behind `checkpoint_dir` persists across attempts
  (`TURNSTILE_CHECKPOINT_DIR`); resume from it.
- `caches: [{name, container, read_only}]` mounts a node cache configured
  under `jobs.caches` (e.g. a Hugging Face cache). Cache contents are shared
  by every job and owner. `GET /jobs/caches` lists them.
- `resources.disk_gb` is checked against free space on `jobs.dataDir` at
  submit (409 when short); it is not enforced while running.
- Each succeeded run records peak VRAM and runtime per `image`:
  `GET /jobs/images`, and `learned` on `GET /jobs/{id}` (with
  `suggested_vram_mb`). A spec without `time.expected_s` gets the slowest
  recent runtime. `vram_mb` is never filled in automatically.

Named specs live in `jobs.specsDir` (default `specs/` next to the config
file), one `<name>.yaml` per spec, holding the fields of a `POST /jobs` body
in YAML. Submit one with `{"spec": "<name>"}`, optionally with `max_wait`,
`on_miss`, `idempotency_key` and `labels`; `GET /jobs/specs` lists them.
Files are read on every use, so adding or editing one needs no restart; an
invalid file is reported at startup and in the listing. Quote YAML values
that must stay strings (`command: ["true"]`, `env: {N: "1"}`). A `model:`
block makes a service spec an LLM server for the coming `/v1` router (see
ROADMAP.md):

```yaml
# specs/qwen3.6-27b.yaml
kind: service
image: ghcr.io/ggml-org/llama.cpp:server-cuda
command: [/app/llama-server, --hf-repo, "unsloth/Qwen3.6-27B-GGUF:Q4_K_M",
          --host, 0.0.0.0, --port, "8080", --parallel, "2", -c, "65536"]
env: {HF_HOME: /hf}
caches: [{name: hf, container: /hf}]
resources: {vram_mb: 20000}
time: {max_s: 604800, max_idle_s: 900}
ports: [{name: api, container: 8080, proto: http}]
ready: {http: /health}
model:
  slots: 2               # the server's --parallel
  ctx_pool: 65536        # the server's -c
  display_name: Qwen 3.6 27B
  reasoning: true
  # also: served_name (default: the spec name), port (default: the only
  # port), context_length, max_output_tokens, vision, reasoning_levels,
  # default_reasoning_level
```

`GET /jobs/{id}` (status), `/events` (SSE), `/logs[?follow=1]`,
`/artifacts` (listing), `/artifacts.tar`, `/artifacts/{path}`;
`DELETE /jobs/{id}` cancels. Submitting and cancelling require a known API key.

`resources.vram_mb` is a hard limit: turnstile samples each job container's GPU
memory with `nvidia-smi` (CUDA context included) and kills a job that goes over
it (plus `jobs.vramToleranceMB`). A finished job's `reason_code` says why it
ended — `exited` (see `exit_code`), `max_s`, `cancelled`, `vram_exceeded`,
`max_wait_exceeded`, `idle`, `image`, `start`, `runtime` — and `reason` gives the
detail, e.g. `killed: used 1240 MiB of GPU memory, over its limit of 1024 MiB
(resources.vram_mb)`. The
terminal SSE event carries the same `reason_code`; `peak_vram_mb` records the
most GPU memory the job was seen using.

`kind: service` jobs run a server: `ports` are published on the node's
loopback and forwarded by turnstile, `ready` (an HTTP path or a TCP check)
gates when `GET /jobs/{id}` lists their `endpoints`, and `time.max_idle_s`
stops the job once no connection has been open that long (`reason_code:
idle`).

Spec fields from later milestones (inputs, secrets, ...) are rejected
with a pointer to ROADMAP.md.

## Status

Under active development. See the design/plan for full details, and
[ROADMAP.md](ROADMAP.md) for the planned move to running GPU jobs directly.

## License

MIT; see [LICENSE](LICENSE).
