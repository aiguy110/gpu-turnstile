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

- **`/v1/models` lists named model specs and virtual models.** The catalog
  never queues. A missing model is not routable; check `GET /jobs/specs` for
  invalid files. `GET /healthz` is the liveness probe.
- **Set an admin password** once, on the server, with
  `turnstile admin passwd -config <config.yaml>`. Until then nobody can manage
  keys in the console or see its LLM activity. See
  [Admin login and keys](#admin-login-and-keys).
- **The rest is open.** Queue, hold history, nodes, and jobs with their logs and
  artifacts are readable without a login, and `/v1` and leases accept callers
  without a key. Expose `listen` only on a network you trust.
- **Site facts for consumers** (public URL, who issues keys, network notes,
  reference clients) go in the `site:` block of the config. The consumer skill
  served at `GET /skill` renders them, with the effective settings, the GPU
  and the named keys, into its "This server" section. Keep them out of the
  repo. Consumers pick changes up with `turnstile skill update`.

### Admin login and keys

The admin password guards minting, listing and revoking keys (`/api/keys`) and
LLM activity (`/api/activity`: prompts and model output). Log in on the
console; a login lasts 30 days and survives restarts. Five failed attempts from
one address within a minute block that address for the rest of it. Setting a new password ends all
logins. Over plain HTTP the password and the login cookie can be read on the
network, so use a VPN or a TLS proxy (which must keep the `Host` header and set
`X-Forwarded-Proto`). Browsers send the cookie to every port of the host, so
other web services there could read it: run only ones you trust.

Keys minted in the console take effect at once and are kept in `keysDB`
(default `keys.db` next to the config, mode 0600, with the password and logins).
It holds only their hashes: a key is shown once, afterwards only its last four
characters. Replace a lost key: mint one with the same name, move the client
over, then revoke the old one. Jobs belong to the name, so the new key can still
manage them.

Keys under `keys:` in the config work as before and are listed as `config file`.
A key revoked in the console stays revoked, even if the config still has it; to
bring the client back, give it a new key.

On the server itself no login is needed: whoever can write `keysDB` is an admin.
Scripts can use these while the server runs, with `-config` as above:

```sh
turnstile admin keys
turnstile admin mint --name batch --priority 10 --max-wait 900   # prints the key
turnstile admin revoke <id>
```

Back up `keysDB` with the config: without it, minted keys are gone and revoked
config keys work again. The server logs `key minted`, `key revoked`, `admin login`
and `admin login failed` with the client's address; the commands above log
nothing.

### Serving models

Enable `jobs.runtime` and put one `<model-id>.yaml` file in `jobs.specsDir`
per model. See the [example spec](../README.md#container-jobs-experimental).
Use an HTTP readiness check that waits for weights to load, match `slots`
and `ctx_pool` to the server's concurrency and context flags, and set
`served_name` to the model ID the server accepts when it differs from the
filename. Size the VRAM limit for the whole container at full concurrency.
Configure a shared weights cache (for example, `jobs.caches.hf`) and mount
it at the path the server uses. The model server fetches weights on its
first run; turnstile does not prefetch them.

A model runs on the controller's machine or on a node (see
[Jobs on nodes](#jobs-on-nodes)), one copy at a time; clients cannot tell which.
Before the first node joins, check each model spec:

- Set `placement: local_only` if its weights are files you put on the
  controller's machine. A node with a cache of the same name passes the check
  for it, whatever is in that cache.
- Otherwise the image must be in a registry, and the server must download its
  weights into the cache itself.
- Set `resources.vram_mb`, so that it only goes to a GPU large enough and can
  share it.
- If its image needs a recent GPU or driver, set
  `resources.min_compute_capability` or `resources.min_nvidia_driver` (quoted:
  `"580.95"`). With no machine that meets them, requests get
  `503 no_compatible_gpu` with the reason.
- `retries` is how often one waiting request starts the model again after its
  server failed or its node was lost. The job itself is never rerun. A request
  already sent to the server fails, also one sent while its node is gone but not
  yet `lost`.

A `/v1` request starts the model if needed; `POST /jobs` does not start model
specs. Edits are read without a controller restart, but do not alter an
already running container. The catalog's `ready_in_s` is a rough estimate
from the last observed container-start-to-ready interval, not a bound on
queue, image pull, or an uncached weights download.

### Upstream providers

`upstreams:` names third-party OpenAI-compatible providers and `upstreamModels:`
the models each has (see `config.example.yaml`). Both are read at startup. Keep
the provider's key in its own file, mode 0600, and set a spend limit on it at
the provider: turnstile has no budget of its own yet.

**Which requests may leave.** Only a `POST` for a mapped model, sent with a
known key. The first of these that says something decides:

1. `upstream: forbid` on the key: never.
2. The request's `X-Turnstile-Upstream: never | allow`.
3. `upstream:` of the virtual model it names.
4. `upstream:` of the key (`never` or `allow`).

Nothing set means never. Callers without a known key never leave, so an open
port cannot spend the provider's credit.

**When they leave.** At once if the model has no valid spec, or its job fails
before the first response byte. Otherwise only with a wait limit: the request's
`Prefer: wait=<s>`, else the virtual model's `wait`, else the model's `wait` in
`upstreamModels:`. The request leaves at once if the estimate for queue plus
model start exceeds the limit, or if a model that is not running has no estimate
(never started before, or behind a holder that gave none). Otherwise it leaves
when the limit runs out. Without a limit it waits for the cluster.

- A request that leaves also starts its model for the next one, but only on
  free GPU room: such a job (`spare=true` in `model job submitted`) never
  evicts or delays anything, and ends `max_wait_exceeded` after 30 s without
  room.
- Providers listed under `at` are tried in order; the next is tried when one is
  unreachable or answers 401, 402, 403, 404, 408, 429 or 5xx.
- The provider gets the body, `Content-Type` and `Accept`, with its own key and
  model name. A virtual model's `inject` is meant for the cluster's model server
  and is left out; `upstreamInject` and the mapping's `inject` apply instead.
  OpenRouter's `models` fallback list is dropped. Everything else, including the
  order of keys (which models read as the order of options), is sent as the
  client wrote it, as it is to a model job.
- The console's activity view shows the provider and model that served a
  request; prompts and output are recorded as for the cluster.
- Paths are appended to `url` in place of `/v1`, so any endpoint the provider
  offers works.

**Upgrading from llama-swap:** back up both the running binary and its
config. Translate each existing model's launch command and metadata into a
model spec, retaining its public model ID and any `virtual:` aliases. Move
metadata from `models:` to each spec's snake_case `model:` block. Check the
runtime, model images, devices and weights cache before switching. Remove
`llamaSwap:` and `models:` from the new controller config (the new binary
rejects them); keep `ttl:` if you tuned the warm grace. Drain traffic, stop
llama-swap before starting the new controller, then verify the catalog and
complete a cold request for a real model and a virtual alias. For rollback,
stop the new controller and its model containers, then restore the old
binary, config and upstream before resuming traffic.

### GPU node preflight

On a candidate NVIDIA worker, run this as the non-root runtime user, with
no scheduled GPU work in flight:

```sh
turnstile node inventory
podman info --format '{{.Host.Security.Rootless}}'
podman run --rm --device nvidia.com/gpu=all docker.io/library/ubuntu:24.04 \
  nvidia-smi --query-gpu=uuid,driver_version --format=csv,noheader
```

The inventory command reports GPU UUIDs, driver versions, compute
capabilities (left out when nvidia-smi is too old to tell) and total/free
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

### Adding a node

Worker machines register with the controller, report their GPU inventory and
run jobs for it (see [Jobs on nodes](#jobs-on-nodes)). Update the controller
before its nodes, and keep both on the same build.

1. Generate a token for the node, e.g. `openssl rand -base64 32`. It is the
   node's own credential: it must differ from every API key and from every
   other node's token, and it does not work as an API key.
2. Add the node to the controller config and restart the controller:

   ```yaml
   nodes:
     - name: workstation        # path segment: no "/", "?", "#" or "%"
       token: "<token>"
   nodeTimeoutSeconds: 60      # lost after this long without a report
   # nodesDB: nodes.db         # default: next to the config file
   ```

3. On the node, install the `turnstile` binary, put the token in an env file
   readable only by the runtime user (`~/.config/turnstile/node.env`, mode
   0600, containing `TURNSTILE_NODE_TOKEN=<token>`), and run the agent as a
   user service, `~/.config/systemd/user/turnstile-node.service`:

   ```ini
   [Unit]
   Description=turnstile node agent
   After=network-online.target

   [Service]
   EnvironmentFile=%h/.config/turnstile/node.env
   ExecStart=%h/.local/bin/turnstile node run --controller http://<controller>:8080 --name workstation
   Restart=on-failure
   RestartSec=10
   # Exit status 3: the controller rejected the name or token; restarting won't help.
   # Exit status 2: wrong flags, or a machine with a battery without --volatile.
   RestartPreventExitStatus=2 3

   [Install]
   WantedBy=default.target
   ```

   `systemctl --user enable --now turnstile-node`, plus
   `loginctl enable-linger <user>` so it runs without a login session.
   `--token-file PATH` reads the token from a file instead; the token is
   never a command-line argument.

4. To let the node run jobs, add to `ExecStart`:

   | Flag | Meaning |
   |---|---|
   | `--runtime podman` | Container runtime (`podman` or `docker`). Without it the node only reports. |
   | `--device nvidia.com/gpu=all` | Device given to every job container; repeatable. |
   | `--cache hf=/srv/hf` | Shared cache that jobs mount by name; append `:ro` for read-only; repeatable. |
   | `--volatile` | For a laptop: see [below](#laptops-and-other-volatile-nodes). A machine with a battery runs no jobs without it (or `--volatile=false`). |
   | `--data-dir PATH` | Job state, inputs and output, default `~/.local/share/turnstile/node-jobs/<name>`. Two agents must not share it. |

   Do not do this for an agent on the controller's own machine: jobs already
   run there. The controller recognizes such an agent by its GPU UUID or
   hostname and never gives it a job while `jobs.devices` is set.

5. To give programs on the node the API and job ports on localhost, add
   `--listen 127.0.0.1:8080` to `ExecStart` (see
   [Loopback access](#loopback-access)). This works without `--runtime`, and on
   a machine without a GPU. On the controller's own machine it is not needed.

The agent probes the GPUs once at startup (as `turnstile node inventory`
does) and reports that cached inventory on every heartbeat, a third of
`nodeTimeoutSeconds`. After that it runs `nvidia-smi` only while the node has a
job, so an idle hybrid laptop's discrete GPU can suspend; restart the agent
after changing GPUs or drivers. A failed probe is reported as `probe_error`
and retried after 30 s, doubling to 10 min. Network errors and other failed reports
are retried with backoff (2 s, doubling to 1 min); only a 401 stops the agent.

Job containers on a node are named `turnstile-node-<job id>-<attempt>` and
labelled `turnstile.node=<name>`. They keep running while the agent or the
controller is down. The agent stops a job at its `max_s`, so with the agent
down that happens only once it is back. An exited container is kept until the
controller has its log and outputs. At its first contact with the controller the agent
removes containers with its label that it has no state for.

`GET /api/nodes` lists the configured nodes with their last report and
`status`: `online`, `lost` (no report within `nodeTimeoutSeconds`) or `never`.
Nodes removed from the config are not listed. `stream_open` says whether the
node holds its desired-state stream (`GET /nodes/{name}/desired`), over which
the controller sends it work; it does not affect `status`. An `online` node
with `stream_open: false` for more than a minute runs a binary older than the
controller, or a proxy between them cuts long responses: the node
logs `desired-state stream lost` with the reason once per outage and keeps
retrying. `runtime` is empty for a node that runs no jobs. `jobs` holds the
state of each job on the node, with a `reason_code` once it ends, and
`desired_revision` the newest desired state the node has acted on. The
controller logs `node registered` on a node's first report, `node back` when a lost node
reports again, and `node GPU probe failed` when a node's probe error changes.

### Adding a node over iroh

Use iroh if a node cannot reach the controller's HTTP listener. The node
still needs an entry and a unique bearer token in `nodes:` as above.

1. Set `iroh: { enabled: true }` on the controller and restart it. It creates
   an identity in `iroh.key` next to the config. Keep it private and back it up
   with `nodes.db`. Replacing the identity requires new invites. Allow inbound
   UDP on `iroh.port` (default `7844`) if you want direct connections. Unless
   `iroh.advertise` lists IPs, the controller offers its private LAN addresses.
   Nodes can also connect via `iroh.relays` (defaults to iroh's public relays);
   the controller starts on the nearest one that answers within 3 seconds.
2. On the controller, run `turnstile admin invite -config config.yaml workstation`.
   Pass the invite privately to that node's operator. It expires after one
   hour (`-valid` changes this); issuing another for the same name invalidates
   the earlier one. The first key to redeem it may retry until expiry.
3. As the node's runtime user, run `turnstile node join` and paste the invite
   when prompted. This keeps it out of shell history and process lists. In
   the node unit above, remove `EnvironmentFile` and use
   `ExecStart=%h/.local/bin/turnstile node run --name workstation` without
   `--controller`. Add the same job or loopback flags as for a direct node.
   If using `--data-dir`, pass the same path to `join` and `run`. Keep
   `RestartPreventExitStatus=2 3`: an unjoined node exits 2, a rejected node
   exits 3.

A node behind a forwarded UDP port, such as a container with published ports,
should offer it, or the connection may stay on a relay:
`--iroh-port 7844 --iroh-advertise <public IP>:<public port>`.

`GET /api/nodes` reports `iroh: "direct"` or `"relay"` while a node is
connected over iroh. Check the controller log for `iroh listening`, `node
joined over iroh` and `node connected over iroh`. Relays see network addresses
and traffic volume, not the contents. A relay limits bulk transfers, including
blobs and artifacts, to `iroh.relayLimitKiBps` (default 64) per direction per
node; job events report when files go through a relay. Have the node fetch
large datasets and weights from their own sources rather than uploading them
to the controller.

To disconnect a node and invalidate its invite, run
`turnstile admin revoke-node -config config.yaml workstation`. This does not
revoke its plain HTTP bearer token. Rotate that token and restart the
controller if the node should lose HTTP access too.

### Rented nodes

Node names starting with `rented-` are reserved for machines rented for a single
job (`rented-<job ID>`), and the config refuses them. Such a node is not in the
config but in `nodes.db`, and `GET /api/nodes` lists it. It can use only its own
part of the node API and read its job's inputs: anything else is answered 403, or
401 with a wrong token, an input of another job or after the node was removed.
Of each attempt, such a node can send at most 256 MiB of log and 4 GiB of
outputs or checkpoint at a time.

### Renting machines

With a `rental:` block, a service job with `"placement": "rented_only"` gets a
vast.ai machine of its own, which is destroyed when the job ends. It needs
`jobs.runtime` and `iroh.enabled`.

```yaml
rental:
  apiKeyFile: vast.key      # the vast.ai API key and nothing else
  keys: [alice]             # names of the API keys that may rent
  maxPricePerHour: 0.40     # US dollars
  maxCostPerJob: 1          # US dollars; a job's max_cost_usd is at most this
  maxTotalCost: 2           # US dollars, all jobs together, ever
  # maxLifeSeconds: 7200      one machine's; a job's time.max_s must leave
  #                           startTimeoutSeconds + 300 of it
  # startTimeoutSeconds: 600  from the order until the machine's agent reports
  # lostAfterSeconds: 600     without the controller, a machine destroys itself
  # diskGB: 16                of a machine, at least
  # countries: [US, CA]       ISO codes; empty = anywhere
  # maxMachines: 1            at once; further jobs wait
  # hfTokenFile: hf.token     a Hugging Face token, best a read-only one, for
  #                           `hf:` inputs; without it only public files
```

- The cheapest offer is taken that is verified, on demand, with one GPU, that
  meets the job's `vram_mb`, `disk_gb` (plus the size of its `hf:` inputs,
  rounded up to GiB), `min_compute_capability` and
  `min_nvidia_driver`, and whose worst case is within the limits.
- The worst case is the price times the machine's whole life (start timeout,
  `max_s`, 5 minutes and the time to download the `hf:` inputs at 20 MiB/s),
  plus the machine's disk filled and sent back at the
  offer's traffic prices. It is reserved before the order. It must be at most
  the job's `max_cost_usd`, and fit what is left of `maxTotalCost`; else the
  job fails.
- When the machine is gone, the reservation shrinks to the time it existed and
  the reserved traffic. A day later it is replaced by what vast.ai billed (after
  a week without a bill, the estimate stands). A bill can exceed the reservation:
  traffic beyond the disk's size, or a machine that could not be destroyed.
- `maxTotalCost` never resets: raise it to allow more. The records are the
  `costs` table of `rentals.db`:
  `sqlite3 rentals.db 'select sum(usd) from costs'`.
- The job's `image` must be pullable without a login from a registry on the
  public internet, for linux/amd64: submit asks the registry as a stranger,
  refuses the job otherwise, and pins the image to the digest. No registry
  login is ever sent to a rented machine, so an image that you will not publish
  cannot run there. The image needs turnstile's program (a static linux binary,
  found as `turnstile` in `PATH`):

  ```
  FROM your/server:tag
  COPY --from=ghcr.io/aiguy110/gpu-turnstile:latest /usr/local/bin/turnstile /usr/local/bin/turnstile
  ```

  The release workflow publishes that image with every release.
- `inputs` may name files of Hugging Face model repositories,
  `hf:<owner>/<repo>[@<revision>]/<path>`. Submit looks each one up with
  `hfTokenFile`'s token, refuses the job if it cannot be read, and pins the
  commit. A file stored with LFS or Xet is downloaded by the rented machine
  itself, through a link that the controller gets for it when asked: it serves
  that one file for about an hour, and the token stays on the controller. A
  download that is cut goes on where it stopped, with a new link, and the
  content is checked against its SHA-256. Smaller files (at most 16 MiB
  without a link) pass through the controller. Any key listed in `rental.keys`
  can have the token's account's private files fetched this way.
- What is to be rented is written to `rentals.db` in `jobs.dataDir` before
  vast.ai is asked, and the machine's label is `turnstile-<controller>-<job>`.
  Every 30 s, and after each job, the account's instances are compared with it:
  after a restart the controller takes back the machines of unfinished jobs and
  destroys its other ones, including those that stopped. Instances with other
  labels are left alone. While one cannot be destroyed, the request is repeated
  and nothing new is rented (`destroy a rented machine` in the log). To look
  yourself: `vastai show instances`.
- The controller is told apart by its iroh key: with a new `iroh.keyFile` it no
  longer recognizes the machines it had. Removing `rental:` while machines are
  rented leaves them to their own `--max-life`.
- Inputs, logs and outputs pass through an iroh relay unless a direct path
  comes up, at `iroh.relayLimitKiBps`. Private addresses of the controller are
  not put in a rented machine's invite.

On the machine, turnstile is the container's entrypoint, so the image must contain
its program (linux, statically linked; no root certificates needed):

```
TURNSTILE_INVITE=tsinvite1-… turnstile node rented --max-life 2h --lost-after 10m
```

- It joins over iroh and runs the job's `command` as a process beside it. The
  command is required, because the image's own entrypoint and command are not
  known there. The process gets the image's environment, and the job's ports are
  those it listens on. CPU, memory and VRAM limits are not enforced, and caches
  are not available. Inputs and output directories are symbolic links; they
  replace a file or an empty directory of the image, and the job fails if a
  directory there has files.
- It destroys the machine, whatever the job is doing, `--max-life` after its first
  start (a restarted container does not begin anew), after `--lost-after` without a
  report reaching the controller, when the controller refuses it because the node
  was removed, and when it cannot start. The request is repeated until the
  machine is gone. The reason is the last thing in the machine's own log
  (`vastai logs <id>`): `destroying this machine`.
- It uses the key that vast.ai puts in each container (`CONTAINER_API_KEY`), which
  the job does not get. Without that key it refuses to start.
- It cannot destroy a machine that is stopped from outside (`vastai stop`, or by
  vast.ai or the host): it tries, but the container ends before the request gets
  out. Such an instance stays, with status `exited`, until someone destroys it:
  `vastai destroy instance <id>`.

### Laptops and other volatile nodes

A node with `--volatile` is one that sleeps, runs on battery or roams. It only
gets jobs that tolerate interruption, i.e. with `retries` or a `preemption.mode`
other than `none` (for a model spec: `retries`), and none while it is on battery.
When it is unplugged (for 5 to 10 s), goes to sleep or shuts down, its jobs are
drained: stopped with their grace period, and requeued for any machine. That
counts as a preemption, not as a retry. Checkpoint and output files go to the
controller first, and from there to the machine of the next attempt, regular
files only (no symlinks). On battery, a model first finishes the requests it is
serving, for up to a minute.

- **Time to drain.** Sleep and shutdown wait for the drain, but no longer than
  systemd-logind's `InhibitDelayMaxSec` (5 s unless set; Ubuntu often sets 30 s).
  The agent logs it at startup: `announcing sleep and shutdown` with
  `time_to_drain`. To save large checkpoints or allow long grace periods, raise it in
  `/etc/systemd/logind.conf.d/`. A machine without jobs is held up only until
  the controller knows, at most 2 s.
- What is not done by then is lost like any node's jobs: once the node is `lost`,
  they are requeued with the last checkpoint the controller has. That uses a
  retry, except for a job with a `preemption.mode`. If the machine wakes up within
  `nodeTimeoutSeconds`, it finishes the drain instead.
- `systemd-inhibit --list` shows the agent's lock (`turnstile`, `sleep:shutdown`,
  `delay`). Without systemd-logind the agent logs `cannot follow systemd-logind`
  and tries again every minute; sleep then goes unannounced.
- `GET /api/nodes` has `volatile`, and `unavailable` with the reason: `on
  battery`, `going to sleep` or `shutting down`. The controller logs `node unavailable`
  and `node available`, and the job's events say why it was stopped. A
  sleeping node is `lost` after `nodeTimeoutSeconds`, as usual.
- If the controller itself has no GPU and every node is volatile, jobs that do
  not tolerate interruption stay `queued` until another node joins.

### Jobs on nodes

The controller keeps one GPU queue per node. A job waits in the
controller machine's own queue and moves to a node when it can start there,
checked once a second; the job due first goes first. A free GPU is preferred;
failing that, room beside other jobs, then the place of an idle model, on the
controller's machine or on a node, under the same `ttl:` rules.

Jobs share a node's GPU as they share the controller's: those with
`resources.vram_mb` run side by side while they fit, with the controller's
`jobs.vramReserveMB` kept free, and a job over its limit is killed alone. A later
job may only pass one that is due first, wherever that waits, if its
`expected_s` ends in time. A job without `vram_mb` has the GPU to itself.
To decide, the controller asks the node how much GPU memory is in use, only
while a job runs there and another could join it. Everything outside the node's
own jobs counts as taken, other containers too. A node runs one job at a time if
it reports `shares_gpu: false` (`GET /api/nodes`: an older build, or no
`--device`) or has more than one GPU; the controller then logs `VRAM sample
failed; packable jobs will run alone` with the reason and a `node` attribute.

If `jobs.devices` is empty, or the job's
`resources.vram_mb` exceeds the controller's GPU, the job runs only on nodes
and waits for one that fits; it shows no queue position while none is online.

A job with `resources.min_compute_capability` or `resources.min_nvidia_driver`
goes only to a machine where every GPU that jobs get (`jobs.devices`, or the
agent's `--device`) is known to meet them. `GET /api/nodes` shows what a node
reported: `compute_capability`, `driver_version`, and `not_for_jobs` on GPUs
its jobs do not get. An agent from before these fields counts as unknown for the
compute capability, so upgrade it. The controller lists its own GPUs at startup
and, if that fails, every 30 s until it can; restart it, like an agent, after
changing GPUs or drivers. While a machine that fits is busy, offline or short
of disk space, the job waits. If there is none, submit answers 409 with a reason
per machine; a job already waiting fails with `no_compatible_gpu` after a
minute.

These jobs stay on the controller's machine: `placement: local_only` and
images that are not in a registry (`localhost/…`, or a pull that fell
back to a local copy; `local_image` on the job). To run your own images on
nodes, set up an [image registry](#image-registry). A node also needs every cache the job mounts, by
name (`--cache`; the name must be in the controller's `jobs.caches` too), and
`resources.disk_gb` free. Leases always use the controller's GPU.

A `/v1` request waits in the queue of the machine that has its model's job, and
moves along while that job looks for a machine. With `jobs.devices` empty, the
controller needs no GPU of its own and models run only on nodes; it still needs
`jobs.runtime`, to resolve images.

- `node` on `GET /jobs/{id}` names the node. The node pulls the image after the
  job got its GPU, so a first run of a large image holds the GPU meanwhile.
- A job's `inputs` are fetched from the controller next, each file once per
  node, checked against its digest (`job input fetched` in the node's log). A
  cut transfer resumes; while the controller is away the node logs `fetch job
  input` and keeps trying. A file that is missing or does not match ends the
  attempt with `start`. Jobs with inputs only go to nodes that report
  `inputs: true` (`GET /api/nodes`), i.e. whose build has this feature.
- Jobs with `ports` (services too) likewise need `ports: true`. The node runs the
  `ready` check (`job ready` in its log). `endpoints` stay the controller's own
  listeners: for each connection the controller asks the node, over the
  desired-state stream, to connect back, so the node needs no open port. If the
  node does not within 10 s, the client's connection is closed and the
  controller logs `connect to job port`; the node logs `connect job port` when
  it cannot reach the container. Traffic between two nodes passes through the
  controller.
- Restarting the controller or the node agent cuts open connections to those
  ports, not the service. A service that is retried elsewhere because its node
  was lost gets the same endpoint address if the port is still free.
- The node sends the log while the job runs, and the output directories when it
  ended; artifacts are therefore empty before that. The job stays `running`
  until they arrived, but its GPU is free at once. A node that cannot deliver
  them logs `send job log` / `send job files` and keeps trying.
- A retry or a preempted job goes back to the same node (`placed`), where its
  checkpoint and output files are. After an attempt on a volatile node it goes
  anywhere instead: the controller has the files (`files_here`), and a node
  that needs them fetches them before the container starts.
- A job whose node is `lost` ends its attempt with `runtime` and is retried per
  `retries`, on any machine and without its checkpoint. If the node was only
  cut off, the old attempt can overlap the new one until the node reconnects
  and stops it. Raise `nodeTimeoutSeconds` for a node with a flaky network.
- Jobs on nodes keep running through a controller restart.
- Each node's queue logs the lines below with a `node` attribute;
  `/api/queue` shows only the controller's own queue. A request for a model on a
  node is therefore not in it; the console's activity view has it. When a job
  moves, its requests are logged as `enqueued` again.

### Image registry

Nodes pull images themselves, so an image built on one machine needs a registry
all of them reach. [zot](https://zotregistry.dev) serves as that registry and as
a cache in front of the public ones: the first pull of a public image goes over
the internet, the others over the LAN. It is a separate service; turnstile only
uses image names. One machine, usually the controller's, runs it.

1. Download `zot-linux-<arch>` from the zot releases (the full build; `minimal`
   lacks the cache) and check its sha256. Create the push password, for example
   with `htpasswd -nB push > ~/.config/zot/htpasswd` (bcrypt only).
2. `~/.config/zot/config.json`, with absolute paths and the address nodes use:

   ```json
   {
     "distSpecVersion": "1.1.1",
     "storage": {
       "rootDirectory": "/home/USER/.local/share/zot",
       "gc": true, "gcDelay": "2h", "gcInterval": "24h",
       "retention": {
         "delay": "168h",
         "policies": [
           {
             "repositories": ["docker.io/**", "ghcr.io/**", "quay.io/**"],
             "deleteReferrers": true,
             "keepTags": [{"pulledWithin": "720h", "pushedWithin": "720h"}],
             "keepUntagged": {"pulledWithin": "720h", "pushedWithin": "720h"}
           },
           {
             "repositories": ["**"],
             "keepTags": [{"patterns": [".*"]}],
             "keepUntagged": {"pulledWithin": "720h", "pushedWithin": "720h"}
           }
         ]
       }
     },
     "http": {
       "address": "10.0.0.5", "port": "5000",
       "readTimeout": "1h", "writeTimeout": "1h",
       "compat": ["docker2s2"],
       "auth": {"htpasswd": {"path": "/home/USER/.config/zot/htpasswd"}, "failDelay": 1},
       "accessControl": {
         "repositories": {
           "**": {
             "anonymousPolicy": ["read"],
             "policies": [{"users": ["push"], "actions": ["read", "create", "update", "delete"]}]
           }
         }
       }
     },
     "log": {"level": "info"},
     "extensions": {
       "sync": {
         "enable": true,
         "registries": [
           {"urls": ["https://registry-1.docker.io"], "onDemand": true, "manifestCheckTimeout": "10s",
            "content": [{"prefix": "**", "destination": "/docker.io"}]},
           {"urls": ["https://ghcr.io"], "onDemand": true, "manifestCheckTimeout": "10s",
            "content": [{"prefix": "**", "destination": "/ghcr.io"}]},
           {"urls": ["https://quay.io"], "onDemand": true, "manifestCheckTimeout": "10s",
            "content": [{"prefix": "**", "destination": "/quay.io"}]}
         ]
       }
     }
   }
   ```

   The two timeouts limit a whole request, so they must cover the largest layer
   on the slowest link (the default is 60 s). `compat` keeps Docker-format images
   and their digests unchanged. `zot verify <file>` checks the config; its warning
   that retention overlaps with sync is expected.
3. Run it as a user service, `~/.config/systemd/user/zot.service`, with
   `ExecStart=%h/.local/bin/zot serve %h/.config/zot/config.json` and
   `Restart=always` (the address may not exist yet at boot), plus linger.
4. On every node, and on the controller's machine, tell Podman about it in
   `~/.config/containers/registries.conf.d/50-turnstile.conf`:

   ```toml
   [[registry]]
   location = "gpu-host.example:5000"
   insecure = true                          # plain HTTP

   [[registry]]
   location = "docker.io"
   [[registry.mirror]]
   location = "gpu-host.example:5000/docker.io"
   insecure = true
   # likewise for ghcr.io and quay.io
   ```

   The name must be the same everywhere, because it is part of the image name.
   With the mirrors on the controller's machine too, submitting a job already
   fills the cache, before the job holds a GPU. They cost disk space there (the
   registry's copy and Podman's), and gain nothing without other nodes.

Publish an image from the machine that built it:

```sh
podman login --tls-verify=false --authfile ~/.config/containers/auth.json -u push gpu-host.example:5000   # once
podman build -t gpu-host.example:5000/myjob:v1 .
podman push gpu-host.example:5000/myjob:v1
```

and name `gpu-host.example:5000/myjob:v1` as the job's `image`.

- **Trust.** Anyone who reaches the port can pull every image, so keep secrets out
  of them. Pushing needs the password, since a pushed image runs with the GPU of
  whoever uses it. Over plain HTTP the password is readable on the network: push
  from the registry's own machine or over a VPN, or configure `http.tls`.
- **Disk.** zot has no size limit. Public images nobody pulled for 30 days are
  deleted; pushed tags stay until you delete them
  (`skopeo delete --tls-verify=false --authfile ~/.config/containers/auth.json docker://<image>`).
  A replaced tag's old image stays pullable by digest for 30 days, so jobs already
  queued with it still run.
- **Outages.** With the registry down, public images come from the internet
  directly. A pushed image then runs only on the controller's machine, if that has
  a copy. With the internet down, cached images still work, by tag after a 10 s wait.

### Loopback access

With `--listen`, a node agent serves the controller's API, console and `/v1`
on that address, so clients on the node use `http://localhost:8080` whatever
the controller's address is. Clients send their own API keys; the node adds
none. The address must be on the loopback interface.

- **Job ports.** The controller reports a job's `endpoints` on its own
  loopback. The node replaces them, in job records and in the event stream, by
  listeners of its own (`job port opened` in its log). They open when a client
  on the node first asks for the job, and each connection is tunnelled through
  the controller. As on the controller's machine, they need no key: any process
  on the node can connect.
- Addresses are kept in `<--data-dir>/loopback/ports.json`, so they stay the
  same when the agent restarts, unless another program took the port. The node
  checks the jobs every 30 s and closes the ports of those that ended
  (`job ports closed`).
- While the controller is unreachable, the API answers `502` with
  `turnstile node: controller: …`, and connections to job ports are closed at
  once (`connect to job port` in the node's log).
- Restarting the agent cuts requests and connections that pass through it
  after 5 s; `turnstile update` does that too.
- The agent does not start if the address is taken.

### Job inputs

Files uploaded with `POST /blobs` are in `<jobs.dataDir>/blobs/sha256/`, named
by their SHA-256; nodes keep theirs under `<--data-dir>/blobs/`. Both delete a
file 14 days after its last use (its modification time), checked hourly, unless
an unfinished job names it. There is no size quota: an upload is refused
(`507`) only when the disk is full. To free space earlier, delete files that no
unfinished job names; nodes fetch theirs again when needed, consumers have to
upload again.

### Restarting and upgrading

Build with `-ldflags "-X main.version=<short sha>"` so `/whoami` and
`turnstile -version` identify the build. Restart while `GET /api/queue` shows
no holders or pending work. A restart cuts off in-flight proxied requests and
drops leases; a lease client can keep using the GPU without knowing it lost
its hold. Running jobs are adopted and queued jobs resume (log lines
`adopting running job` / `resuming job`). With rootless Podman under systemd,
this needs `systemd-run`: turnstile starts each container in a scope of its own
(`run-*.scope`), because stopping the service would otherwise kill the
container's network process (`pasta`) and leave the job running without network
or ports. Jobs started by a build without `--listen` support lack this, so
restart the controller or a node agent away from such a build only without
running jobs. Service job endpoints are
turnstile's own listeners, so they refuse connections while it is down; an
adopted service rebinds its previous address when free (event `ready: …
(adopted after a restart)`). After a restart, smoke-test `GET /v1/models`, a lease, and a
`/jobs` job that touches the GPU.

### Updating

CI publishes a build for linux/darwin × amd64/arm64 to the rolling `latest`
GitHub release on every push to `main`. `turnstile update` replaces the
running binary with it: it downloads the build for this platform beside the
binary, checks it against the release's `SHA256SUMS`, and renames it over the
old file. Before the rename it runs the download with `-version` and refuses
it unless that matches `VERSION`: for a few minutes after a push GitHub can
serve an older build ("release still propagating"; retry later). Then it
restarts `turnstile-node.service` if that user unit is active, and runs
`turnstile skill update` if a client config exists.
`--check` only reports the running and latest versions; `--force` reinstalls
the same version; `--from URL` or `TURNSTILE_RELEASE_URL` points at a mirror.
The binary's directory must be writable by the user running the update.

- Nodes and consumers: run `turnstile update`.
- Controller: run `turnstile update`, then restart `turnstile.service` once
  the queue is idle (see above). The update never restarts the controller
  itself, and `/dl` keeps serving the old binary until the restart.

## Inspecting state

| What | Where |
|---|---|
| Live queue (holders, waiters, VRAM budget) | console `/`, `GET /api/queue`, SSE `GET /api/queue/stream` |
| Model state and associated jobs | `GET /v1/models`, console Jobs view, `GET /jobs` |
| Which key a token resolves to | `GET /whoami` with the token as Bearer |
| Recent jobs, one job, its logs and artifacts | console Jobs view, `GET /jobs`, `/jobs/{id}`, `/jobs/{id}/logs` |
| Learned VRAM and runtime per image | `GET /jobs/images` |
| LLM request/response history | console activity view, `GET /api/activity` (admin login) |
| API keys, without their secrets | console Overview (admin login), `turnstile admin keys` |
| Registered nodes, their GPUs and online/lost status | `GET /api/nodes` |

`/api/queue` fields worth knowing: `holders` (all current holders; `holder` is
the first, for old clients), each waiter's `start_by` and `est_start_at`,
and `vram` (the packing budget by the last sample, while that is valid).
A model job shows up as a `job` holder with a `model` name.

## Scheduler log

The scheduler logs every decision so a waiter is never silently stuck.

| Line | Meaning |
|---|---|
| `enqueued` | joined the queue |
| `granted` | admitted onto an idle GPU; `waited` is the queue time |
| `joined` | admitted beside current holders (LLM co-admission or a packed job); `holders`, and for LLM `ctx_used`/`ctx_pool` |
| `backfilled` | a packed job admitted ahead of the blocked front waiter (`ahead_of`, `reservation_in`) |
| `deferring grant to keep model warm` | front waiter held back by the warm-model grace; `grace_remaining` is the ETA |
| `deferring: slots full` / `deferring: context budget` | front LLM waiter can't join: model slots or `ctx_pool` exhausted |
| `deferring: VRAM budget` | front packed job doesn't fit free VRAM (`free_mb`, `resident_mb`, `packed_mb`) |
| `evicting model` | asked an idle model job to stop; `reason` is `grace-expired`, `equal-or-higher-priority-waiter` or `idle-floor`. The job ends `succeeded` / `evicted` and is not requeued |
| `revoke requested` | a preemptible holder (lease or job) was asked to yield to `waiter` |
| `forcing revoke after grace + heartbeat lapse` | a revoked lease neither released nor heartbeated |
| `reaping dead lease holder` / `reaping dead queued lease` | a lease missed its heartbeat TTL |
| `VRAM sample failed; packable jobs will run alone` | `nvidia-smi` failed, or the node did not answer; packing is off until that works |
| `job <state>` | job transition, with `code` (`reason_code`) and `msg` |
| `proxy: rejected` | request refused before queueing (e.g. `context_length_exceeded`) |
| `proxy: client canceled before the model served` | the client gave up waiting for a slot or readiness; the model job can finish starting |
| `model job submitted` / `model job ended` | model name and job ID to look up in `/jobs` and related logs |
| `proxy: model job error` | communication with the model job failed |
| `proxy: going upstream` | the request leaves the cluster; `reason` says why |
| `proxy: upstream refused the request; trying the next` / `proxy: upstream unreachable; trying the next` | one provider failed and another is configured |
| `proxy: upstream provider error` | no provider could be reached; the client got `502 upstream_unavailable` |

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
`runtime` (the container runtime failed, or the job's node was lost; check the
job's logs and the server log), `idle` (a service's `time.max_idle_s` ran out),
`no_compatible_gpu` (never started, or not again: no machine meets its GPU
requirements any more; `reason` lists each machine).

**A service job never becomes ready.** It stays `running` without
`endpoints` until its `ready` check passes or `max_s` ends it. Check the
job's logs, then probe the published port from the machine it runs on:
`podman port turnstile-<job id>` (on a node
`turnstile-node-<job id>-<attempt>`) gives the address the check uses. A TCP
check needs the container to keep the connection open; under rootless
Podman a connect alone succeeds even with nothing listening inside.

**A named spec is missing or rejected.** `GET /jobs/specs` lists every
`<name>.yaml` in `jobs.specsDir` with the reason an invalid one fails (also
logged at startup as `invalid named spec`). Files are read on each use, so
fix the file and resubmit; no restart. YAML turns unquoted `true`, `1` or
`0.5` into non-strings, which string fields (`command`, `env`) reject.

**A service job never stops for idleness.** Something holds a connection to
its endpoint open (HTTP keep-alive pools do). `ss -tnp | grep <endpoint
port>` shows who.
