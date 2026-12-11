# Working on turnstile

Standing guidance from the owner (2026-12-11):

- Work is planned in `ROADMAP.md` (milestones M0–M8, open decisions table). Pull
  items off it in order; pause and ask only at genuine decision points: spending
  money, open decisions without an obvious default, heavy new dependencies.
- **Merge to `main` once a piece of work is validated** (build, `go vet`, tests
  green, plus an end-to-end check on gpu-host when runtime behaviour changes). No
  need to ask first. Merge fast-forward into `the main checkout`; do not
  push to `origin` unless asked.
- Deploying: build with `-ldflags "-X main.version=<short sha>"`, back up
  `~/.local/bin/turnstile`, install, `systemctl --user restart turnstile` while
  `/api/queue` shows no holders, then smoke-test `/v1/models`, a lease, and a
  `/jobs` GPU job.
- Container jobs run on rootless Podman 6.2 from the alvistack OBS repo
  (apt-pinned to the Podman stack in `/etc/apt/preferences.d/alvistack`), with
  the GPU attached via CDI `nvidia.com/gpu=all` (spec in `/var/run/cdi`, kept
  current by `nvidia-cdi-refresh`).
