# Working on turnstile

Standing guidance from the owner (2026-12-11):

- Work is planned in `ROADMAP.md` (milestones M0–M8, open decisions table). Pull
  items off it in order; pause and ask only at genuine decision points: spending
  money, open decisions without an obvious default, heavy new dependencies.
- **Merge to `main` once a piece of work is validated** (build, `go vet`, tests
  green, plus an end-to-end check on the deployed server when runtime behaviour
  changes). No need to ask first. Merge fast-forward into the main checkout; do
  not push to `origin` unless asked.
- Nothing specific to one deployment (host names, addresses, paths on a
  particular machine, who runs which consumer) goes into version control.
  Deployment facts and the deploy procedure live in the operator's
  `gpu-turnstile` skill; facts consumers need go in the server's `site:`
  config, which the served consumer skill renders (`skills.Render`).
- Operating and debugging a server: `docs/operations.md`.
