# The image that the release workflow publishes: turnstile's program, to copy
# into an image of a rented_only job
# (COPY --from=ghcr.io/<owner>/<repo> /usr/local/bin/turnstile /usr/local/bin/),
# on a small base that runs as one by itself. The build context is dist/.
FROM debian:bookworm-slim
COPY --chmod=755 turnstile-linux-amd64 /usr/local/bin/turnstile
