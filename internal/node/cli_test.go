package node

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Containers must outlive a restart of turnstile's systemd service.
func TestStartHidesSystemdService(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "runtime")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho \"id=$INVOCATION_ID kept=$KEPT\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INVOCATION_ID", "abc")
	t.Setenv("KEPT", "1")
	got, err := CLI{Bin: bin}.Start(context.Background(), RunSpec{Name: "n", Image: "img"})
	if err != nil || got != "id= kept=1" {
		t.Errorf("runtime saw %q (err %v)", got, err)
	}
}

// Podman's network process must not stay in the service's cgroup either.
func TestStartLeavesServiceCgroup(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("only rootless podman needs it")
	}
	dir := t.TempDir()
	for name, script := range map[string]string{
		"systemd-run": "#!/bin/sh\necho \"$*\"\n", "podman": "#!/bin/sh\necho direct\n", "docker": "#!/bin/sh\necho direct\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir)
	t.Setenv("XDG_RUNTIME_DIR", dir)
	for _, c := range []struct{ bin, invocation, want string }{
		{"podman", "abc", "--user --scope --quiet --collect -- podman run -d"},
		{"podman", "", "direct"},
		{"docker", "abc", "direct"},
	} {
		t.Setenv("INVOCATION_ID", c.invocation)
		got, err := CLI{Bin: c.bin}.Start(context.Background(), RunSpec{Name: "n", Image: "img"})
		if err != nil || !strings.HasPrefix(got, c.want) {
			t.Errorf("%s with INVOCATION_ID=%q: %q (err %v)", c.bin, c.invocation, got, err)
		}
	}
}

func TestRunArgsMounts(t *testing.T) {
	args := strings.Join(runArgs(RunSpec{Name: "n", Image: "img", Mounts: []Mount{
		{Host: "/h/out", Container: "/out"},
		{Host: "/h/hf", Container: "/root/.cache/huggingface", ReadOnly: true},
	}}), " ")
	for _, want := range []string{"-v /h/out:/out ", "-v /h/hf:/root/.cache/huggingface:ro "} {
		if !strings.Contains(args, want) {
			t.Errorf("run args %q lack %q", args, want)
		}
	}
}

func TestPinnedRef(t *testing.T) {
	const id = "sha256:local"
	cases := []struct {
		image   string
		digests []string
		digest  string
		want    string
	}{
		// docker reports short names, podman fully qualified ones.
		{"ubuntu:24.04", []string{"ubuntu@sha256:a"}, "", "ubuntu@sha256:a"},
		{"ubuntu:24.04", []string{"docker.io/library/ubuntu@sha256:a"}, "sha256:a", "docker.io/library/ubuntu@sha256:a"},
		{"docker.io/library/ubuntu", []string{"ubuntu@sha256:a"}, "", "ubuntu@sha256:a"},
		// The digest of another repo sharing the image is not used.
		{"ghcr.io/me/nerf:v1", []string{"ghcr.io/other/nerf@sha256:b", "ghcr.io/me/nerf@sha256:c"}, "sha256:b", "ghcr.io/me/nerf@sha256:c"},
		// A registry port is not a tag.
		{"reg:5000/me/x", []string{"reg:5000/me/x@sha256:d"}, "", "reg:5000/me/x@sha256:d"},
		{"me/x@sha256:e", []string{"me/x@sha256:e"}, "", "me/x@sha256:e"},
		// Built here, pushed, then pulled: only the pulled digest is in the registry.
		{"reg:5000/me/x:1", []string{"reg:5000/me/x@sha256:built", "reg:5000/me/x@sha256:pushed"}, "sha256:pushed", "reg:5000/me/x@sha256:pushed"},
		// Local-only images pin to their ID.
		{"mylocal:dev", nil, "sha256:m", id},
	}
	for _, c := range cases {
		if got := pinnedRef(c.image, imageInfo{ID: id, RepoDigests: c.digests, Digest: c.digest}); got != c.want {
			t.Errorf("pinnedRef(%q, %v) = %q, want %q", c.image, c.digests, got, c.want)
		}
	}
}
