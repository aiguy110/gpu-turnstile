package node

import (
	"strings"
	"testing"
)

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
		want    string
	}{
		// docker reports short names, podman fully qualified ones.
		{"ubuntu:24.04", []string{"ubuntu@sha256:a"}, "ubuntu@sha256:a"},
		{"ubuntu:24.04", []string{"docker.io/library/ubuntu@sha256:a"}, "docker.io/library/ubuntu@sha256:a"},
		{"docker.io/library/ubuntu", []string{"ubuntu@sha256:a"}, "ubuntu@sha256:a"},
		// The digest of another repo sharing the image is not used.
		{"ghcr.io/me/nerf:v1", []string{"ghcr.io/other/nerf@sha256:b", "ghcr.io/me/nerf@sha256:c"}, "ghcr.io/me/nerf@sha256:c"},
		// A registry port is not a tag.
		{"reg:5000/me/x", []string{"reg:5000/me/x@sha256:d"}, "reg:5000/me/x@sha256:d"},
		{"me/x@sha256:e", []string{"me/x@sha256:e"}, "me/x@sha256:e"},
		// Local-only images pin to their ID.
		{"mylocal:dev", nil, id},
	}
	for _, c := range cases {
		if got := pinnedRef(c.image, c.digests, id); got != c.want {
			t.Errorf("pinnedRef(%q, %v) = %q, want %q", c.image, c.digests, got, c.want)
		}
	}
}
