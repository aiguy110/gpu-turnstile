// Package node runs job containers on the local machine. It is the node-agent
// half of the controller/node split (ROADMAP.md §2.1): the job manager decides
// what runs and when, the Executor only drives the container runtime. In M1
// both halves share a process; the Executor interface is the seam a remote
// node protocol replaces later.
package node

import (
	"context"
	"io"
	"os"
	"time"
)

// LabelJobID is on every job container, so the runtime's view can be
// reconciled with what is known about the job.
const LabelJobID = "turnstile.job"

// WritableDir creates dir, world-writable so a non-root container user can
// write it.
func WritableDir(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.Chmod(dir, 0o777)
}

// Mount bind-mounts a host directory or file into the container.
type Mount struct {
	Host      string
	Container string
	// ReadOnly mounts it read-only.
	ReadOnly bool
}

// RunSpec is one container to start.
type RunSpec struct {
	// Name is the container name; it must be unique on the node.
	Name string
	// Image is the pinned reference returned by Executor.Pull.
	Image string
	// Command, when set, replaces the image's ENTRYPOINT and CMD (Command[0]
	// becomes the entrypoint). Empty runs the image's own entrypoint/cmd.
	Command  []string
	Env      map[string]string
	Labels   map[string]string
	Mounts   []Mount
	CPUs     float64 // 0 = unlimited
	MemoryMB int     // 0 = unlimited
	// Devices are passed through as --device (CDI names or device paths).
	Devices []string
	// Publish lists container TCP ports the runtime publishes on 127.0.0.1
	// at a host port it picks; Executor.HostPort finds it.
	Publish []int
}

// PullResult is the outcome of resolving an image to a pinned reference.
type PullResult struct {
	// Ref pins the image: repo@sha256:... from the registry, or the local
	// image ID when the image exists only locally.
	Ref string
	// Warning is set when the registry pull failed but a local image was used.
	Warning string
}

// Executor drives the container runtime on one node.
type Executor interface {
	// Pull fetches image and returns a reference pinned to its content.
	Pull(ctx context.Context, image string) (PullResult, error)
	// Start creates and starts a detached container, returning its ID.
	Start(ctx context.Context, spec RunSpec) (id string, err error)
	// Wait blocks until the container exits and returns its exit code.
	Wait(ctx context.Context, id string) (exitCode int, err error)
	// Stop sends SIGTERM, then SIGKILL after grace.
	Stop(ctx context.Context, id string, grace time.Duration) error
	// Logs writes the container's combined stdout/stderr to w, following new
	// output until the container exits when follow is set.
	Logs(ctx context.Context, id string, follow bool, w io.Writer) error
	// Remove deletes the container (forcibly, if still running).
	Remove(ctx context.Context, id string) error
	// Exists reports whether the container is known to the runtime.
	Exists(ctx context.Context, id string) (bool, error)
	// List returns the names of the containers labelled key=value, exited ones
	// included, and whether each is running.
	List(ctx context.Context, key, value string) (map[string]bool, error)
	// HostPort returns the host address ("127.0.0.1:41851") a running
	// container's published TCP port is reachable on.
	HostPort(ctx context.Context, id string, container int) (string, error)
}
