package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// CLI is an Executor over the podman or docker command line. Both accept the
// same flags for everything used here.
type CLI struct {
	// Bin is the runtime binary ("podman" or "docker", or a path to one).
	Bin string
}

var _ Executor = CLI{}

// run executes the runtime and returns trimmed stdout; stderr is folded into
// the error on failure.
func (c CLI) run(ctx context.Context, args ...string) (string, error) {
	return c.runWith(ctx, nil, args...)
}

// runWith is run with the command line wrapper before the runtime's.
func (c CLI) runWith(ctx context.Context, wrapper []string, args ...string) (string, error) {
	argv := slices.Concat(wrapper, []string{c.Bin}, args)
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	// Podman takes INVOCATION_ID to mean that the caller's systemd service owns
	// the container and leaves its monitor (conmon) in the service's cgroup, so
	// restarting turnstile would kill the job. Without it the monitor gets a
	// scope of its own.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "INVOCATION_ID=") })
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("%s %s: %s", c.Bin, args[0], msg)
	}
	return strings.TrimSpace(stdout.String()), nil
}

// Pull refreshes image from its registry, then pins it to a digest. Images
// under localhost/ are built locally and have no registry, so they are only
// resolved.
func (c CLI) Pull(ctx context.Context, image string) (PullResult, error) {
	var pullErr error
	if !strings.HasPrefix(image, "localhost/") {
		_, pullErr = c.run(ctx, "pull", "-q", image)
	}
	out, err := c.run(ctx, "image", "inspect", "--format", "{{json .}}", image)
	if err != nil {
		if pullErr != nil {
			return PullResult{}, pullErr
		}
		return PullResult{}, err
	}
	var img imageInfo
	if err := json.Unmarshal([]byte(out), &img); err != nil {
		return PullResult{}, fmt.Errorf("parse image inspect output: %w", err)
	}
	res := PullResult{Ref: pinnedRef(image, img)}
	if pullErr != nil {
		res.Warning = fmt.Sprintf("pull failed, using local image %s: %v", res.Ref, pullErr)
	}
	return res, nil
}

// imageInfo is what Pull reads from the runtime's image inspect output.
type imageInfo struct {
	ID          string `json:"Id"`
	RepoDigests []string
	// Digest is the manifest last pulled or built; only podman reports it.
	Digest string
}

// pinnedRef picks the content-addressed reference for image: the image itself
// when already pinned by digest, else the repo digest from the same
// repository, else the local image ID. Of several repo digests it takes the
// last pulled one: on the machine that built and pushed an image, podman also
// lists the digest from before the push, which the registry does not have.
func pinnedRef(image string, img imageInfo) string {
	if strings.Contains(image, "@sha256:") {
		return image
	}
	repo, ref := repoOf(image), ""
	for _, d := range img.RepoDigests {
		dr, digest, _ := strings.Cut(d, "@")
		if dr != repo && !strings.HasSuffix(dr, "/"+repo) && !strings.HasSuffix(repo, "/"+dr) {
			continue
		}
		if digest == img.Digest {
			return d
		}
		if ref == "" {
			ref = d
		}
	}
	if ref == "" {
		return img.ID
	}
	return ref
}

// repoOf strips the tag (and any digest) from an image reference. A colon
// before the last slash is a registry port, not a tag.
func repoOf(image string) string {
	image, _, _ = strings.Cut(image, "@")
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		return image[:i]
	}
	return image
}

func (c CLI) Start(ctx context.Context, s RunSpec) (string, error) {
	return c.runWith(ctx, c.ownScope(), runArgs(s)...)
}

// ownScope wraps a command so that what it leaves running is not in the
// cgroup of turnstile's systemd service. Rootless podman starts the
// container's network process (pasta) as a plain child, and stopping the
// service would cut a running job off the network. Empty where that does not
// apply.
func (c CLI) ownScope() []string {
	if filepath.Base(c.Bin) != "podman" || os.Getuid() == 0 || os.Getenv("INVOCATION_ID") == "" || os.Getenv("XDG_RUNTIME_DIR") == "" {
		return nil
	}
	bin, err := exec.LookPath("systemd-run")
	if err != nil {
		return nil
	}
	return []string{bin, "--user", "--scope", "--quiet", "--collect", "--"}
}

// runArgs is the `run` command line for s.
func runArgs(s RunSpec) []string {
	args := []string{"run", "-d", "--pull", "never", "--name", s.Name}
	for _, k := range sortedKeys(s.Labels) {
		args = append(args, "--label", k+"="+s.Labels[k])
	}
	for _, k := range sortedKeys(s.Env) {
		args = append(args, "-e", k+"="+s.Env[k])
	}
	for _, m := range s.Mounts {
		v := m.Host + ":" + m.Container
		if m.ReadOnly {
			v += ":ro"
		}
		args = append(args, "-v", v)
	}
	if s.CPUs > 0 {
		args = append(args, "--cpus", strconv.FormatFloat(s.CPUs, 'f', -1, 64))
	}
	if s.MemoryMB > 0 {
		args = append(args, "--memory", strconv.Itoa(s.MemoryMB)+"m")
	}
	for _, d := range s.Devices {
		args = append(args, "--device", d)
	}
	for _, p := range s.Publish {
		args = append(args, "-p", "127.0.0.1::"+strconv.Itoa(p)+"/tcp")
	}
	if len(s.Command) > 0 {
		args = append(args, "--entrypoint", s.Command[0], s.Image)
		args = append(args, s.Command[1:]...)
	} else {
		args = append(args, s.Image)
	}
	return args
}

func (c CLI) Wait(ctx context.Context, id string) (int, error) {
	out, err := c.run(ctx, "wait", id)
	if err != nil {
		return 0, err
	}
	code, err := strconv.Atoi(out)
	if err != nil {
		return 0, fmt.Errorf("%s wait: unexpected output %q", c.Bin, out)
	}
	return code, nil
}

func (c CLI) Stop(ctx context.Context, id string, grace time.Duration) error {
	_, err := c.run(ctx, "stop", "-t", strconv.Itoa(int(grace.Seconds())), id)
	return err
}

func (c CLI) Logs(ctx context.Context, id string, follow bool, w io.Writer) error {
	args := []string{"logs"}
	if follow {
		args = append(args, "-f")
	}
	cmd := exec.CommandContext(ctx, c.Bin, append(args, id)...)
	cmd.Stdout = w
	cmd.Stderr = w
	if err := cmd.Run(); err != nil && ctx.Err() == nil {
		return fmt.Errorf("%s logs: %w", c.Bin, err)
	}
	return nil
}

func (c CLI) Remove(ctx context.Context, id string) error {
	_, err := c.run(ctx, "rm", "-f", id)
	return err
}

func (c CLI) Exists(ctx context.Context, id string) (bool, error) {
	cmd := exec.CommandContext(ctx, c.Bin, "container", "inspect", "--format", "{{.Id}}", id)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return true, nil
	}
	if _, ok := err.(*exec.ExitError); ok {
		msg := strings.ToLower(stderr.String())
		if strings.Contains(msg, "no such") {
			return false, nil
		}
	}
	return false, fmt.Errorf("%s container inspect: %v: %s", c.Bin, err, strings.TrimSpace(stderr.String()))
}

func (c CLI) List(ctx context.Context, key, value string) (map[string]bool, error) {
	out, err := c.run(ctx, "ps", "-a", "--filter", "label="+key+"="+value, "--format", "{{.Names}} {{.State}}")
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool)
	for line := range strings.Lines(out) {
		name, state, _ := strings.Cut(strings.TrimSpace(line), " ")
		names[name] = state == "running"
	}
	return names, nil
}

func (c CLI) HostPort(ctx context.Context, id string, container int) (string, error) {
	out, err := c.run(ctx, "port", id, strconv.Itoa(container)+"/tcp")
	if err != nil {
		return "", err
	}
	// One line per host binding; only 127.0.0.1 is published.
	addr, _, _ := strings.Cut(out, "\n")
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return "", fmt.Errorf("%s port: unexpected output %q", c.Bin, out)
	}
	return addr, nil
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
