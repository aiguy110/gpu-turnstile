package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// Processes is an Executor for a machine that is itself the job's container,
// with turnstile as its entrypoint: what it calls a container is a process
// group in here. The image is the one turnstile runs in, mounts are symbolic
// links, ports are the job's own, and CPU and memory limits do not apply. Its
// processes do not outlive it, as the container ends with its entrypoint.
type Processes struct {
	dir string   // the processes' logs
	env []string // what they inherit

	mu     sync.Mutex
	procs  map[string]*process
	closed bool
}

type process struct {
	cmd    *exec.Cmd
	labels map[string]string
	log    string
	done   chan struct{} // closed once it exited
	code   int           // set before done closes
}

var _ Executor = (*Processes)(nil)

// NewProcesses keeps the logs of processes in dir and gives them the
// environment env below that of their RunSpec.
func NewProcesses(dir string, env []string) (*Processes, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &Processes{dir: dir, env: env, procs: make(map[string]*process)}, nil
}

// Close kills everything that runs; nothing starts after it.
func (p *Processes) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, c := range p.procs {
		c.kill()
	}
}

func (c *process) running() bool {
	select {
	case <-c.done:
		return false
	default:
		return true
	}
}

func (c *process) kill() {
	if c.running() {
		syscall.Kill(-c.cmd.Process.Pid, syscall.SIGKILL)
	}
}

func (p *Processes) get(id string) (*process, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c := p.procs[id]; c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("no such process: %s", id)
}

// Pull has nothing to fetch.
func (p *Processes) Pull(_ context.Context, image string) (PullResult, error) {
	return PullResult{Ref: image}, nil
}

// Start starts s.Command; the ID is s.Name.
func (p *Processes) Start(_ context.Context, s RunSpec) (string, error) {
	if len(s.Command) == 0 {
		return "", errors.New("the job has no command, which it needs on a rented machine: the image's own is not known there")
	}
	for _, m := range s.Mounts {
		if err := link(m); err != nil {
			return "", fmt.Errorf("mount %s: %w", m.Container, err)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return "", errors.New("shutting down")
	}
	if p.procs[s.Name] != nil {
		return "", fmt.Errorf("%s exists already", s.Name)
	}
	log, err := os.Create(filepath.Join(p.dir, s.Name+".log"))
	if err != nil {
		return "", err
	}
	defer log.Close() // the process has its own
	cmd := exec.Command(s.Command[0], s.Command[1:]...)
	cmd.Env = append([]string{}, p.env...)
	for _, k := range sortedKeys(s.Env) {
		cmd.Env = append(cmd.Env, k+"="+s.Env[k])
	}
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		os.Remove(log.Name())
		return "", err
	}
	c := &process{cmd: cmd, labels: s.Labels, log: log.Name(), done: make(chan struct{})}
	p.procs[s.Name] = c
	go func() {
		cmd.Wait() // its error is the exit status
		// A container's other processes end with its first.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		c.code = cmd.ProcessState.ExitCode()
		if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			c.code = 128 + int(ws.Signal())
		}
		close(c.done)
	}()
	return s.Name, nil
}

// link makes m.Container lead to m.Host, in place of a file or an empty
// directory of the image.
func link(m Mount) error {
	path := filepath.Clean(m.Container)
	if to, err := os.Readlink(path); err == nil && to == m.Host {
		return nil // from an earlier attempt
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Symlink(m.Host, path)
}

func (p *Processes) Wait(ctx context.Context, id string) (int, error) {
	c, err := p.get(id)
	if err != nil {
		return 0, err
	}
	select {
	case <-c.done:
		return c.code, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (p *Processes) Stop(ctx context.Context, id string, grace time.Duration) error {
	c, err := p.get(id)
	if err != nil {
		return err
	}
	if grace > 0 && c.running() {
		c.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-c.done:
		case <-time.After(grace):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.kill()
	_, err = p.Wait(ctx, id)
	return err
}

func (p *Processes) Logs(ctx context.Context, id string, follow bool, w io.Writer) error {
	c, err := p.get(id)
	if err != nil {
		return err
	}
	f, err := os.Open(c.log)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		last := !follow || !c.running() // before reading, to miss nothing
		if _, err := io.Copy(w, f); err != nil || last {
			return err
		}
		select {
		case <-c.done:
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return nil
		}
	}
}

func (p *Processes) Remove(ctx context.Context, id string) error {
	if err := p.Stop(ctx, id, 0); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.procs[id]
	if c == nil {
		return nil
	}
	delete(p.procs, id)
	return os.Remove(c.log)
}

func (p *Processes) Exists(_ context.Context, id string) (bool, error) {
	_, err := p.get(id)
	return err == nil, nil
}

func (p *Processes) List(_ context.Context, key, value string) (map[string]bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	names := make(map[string]bool)
	for name, c := range p.procs {
		if c.labels[key] == value {
			names[name] = c.running()
		}
	}
	return names, nil
}

// HostPort returns the port itself.
func (p *Processes) HostPort(_ context.Context, _ string, container int) (string, error) {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(container)), nil
}
