// Package loopback gives a cluster node's own processes the controller's API,
// and the ports of running jobs, on the node's loopback interface
// (ROADMAP.md §2.3).
//
// Requests go to the controller as they are, with the client's own
// credentials. The controller reports job endpoints on its own loopback; the
// node replaces them by listeners of its own, which tunnel each connection to
// the controller.
package loopback

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

const (
	checkInterval = 30 * time.Second
	checkTimeout  = 10 * time.Second
	shutdownGrace = 5 * time.Second
)

// Server is a node's loopback access.
type Server struct {
	controller *url.URL
	token      string
	state      string // file that keeps the ports' addresses across restarts
	log        *slog.Logger
	transport  http.RoundTripper
	tunnels    http.RoundTripper
	mux        *http.ServeMux

	interval time.Duration
	kick     chan struct{} // checks the jobs now

	mu    sync.Mutex
	ports map[port]*portfwd.Forwarder
}

// port is a declared port of a job.
type port struct{ Job, Name string }

// savedPort is a port in the state file.
type savedPort struct {
	Job  string `json:"job"`
	Name string `json:"name"`
	Addr string `json:"addr"`
}

// New prepares access to controller for a node with that token, and listens
// again on the job ports recorded in the file state. via, unless nil, adapts
// the transports that reach the controller.
func New(controller, token, state string, via func(*http.Transport) http.RoundTripper, log *slog.Logger) (*Server, error) {
	u, err := url.Parse(controller)
	if err != nil {
		return nil, err
	}
	if u.Host == "" || u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("controller %q is not an http(s) URL", controller)
	}
	if err := os.MkdirAll(filepath.Dir(state), 0o700); err != nil {
		return nil, err
	}
	api := http.DefaultTransport.(*http.Transport).Clone()
	api.MaxIdleConnsPerHost = 32
	if via == nil {
		via = func(t *http.Transport) http.RoundTripper { return t }
	}
	s := &Server{
		controller: u, token: token, state: state, log: log, transport: via(api), tunnels: via(portfwd.TunnelTransport(checkTimeout)), mux: http.NewServeMux(),
		interval: checkInterval, kick: make(chan struct{}, 1), ports: make(map[port]*portfwd.Forwarder),
	}
	jobsProxy := s.proxy(s.rewriteJobs)
	s.mux.Handle("/", s.proxy(nil))
	s.mux.Handle("/jobs", jobsProxy)
	s.mux.Handle("GET /jobs/{id}", jobsProxy)
	s.mux.Handle("DELETE /jobs/{id}", jobsProxy)
	s.mux.Handle("GET /jobs/{id}/events", s.proxy(s.rewriteEvents))
	if err := s.load(); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// Listen listens on addr, which must be on the loopback interface: clients
// reach the ports of every job without credentials.
func Listen(addr string) (net.Listener, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return nil, fmt.Errorf("%q is not a loopback address", addr)
	}
	return net.Listen("tcp", addr)
}

// Run serves ln until ctx is done.
func (s *Server) Run(ctx context.Context, ln net.Listener) {
	srv := &http.Server{Handler: s}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("loopback access ended", "err", err)
		}
	})
	wg.Go(func() { s.watch(ctx) })
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if srv.Shutdown(sctx) != nil {
		srv.Close() // streams that never end
	}
	wg.Wait()
	s.close()
}

func (s *Server) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.ports {
		f.Close()
	}
}

// proxy passes requests to the controller and its responses through rewrite.
func (s *Server) proxy(rewrite func(*http.Response) error) http.Handler {
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(s.controller)
			r.SetXForwarded()
			if rewrite != nil {
				r.Out.Header.Del("Accept-Encoding")
			}
		},
		Transport:      s.transport,
		FlushInterval:  -1,
		ModifyResponse: rewrite,
		ErrorLog:       slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return // the client left
			}
			s.log.Warn("pass request to controller", "method", r.Method, "path", r.URL.Path, "err", err)
			msg := "turnstile node: controller: " + err.Error()
			var body any = map[string]string{"error": msg}
			if strings.HasPrefix(r.URL.Path, "/v1/") {
				body = map[string]any{"error": map[string]string{"message": msg, "type": "server_error"}}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			json.NewEncoder(w).Encode(body)
		},
	}
}

// rewriteJobs replaces the endpoints in a job or a list of jobs. Anything else
// passes unchanged.
func (s *Server) rewriteJobs(resp *http.Response) error {
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return err
	}
	out, err := s.mapJobs(body)
	if err != nil {
		return err
	}
	if out != nil {
		body = append(out, '\n')
		resp.ContentLength = int64(len(body))
		resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return nil
}

// mapJobs returns body with local endpoints, nil if there are none in it.
func (s *Server) mapJobs(body []byte) ([]byte, error) {
	var list []json.RawMessage
	if json.Unmarshal(body, &list) != nil {
		return s.mapJob(body)
	}
	changed := false
	for i, raw := range list {
		out, err := s.mapJob(raw)
		if err != nil {
			return nil, err
		}
		if out != nil {
			list[i], changed = out, true
		}
	}
	if !changed {
		return nil, nil
	}
	return json.Marshal(list)
}

func (s *Server) mapJob(raw []byte) ([]byte, error) {
	var job map[string]json.RawMessage // keeps fields this build does not know
	var id string
	var endpoints map[string]string
	if json.Unmarshal(raw, &job) != nil || json.Unmarshal(job["id"], &id) != nil ||
		json.Unmarshal(job["endpoints"], &endpoints) != nil || len(endpoints) == 0 {
		return nil, nil
	}
	for name := range endpoints {
		addr, err := s.local(port{id, name})
		if err != nil {
			return nil, err
		}
		endpoints[name] = addr
	}
	var err error
	if job["endpoints"], err = json.Marshal(endpoints); err != nil {
		return nil, err
	}
	return json.Marshal(job)
}

// rewriteEvents replaces the endpoints in a job's event stream.
func (s *Server) rewriteEvents(resp *http.Response) error {
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		resp.Body = &eventStream{s: s, body: resp.Body, r: bufio.NewReader(resp.Body)}
	}
	return nil
}

// eventStream hands on an event stream line by line.
type eventStream struct {
	s    *Server
	body io.Closer
	r    *bufio.Reader
	line []byte // not yet read
	err  error  // follows line
}

func (e *eventStream) Close() error { return e.body.Close() }

func (e *eventStream) Read(p []byte) (int, error) {
	if len(e.line) == 0 {
		if e.err != nil {
			return 0, e.err
		}
		e.line, e.err = e.r.ReadBytes('\n')
		if data, ok := bytes.CutPrefix(e.line, []byte("data: ")); ok {
			out, err := e.s.mapEvent(data)
			if err != nil {
				return 0, err
			}
			if out != nil {
				e.line = fmt.Appendf(nil, "data: %s\n", out)
			}
		}
	}
	n := copy(p, e.line)
	e.line = e.line[n:]
	return n, nil
}

func (s *Server) mapEvent(raw []byte) ([]byte, error) {
	var event map[string]json.RawMessage
	var id, msg string
	if json.Unmarshal(raw, &event) != nil || json.Unmarshal(event["job_id"], &id) != nil ||
		json.Unmarshal(event["message"], &msg) != nil {
		return nil, nil
	}
	out, err := jobs.MapReadyMessage(msg, func(name string) (string, error) { return s.local(port{id, name}) })
	if err != nil || out == msg {
		return nil, err
	}
	if event["message"], err = json.Marshal(out); err != nil {
		return nil, err
	}
	return json.Marshal(event)
}

// local returns the node's address for p, listening on a new one if needed.
func (s *Server) local(p port) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.ports[p]; f != nil {
		return f.Addr(), nil
	}
	if err := s.listen(p, ""); err != nil {
		return "", err
	}
	s.save()
	addr := s.ports[p].Addr()
	s.log.Info("job port opened", "job", p.Job, "port", p.Name, "addr", addr)
	return addr, nil
}

// listen opens p, on the address prefer if possible. s.mu is held, or s is new.
func (s *Server) listen(p port, prefer string) error {
	f, err := portfwd.Listen(prefer, func(ctx context.Context) (io.ReadWriteCloser, error) {
		conn, err := jobs.DialPort(ctx, s.tunnels, s.controller, s.token, p.Job, p.Name)
		if err != nil && ctx.Err() == nil {
			s.log.Warn("connect to job port", "job", p.Job, "port", p.Name, "err", err)
			select { // it may have ended
			case s.kick <- struct{}{}:
			default:
			}
		}
		return conn, err
	})
	if err != nil {
		return fmt.Errorf("listen for port %s of job %s: %w", p.Name, p.Job, err)
	}
	s.ports[p] = f
	return nil
}

// watch closes the ports of jobs that ended.
func (s *Server) watch(ctx context.Context) {
	tick := time.NewTicker(s.interval)
	defer tick.Stop()
	for {
		s.check(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-s.kick:
		}
	}
}

func (s *Server) check(ctx context.Context) {
	open := make(map[string]bool)
	s.mu.Lock()
	for p := range s.ports {
		open[p.Job] = true
	}
	s.mu.Unlock()
	for id := range open {
		over, err := s.over(ctx, id)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Debug("check job", "job", id, "err", err)
			}
			continue // the controller may be away
		}
		if over {
			s.drop(id)
		}
	}
}

// over reports whether the job has ended.
func (s *Server) over(ctx context.Context, id string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.controller.JoinPath("jobs", url.PathEscape(id)).String(), nil)
	if err != nil {
		return false, err
	}
	resp, err := s.transport.RoundTrip(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return true, nil
	case http.StatusOK:
		var j struct {
			State jobs.State `json:"state"`
		}
		err := json.NewDecoder(resp.Body).Decode(&j)
		return j.State.Terminal(), err
	default:
		return false, errors.New("controller replied " + resp.Status)
	}
}

func (s *Server) drop(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, f := range s.ports {
		if p.Job == id {
			f.Close()
			delete(s.ports, p)
		}
	}
	s.save()
	s.log.Info("job ports closed", "job", id)
}

func (s *Server) load() error {
	raw, err := os.ReadFile(s.state)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var saved []savedPort
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("%s: %w", s.state, err)
	}
	for _, p := range saved {
		if err := s.listen(port{p.Job, p.Name}, p.Addr); err != nil {
			return err
		}
	}
	return nil
}

// save records the open ports. s.mu is held.
func (s *Server) save() {
	saved := make([]savedPort, 0, len(s.ports))
	for p, f := range s.ports {
		saved = append(saved, savedPort{p.Job, p.Name, f.Addr()})
	}
	raw, err := json.Marshal(saved)
	if err == nil {
		if err = os.WriteFile(s.state+".tmp", raw, 0o600); err == nil {
			err = os.Rename(s.state+".tmp", s.state)
		}
	}
	if err != nil {
		s.log.Warn("job ports will change when the node agent restarts", "err", err)
	}
}
