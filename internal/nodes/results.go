package nodes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// A job's logs and output files go from its node to the controller, never the
// other way round, because the controller may be unable to reach the node:
//
//	GET  /nodes/{name}/jobs/{id}/{attempt}/logs           {"size": N} stored so far
//	POST /nodes/{name}/jobs/{id}/{attempt}/logs?offset=N  the log from byte N on
//	PUT  /nodes/{name}/jobs/{id}/{attempt}/outputs        a tar of the output directories
//	PUT  /nodes/{name}/jobs/{id}/{attempt}/checkpoint     a tar of the checkpoint directory
//
// GET on the last two returns what the controller has from earlier attempts
// (DesiredJob.Restore). The log is sent while the job runs and the others once
// it ended, checkpoints only by volatile nodes; JobStatus.Collected then tells the controller that it has everything. 410 means that
// the controller no longer wants anything from this attempt.

// Names in DesiredJob.Dirs, and of the tars above.
const (
	OutputsDir    = "outputs" // a prefix: each output is a directory in it
	CheckpointDir = "checkpoint"
)

// AttemptFiles are the paths where the controller keeps what it receives from
// a job attempt. Checkpoint is empty when it wants none.
type AttemptFiles struct{ Log, Outputs, Checkpoint string }

// JobFiles locates the files of a job attempt; ok is false when that attempt
// is not (or no longer) on that node.
type JobFiles func(name, id string, attempt int) (files AttemptFiles, ok bool)

// SetJobFiles accepts job logs and outputs from nodes.
func (h *Handler) SetJobFiles(f JobFiles) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.files = f
}

// resultFiles authorizes a request about a job attempt and locates its files,
// writing the error itself when it cannot.
func (h *Handler) resultFiles(w http.ResponseWriter, r *http.Request) (files AttemptFiles, ok bool) {
	name := r.PathValue("name")
	if code, msg := h.check(name, r); code != 0 {
		h.refuse(w, code, msg)
		return files, false
	}
	attempt, err := strconv.Atoi(r.PathValue("attempt"))
	h.mu.Lock()
	locate := h.files
	h.mu.Unlock()
	if err == nil && locate != nil {
		files, ok = locate(name, r.PathValue("id"), attempt)
	}
	if !ok {
		h.refuse(w, http.StatusGone, "this job attempt is not on this node")
	}
	return files, ok
}

// refuse answers without waiting for a request body that may never end.
func (h *Handler) refuse(w http.ResponseWriter, code int, msg string) {
	http.NewResponseController(w).SetReadDeadline(time.Now())
	writeError(w, code, msg)
}

func (h *Handler) handleLogSize(w http.ResponseWriter, r *http.Request) {
	files, ok := h.resultFiles(w, r)
	if !ok {
		return
	}
	var size int64
	info, err := os.Stat(files.Log)
	switch {
	case err == nil:
		size = info.Size()
	case !errors.Is(err, os.ErrNotExist):
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"size": size})
}

// handleLogs stores the log from an offset on, as it arrives. A connection
// that died unnoticed can overlap with its replacement: both write the same
// bytes to the same places.
func (h *Handler) handleLogs(w http.ResponseWriter, r *http.Request) {
	files, ok := h.resultFiles(w, r)
	if !ok {
		return
	}
	path := files.Log
	fail := func(err error) {
		h.log.Warn("receive job log", "node", r.PathValue("name"), "id", r.PathValue("id"), "err", err)
		h.refuse(w, http.StatusInternalServerError, err.Error())
	}
	offset, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil || offset < 0 {
		h.refuse(w, http.StatusBadRequest, "offset must be a byte count")
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		fail(err)
		return
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, 0o644)
	if err != nil {
		fail(err)
		return
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil {
		fail(err)
		return
	} else if offset > info.Size() {
		h.refuse(w, http.StatusConflict, fmt.Sprintf("offset %d is past the %d bytes stored", offset, info.Size()))
		return
	}
	// The stream lasts as long as the job; end it when the controller stops.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-h.closed:
			http.NewResponseController(w).SetReadDeadline(time.Now())
		case <-done:
		}
	}()
	body := r.Body
	if _, rented := jobOf(r.PathValue("name")); rented {
		body = http.MaxBytesReader(w, body, max(rentedLogMax-offset, 0))
	}
	if _, err := io.Copy(io.NewOffsetWriter(f, offset), body); err != nil {
		if !closed(h.closed) && r.Context().Err() == nil {
			h.log.Warn("receive job log", "node", r.PathValue("name"), "id", r.PathValue("id"), "err", err)
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

// attemptDir authorizes a request about a job attempt's outputs or checkpoint
// and locates that directory, writing the error itself when it cannot.
func (h *Handler) attemptDir(w http.ResponseWriter, r *http.Request) (what, dir string, ok bool) {
	files, ok := h.resultFiles(w, r)
	if !ok {
		return "", "", false
	}
	what, dir = path.Base(r.URL.Path), files.Outputs
	if what == CheckpointDir {
		dir = files.Checkpoint
	}
	if dir == "" {
		h.refuse(w, http.StatusGone, "the "+what+" of this job attempt is not wanted")
		return "", "", false
	}
	return what, dir, true
}

// handlePutFiles replaces the job's outputs or checkpoint with the files in
// the request.
func (h *Handler) handlePutFiles(w http.ResponseWriter, r *http.Request) {
	what, dir, ok := h.attemptDir(w, r)
	if !ok {
		return
	}
	body := r.Body
	if _, rented := jobOf(r.PathValue("name")); rented {
		body = http.MaxBytesReader(w, body, rentedFilesMax)
	}
	if err := replaceDir(dir, body); err != nil {
		h.log.Warn("receive job files", "node", r.PathValue("name"), "id", r.PathValue("id"), "what", what, "err", err)
		h.refuse(w, http.StatusInternalServerError, "receive "+what+": "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

// handleGetFiles sends the job's outputs or checkpoint of earlier attempts.
func (h *Handler) handleGetFiles(w http.ResponseWriter, r *http.Request) {
	what, dir, ok := h.attemptDir(w, r)
	if !ok {
		return
	}
	w.Header().Set("Content-Type", "application/x-tar")
	if err := node.WriteTar(dir, w, nil); err != nil {
		h.log.Warn("send job files", "node", r.PathValue("name"), "id", r.PathValue("id"), "what", what, "err", err)
		panic(http.ErrAbortHandler) // so that the node sees a cut transfer
	}
}

// replaceDir makes the files of the tar r the contents of dir, all or none.
func replaceDir(dir string, r io.Reader) error {
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(filepath.Dir(dir), "receiving-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := os.Chmod(tmp, 0o755); err != nil {
		return err
	}
	if err := node.ExtractTar(tmp, r); err != nil {
		return err
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return os.Rename(tmp, dir)
}

// errGone means that the controller wants nothing more from a job attempt.
var errGone = errors.New("the controller dropped this job attempt")

// Results sends job logs and outputs to the controller.
type Results struct {
	Controller string // controller base URL
	Name       string // node name in the controller config
	Token      string // that node's token
	// Client makes the requests; nil uses http.DefaultClient. It must have no
	// timeout.
	Client *http.Client
	// Tunnels opens connections to job ports; nil connects directly.
	Tunnels http.RoundTripper
	// Slow says why files take long to or from the controller now, "" if they
	// need not. nil never does.
	Slow func() string
	// Public fetches linked inputs; nil uses http.DefaultClient. It must have
	// no timeout.
	Public *http.Client
}

func (s *Results) client() *http.Client {
	if s.Client == nil {
		return http.DefaultClient
	}
	return s.Client
}

func (s *Results) attemptURL(st JobStatus, what string) string {
	return nodeURL(s.Controller, s.Name) + "/jobs/" + url.PathEscape(st.ID) + "/" + strconv.Itoa(st.Attempt) + "/" + what
}

func (s *Results) do(ctx context.Context, method string, st JobStatus, what string, body io.Reader) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, s.attemptURL(st, what), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.Token)
	resp, err := s.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	switch {
	case resp.StatusCode == http.StatusGone:
		return nil, errGone
	case resp.StatusCode != http.StatusOK:
		return nil, fmt.Errorf("controller replied %s: %s", resp.Status, bytes.TrimSpace(raw))
	}
	return raw, err
}

// send streams what write produces as the request body. write's context ends
// when the controller answers early.
func (s *Results) send(ctx context.Context, method string, st JobStatus, what string, write func(context.Context, io.Writer) error) error {
	ctx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	written := make(chan struct{})
	go func() {
		defer close(written)
		err := write(ctx, pw)
		if err == nil {
			err = ctx.Err() // cut short is not complete
		}
		pw.CloseWithError(err)
	}()
	_, err := s.do(ctx, method, st, what, pr)
	cancel()
	pr.CloseWithError(errors.New("request ended"))
	<-written
	return err
}

// sendLog sends what the controller lacks of the log that write produces.
func (s *Results) sendLog(ctx context.Context, st JobStatus, write func(context.Context, io.Writer) error) error {
	raw, err := s.do(ctx, http.MethodGet, st, "logs", nil)
	if err != nil {
		return err
	}
	var have struct {
		Size int64 `json:"size"`
	}
	if err := json.Unmarshal(raw, &have); err != nil {
		return fmt.Errorf("decode controller reply: %w", err)
	}
	return s.send(ctx, http.MethodPost, st, "logs?offset="+strconv.FormatInt(have.Size, 10), func(ctx context.Context, w io.Writer) error {
		return write(ctx, &skipWriter{w: w, skip: have.Size})
	})
}

// skipWriter drops the first skip bytes.
type skipWriter struct {
	w    io.Writer
	skip int64
}

func (s *skipWriter) Write(p []byte) (int, error) {
	n := int(min(s.skip, int64(len(p))))
	s.skip -= int64(n)
	if n == len(p) {
		return n, nil
	}
	m, err := s.w.Write(p[n:])
	return n + m, err
}

// shipLog sends the container's log while it runs. It returns once the whole
// log arrived after ended was closed, the controller wants no more of it, or
// ctx is done.
func (u *runner) shipLog(ctx context.Context, st JobStatus, ended <-chan struct{}) {
	exec := u.r.cfg.Exec
	for {
		// Following can end early or miss the last lines, so what counts is a
		// pass that began after the container exited.
		last := closed(ended)
		exists, err := true, error(nil)
		if last {
			exists, err = exec.Exists(ctx, u.container())
		}
		if err == nil && exists {
			err = u.r.cfg.Results.sendLog(ctx, st, func(ctx context.Context, w io.Writer) error {
				return exec.Logs(ctx, u.container(), !last, w)
			})
		}
		if ctx.Err() != nil || errors.Is(err, errGone) || err == nil && last {
			return
		}
		if err != nil {
			u.r.cfg.Log.Warn("send job log", "id", u.job.ID, "err", err, "retry_in", u.r.retry)
			if sleepCtx(ctx, u.r.retry) != nil {
				return
			}
			continue
		}
		select {
		case <-ended:
		case <-time.After(u.r.retry):
		case <-ctx.Done():
			return
		}
	}
}

// shipDir sends the ended job's outputs or checkpoint, as what says, and
// describes the files it could not read, if any.
func (u *runner) shipDir(ctx context.Context, st JobStatus, what string) (warning string) {
	dir := filepath.Join(u.dir(), "dirs", what)
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return "" // the job declared none
	}
	for {
		skipped, first := 0, ""
		err := u.r.cfg.Results.send(ctx, http.MethodPut, st, what, func(_ context.Context, w io.Writer) error {
			return node.WriteTar(dir, w, func(path string, _ error) {
				if skipped++; skipped == 1 {
					first = path
				}
			})
		})
		if err == nil && skipped > 0 {
			return fmt.Sprintf("%d files or directories are not readable by the node and were left out, first %s", skipped, first)
		}
		if err == nil || ctx.Err() != nil || errors.Is(err, errGone) {
			return ""
		}
		u.r.cfg.Log.Warn("send job files", "id", u.job.ID, "what", what, "err", err, "retry_in", u.r.retry)
		if sleepCtx(ctx, u.r.retry) != nil {
			return ""
		}
	}
}

// restore fills the job's outputs and checkpoint directories with what the
// controller has from earlier attempts. It keeps trying while the controller
// is away.
func (u *runner) restore(ctx context.Context) error {
	if u.r.cfg.Results == nil {
		return errors.New("restore files: not supported by this node")
	}
	for _, what := range []string{OutputsDir, CheckpointDir} {
		if !slices.ContainsFunc(u.job.Dirs, func(d JobDir) bool { return d.Name == what || strings.HasPrefix(d.Name, what+"/") }) {
			continue
		}
		dir := filepath.Join(u.dir(), "dirs", what)
		for {
			err := u.r.cfg.Results.fetchDir(ctx, u.st, what, dir)
			if err == nil {
				err = node.ShareTree(dir)
			}
			if err == nil {
				break
			}
			if ctx.Err() != nil || !errors.Is(err, errInterrupted) {
				return fmt.Errorf("restore %s: %w", what, err)
			}
			u.r.cfg.Log.Warn("restore job files", "id", u.job.ID, "what", what, "err", err, "retry_in", u.r.retry)
			if err := sleepCtx(ctx, u.r.retry); err != nil {
				return err
			}
		}
	}
	return nil
}

// fetchDir replaces dir with the controller's copy of a job's outputs or
// checkpoint.
func (s *Results) fetchDir(ctx context.Context, st JobStatus, what, dir string) error {
	return s.get(ctx, s.attemptURL(st, what), 0, func(body io.Reader) error { return replaceDir(dir, body) })
}
