package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Handler serves the job API (ROADMAP.md §3.2), mounted at /jobs and /jobs/.
//
//	POST   /jobs                          submit (requires a known API key)
//	GET    /jobs                          recent jobs
//	GET    /jobs/caches                   the node's shared caches
//	GET    /jobs/images                   learned per-image VRAM and runtime
//	GET    /jobs/specs                    named specs (jobs.specsDir)
//	GET    /jobs/{id}                     one job
//	DELETE /jobs/{id}                     cancel (owner only)
//	GET    /jobs/{id}/events              SSE stream of state changes
//	GET    /jobs/{id}/logs[?follow=1]     container output
//	GET    /jobs/{id}/artifacts           artifact listing
//	GET    /jobs/{id}/artifacts.tar       all artifacts as a tar stream
//	GET    /jobs/{id}/artifacts/{path...} one artifact file
//	GET    /jobs/{id}/ports/{port}        tunnel to a port (cluster nodes only)
//
// Submit answers 400 for an invalid spec, and 409 when the job cannot run as
// asked: resources.disk_gb exceeds the free space of jobs.dataDir, no machine
// meets its GPU requirements, or on_miss is "fail" and the queue's rough
// estimate already misses start_by.
type Handler struct {
	m   *Manager
	ks  types.KeyStore
	log *slog.Logger
	mux *http.ServeMux
}

// NewHandler builds the job API over m.
func NewHandler(m *Manager, ks types.KeyStore, log *slog.Logger) *Handler {
	h := &Handler{m: m, ks: ks, log: log, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /jobs", h.handleSubmit)
	h.mux.HandleFunc("GET /jobs", h.handleList)
	h.mux.HandleFunc("GET /jobs/caches", h.handleCaches)
	h.mux.HandleFunc("GET /jobs/images", h.handleImages)
	h.mux.HandleFunc("GET /jobs/specs", h.handleSpecs)
	h.mux.HandleFunc("GET /jobs/{id}", h.handleGet)
	h.mux.HandleFunc("DELETE /jobs/{id}", h.handleCancel)
	h.mux.HandleFunc("GET /jobs/{id}/events", h.handleEvents)
	h.mux.HandleFunc("GET /jobs/{id}/logs", h.handleLogs)
	h.mux.HandleFunc("GET /jobs/{id}/artifacts", h.handleArtifactList)
	h.mux.HandleFunc("GET /jobs/{id}/artifacts.tar", h.handleArtifactTar)
	h.mux.HandleFunc("GET /jobs/{id}/artifacts/{path...}", h.handleArtifactFile)
	h.mux.HandleFunc("GET /jobs/{id}/ports/{port}", h.handlePort)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

// Routes returns the pre-routed handler (see internal/types/doc.go).
func (h *Handler) Routes() http.Handler { return h.mux }

// caller resolves the bearer key. Submitting or cancelling runs containers on
// the host, so unlike the proxy and lease API it requires a known key.
func (h *Handler) caller(r *http.Request) (types.KeyInfo, bool) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		return types.KeyInfo{}, false
	}
	return h.ks.Lookup(strings.TrimSpace(tok))
}

func (h *Handler) handleSubmit(w http.ResponseWriter, r *http.Request) {
	who, ok := h.caller(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "submitting jobs requires a known API key (Authorization: Bearer ...)")
		return
	}
	var spec Spec
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		writeError(w, http.StatusBadRequest, "decode job spec: "+err.Error())
		return
	}
	j, created, err := h.m.submit(who, spec, false)
	switch {
	case errors.Is(err, ErrInvalidSpec):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrMayNotRent):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, ErrInsufficientDisk), errors.Is(err, ErrWouldMiss), errors.Is(err, ErrNoCompatibleGPU):
		writeError(w, http.StatusConflict, err.Error())
	case err != nil:
		h.log.Error("submit job", "err", err)
		writeError(w, http.StatusInternalServerError, "submit job: "+err.Error())
	case created:
		writeJSON(w, http.StatusCreated, j)
	default:
		writeJSON(w, http.StatusOK, j)
	}
}

func (h *Handler) handleList(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = n
	}
	jobs, err := h.m.List(limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if jobs == nil {
		jobs = []Job{}
	}
	writeJSON(w, http.StatusOK, jobs)
}

// handleCaches lists the shared caches jobs may mount. Their contents are
// shared by every job of every owner that mounts them.
func (h *Handler) handleCaches(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.m.Caches())
}

func (h *Handler) handleSpecs(w http.ResponseWriter, r *http.Request) {
	specs, err := h.m.cfg.Specs.List()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if specs == nil {
		specs = []NamedSpec{}
	}
	writeJSON(w, http.StatusOK, specs)
}

func (h *Handler) handleImages(w http.ResponseWriter, r *http.Request) {
	stats, err := h.m.ImageStats()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

// job loads the {id} job, writing 404/500 itself when it cannot.
func (h *Handler) job(w http.ResponseWriter, r *http.Request) (Job, bool) {
	j, ok, err := h.m.Get(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return Job{}, false
	}
	if !ok {
		writeError(w, http.StatusNotFound, "no such job")
		return Job{}, false
	}
	return j, true
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	if j, ok := h.job(w, r); ok {
		writeJSON(w, http.StatusOK, j)
	}
}

func (h *Handler) handleCancel(w http.ResponseWriter, r *http.Request) {
	who, ok := h.caller(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "cancelling jobs requires a known API key")
		return
	}
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	if j.Owner != who.Name {
		writeError(w, http.StatusForbidden, "only the job's owner can cancel it")
		return
	}
	if !j.State.Terminal() {
		h.m.Cancel(j.ID)
	}
	writeJSON(w, http.StatusAccepted, j)
}

// handleEvents replays the job's events, then streams new ones until the job
// reaches a terminal state or the client goes away.
func (h *Handler) handleEvents(w http.ResponseWriter, r *http.Request) {
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	// Subscribe before replaying so nothing falls between the two.
	live, unsubscribe := h.m.Subscribe(j.ID)
	defer unsubscribe()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	var last int64
	send := func(e Event) (done bool) {
		if e.Seq <= last {
			return false
		}
		last = e.Seq
		data, _ := json.Marshal(e)
		fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", e.Seq, e.State, data)
		flusher.Flush()
		return e.State.Terminal()
	}
	catchUp := func() (done bool) {
		events, err := h.m.Events(j.ID, last)
		if err != nil {
			h.log.Warn("read job events", "id", j.ID, "err", err)
			return true
		}
		for _, e := range events {
			if send(e) {
				return true
			}
		}
		return false
	}
	if catchUp() {
		return
	}
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-live:
			// Event sequence numbers are global across jobs, so a gap cannot be
			// detected from the event itself; the store is the source of truth
			// and a wakeup just means "read what is new".
			if catchUp() {
				return
			}
		case <-keepalive.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

// handleLogs writes the logs of the job's finished attempts, then, while it
// runs, the current attempt's live output.
func (h *Handler) handleLogs(w http.ResponseWriter, r *http.Request) {
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	f, err := os.Open(h.m.LogPath(j.ID))
	switch {
	case errors.Is(err, fs.ErrNotExist): // no attempt has finished
		f = nil
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	default:
		defer f.Close()
		io.Copy(w, f)
	}
	if j.State != StateRunning {
		return
	}
	follow := r.URL.Query().Get("follow") == "1"
	out := io.Writer(w)
	if fl, ok := w.(http.Flusher); ok && follow {
		out = flushWriter{w, fl}
	}
	if j.Node != "" {
		if err := h.m.remoteLogs(r.Context(), j, follow, f, out); err != nil {
			h.log.Warn("stream job logs", "id", j.ID, "err", err)
		}
		return
	}
	if j.mayRerun() {
		fmt.Fprint(out, attemptHeader(j.Attempt))
	}
	if err := h.m.Executor().Logs(r.Context(), containerName(j.ID), follow, out); err != nil {
		h.log.Warn("stream job logs", "id", j.ID, "err", err)
	}
}

type flushWriter struct {
	w io.Writer
	f http.Flusher
}

func (fw flushWriter) Write(p []byte) (int, error) {
	n, err := fw.w.Write(p)
	fw.f.Flush()
	return n, err
}

func (h *Handler) handleArtifactList(w http.ResponseWriter, r *http.Request) {
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	list, err := listArtifacts(h.m.ArtifactsDir(j.ID))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (h *Handler) handleArtifactTar(w http.ResponseWriter, r *http.Request) {
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	w.Header().Set("Content-Type", "application/x-tar")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", j.ID+"-artifacts.tar"))
	if err := node.WriteTar(h.m.ArtifactsDir(j.ID), w, nil); err != nil {
		h.log.Warn("write artifact tar", "id", j.ID, "err", err)
	}
}

func (h *Handler) handleArtifactFile(w http.ResponseWriter, r *http.Request) {
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	f, info, err := openArtifact(h.m.ArtifactsDir(j.ID), r.PathValue("path"))
	if err != nil {
		writeError(w, http.StatusNotFound, "no such artifact")
		return
	}
	defer f.Close()
	http.ServeContent(w, r, info.Name(), info.ModTime(), f)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
