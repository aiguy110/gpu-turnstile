// Package proxy implements the OpenAI-compatible /v1 API. GET /v1/models is
// answered from the named specs (catalog.go). Every other /v1/* request names
// a model: the proxy has the router start (or find) the model's job, queues
// for a slot beside it, waits until the job serves, then streams the
// request/response to/from it, releasing the GPU exactly once when the
// exchange is done. A request that allows it goes to a third-party provider
// instead when the cluster cannot serve it, or not in time (upstream.go).
package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/router"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// maxBodyBytes caps a request body: the proxy reads it whole to find the
// model and size the request. Larger bodies are answered 413.
const maxBodyBytes = 64 << 20

// maxRestarts bounds how often one request starts its model again after the
// model's job was stopped while the request waited.
const maxRestarts = 3

// anonymousName is the display name used for unknown/missing API keys.
const anonymousName = "anon"

// Queue admits requests beside their model's job. A types.Scheduler is one for
// a single machine, jobs.ModelQueue for a cluster.
type Queue interface {
	Acquire(spec types.AcquireSpec) types.Ticket
	EstimateStart(spec types.AcquireSpec) (at time.Time, known bool)
}

// Handler serves /v1 through the GPU scheduler and the model router.
type Handler struct {
	sched    Queue
	ks       types.KeyStore
	models   *router.Router
	log      *slog.Logger
	activity types.ActivityStore
	routing  types.RoutingCfg
	// created is the "created" time of every /v1/models row: when the
	// handler was built.
	created int64

	proxy    *httputil.ReverseProxy // to model jobs
	upstream *httputil.ReverseProxy // to upstream providers
}

// jobRequest is how a request reaches its model job.
type jobRequest struct {
	addr string
	// fallback, if set, serves the request elsewhere when the job fails
	// before its first response byte.
	fallback func()
}

type jobRequestKey struct{}

// New constructs the /v1 handler. activity may be nil.
func New(sched Queue, ks types.KeyStore, models *router.Router, routing types.RoutingCfg, activity types.ActivityStore, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	h := &Handler{
		sched:    sched,
		ks:       ks,
		models:   models,
		log:      log,
		activity: activity,
		routing:  routing,
		created:  time.Now().Unix(),
	}
	capture := func(resp *http.Response) error {
		if c := captureFromContext(resp.Request.Context()); c != nil {
			c.status = resp.StatusCode
			c.noBody = resp.Request.Method == http.MethodHead || resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotModified
			c.parser = newResponseParser(resp.Header.Get("Content-Type"), c.emit)
			resp.Body = &observedBody{ReadCloser: resp.Body, capture: c}
		}
		return nil
	}
	// httputil's ReverseProxy streams and flushes response bodies (including
	// SSE token streams), so we do not buffer.
	h.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(&url.URL{Scheme: "http", Host: pr.In.Context().Value(jobRequestKey{}).(*jobRequest).addr})
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			// Dial errors, a job that died before answering, and client
			// disconnects. No body if the client is gone.
			h.log.Warn("proxy: model job error", "path", r.URL.Path, "err", err)
			if jr := r.Context().Value(jobRequestKey{}).(*jobRequest); jr.fallback != nil && r.Context().Err() == nil {
				jr.fallback()
				return
			}
			if c := captureFromContext(r.Context()); c != nil {
				c.fail(err.Error(), r.Context().Err() != nil)
			}
			if r.Context().Err() == nil {
				w.WriteHeader(http.StatusBadGateway)
			}
		},
		ModifyResponse: capture,
	}
	h.upstream = h.newUpstreamProxy(capture)
	return h
}

// Routes returns an http.Handler that mounts this handler under "/v1/".
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/v1/", h)
	return mux
}

// ServeHTTP handles a single OpenAI-compatible request: authenticate, route
// the model, start its job if needed, acquire a slot beside it, wait for the
// grant and for the job to serve (or client cancel), then reverse proxy and
// release exactly once. At any point before the first response byte, a
// request that may leave the cluster can go to an upstream instead.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if isCatalogPath(r.URL.Path) {
		h.serveCatalog(w, r)
		return
	}

	// 1. Auth / priority.
	token := bearerToken(r)
	name := anonymousName
	prio := h.ks.AnonymousPriority()
	var startBy time.Time
	info, found := h.ks.Lookup(token)
	if found {
		name = info.Name
		prio = info.Priority
		startBy = info.StartBy(time.Now())
	}

	// 2. Read the body, route it to a model and size it.
	buf, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	_ = r.Body.Close()
	switch {
	case err != nil:
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", "read request body: "+err.Error())
		return
	case len(buf) > maxBodyBytes:
		writeError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "",
			"request body exceeds "+strconv.Itoa(maxBodyBytes>>20)+" MiB")
		return
	}
	rt, rerr := h.route(buf)
	um := h.routing.UpstreamModels[rt.model]
	allowed := false
	if rerr == nil {
		allowed, rerr = mayLeave(r.Header, info, found, rt.virtual)
		// Other methods could manage the provider account.
		allowed = allowed && len(um.At) > 0 && r.Method == http.MethodPost
	}
	if rerr == nil && !allowed {
		if rerr = rt.clusterErr; rerr != nil && rerr.status == http.StatusNotFound && len(um.At) > 0 {
			rerr = &requestError{status: http.StatusForbidden, typ: "invalid_request_error", code: "upstream_not_allowed",
				msg: "the model " + string(rt.model) + " is only available from an upstream provider: send a POST with " +
					upstreamHeader + ": " + types.UpstreamAllow + " and a key that permits it"}
		}
	}
	if rerr != nil {
		h.log.Info("proxy: rejected", "name", name, "model", string(rt.model), "reason", rerr.msg)
		rerr.write(w)
		return
	}
	_, prompt, inputTools := parseRequest(buf)
	h.restoreBody(r, rt.body)

	requestID := newRequestID()
	var capture *responseCapture
	if h.activity != nil {
		h.activity.Begin(types.LLMActivity{
			ID: requestID, Name: name, Priority: prio, Model: rt.model, Alias: rt.alias,
			Endpoint: r.URL.Path, Prompt: prompt, ToolCalls: inputTools,
			EnqueuedAt: time.Now(),
		})
		capture = &responseCapture{id: requestID, store: h.activity, ctx: r.Context()}
		r = r.WithContext(context.WithValue(r.Context(), captureContextKey{}, capture))
	}
	fail := func(e *requestError, canceled bool) {
		h.log.Info("proxy: request failed", "name", name, "model", string(rt.model), "status", e.status, "reason", e.msg)
		if capture != nil {
			capture.fail(e.msg, canceled)
		}
		e.write(w)
	}
	start := time.Now()
	leaveCluster := func(why string) {
		h.log.Info("proxy: going upstream", "name", name, "model", string(rt.model), "reason", why)
		h.serveUpstream(w, r, requestID, buf, rt, time.Since(start))
	}
	// unserved ends a request that the cluster cannot serve.
	unserved := func(e *requestError) {
		if allowed {
			leaveCluster(e.msg)
			return
		}
		fail(e, false)
	}
	if rt.clusterErr != nil {
		unserved(rt.clusterErr)
		return
	}

	// 3. Start (or find) the model's job, unless the wait limit is already
	// known to be missed.
	spec := types.AcquireSpec{
		ID:        requestID,
		Name:      name,
		Priority:  prio,
		Kind:      types.KindLLM,
		Model:     rt.model,
		Alias:     rt.alias,
		CtxTokens: rt.ctxTokens,
		StartBy:   startBy,
	}
	wait, limited := waitLimit(r.Header, rt.virtual, allowed, um)
	late := false
	var deadline <-chan time.Time
	if limited {
		eta, known := h.eta(rt.spec, spec)
		late = known && eta > wait || allowed && !known
		if late && allowed {
			h.startSpare(rt.spec)
			leaveCluster("the cluster would not serve within " + strconv.Itoa(wait) + " s")
			return
		}
		t := time.NewTimer(min(time.Duration(wait), (1<<63-1)/time.Second) * time.Second)
		defer t.Stop()
		deadline = t.C
	}
	var notReady *requestError
	if late {
		notReady = h.notReady(rt.spec, spec, wait) // before its own job counts
	}
	run, err := h.models.Ensure(rt.model, prio, startBy)
	if err != nil {
		unserved(notStarted(err))
		return
	}
	if late {
		h.models.Leave(run, true)
		fail(notReady, false)
		return
	}

	// 4. Queue for a slot beside the job.
	ticket := h.sched.Acquire(spec)
	keep := true // the job keeps starting when the request is gone
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			ticket.Release()
			h.models.Leave(run, keep)
		})
	}
	defer release()

	granted, ready := ticket.Granted(), (<-chan struct{})(nil)
	admitted := func() {
		granted, ready = nil, run.Ready()
		if h.activity != nil {
			h.activity.Granted(requestID, time.Now())
		}
	}
	for restarts, retries := 0, 0; granted != nil || ready != nil; {
		select {
		case <-granted:
			admitted()
		case <-ready:
			ready = nil
		case <-run.Done():
			var end *router.EndError
			errors.As(run.Err(), &end)
			// Stopped while idle before this request got a slot, or failed
			// before it served: start it again.
			again := end.Stopped() && granted != nil && restarts < maxRestarts
			if again {
				restarts++
			} else if again = end.Retryable() && retries < rt.spec.Spec.Retries; again {
				retries++
			}
			if again {
				next, err := h.models.Ensure(rt.model, prio, startBy)
				if err == nil {
					run = next
					if granted == nil { // its slot was beside the failed job
						ticket.Release()
						ticket = h.sched.Acquire(spec)
						granted, ready = ticket.Granted(), nil
					} // else the ticket keeps its place
					continue
				}
				release()
				unserved(notStarted(err))
				return
			}
			release()
			if end != nil && end.Code == jobs.ReasonNoCompatibleGPU {
				unserved(&requestError{status: http.StatusServiceUnavailable, typ: "server_error", code: string(end.Code), msg: end.Error()})
				return
			}
			unserved(&requestError{status: http.StatusBadGateway, typ: "server_error", msg: run.Err().Error()})
			return
		case <-deadline:
			if closed(ticket.Granted()) && closed(run.Ready()) {
				// Served within the limit after all (always so for wait=0).
				if granted != nil {
					admitted()
				}
				ready = nil
				continue
			}
			if !allowed {
				fail(h.notReady(rt.spec, spec, wait), false)
				return
			}
			keep = false
			release()
			h.startSpare(rt.spec)
			leaveCluster("not served by the cluster within " + strconv.Itoa(wait) + " s")
			return
		case <-r.Context().Done():
			// The client gave up first; the model's job keeps starting.
			release()
			h.log.Info("proxy: client canceled before the model served", "name", name, "model", string(rt.model))
			if capture != nil {
				capture.fail("client canceled before the model served", true)
			}
			w.WriteHeader(http.StatusRequestTimeout)
			return
		}
	}

	w.Header().Set(waitHeader, strconv.FormatInt(time.Since(start).Milliseconds(), 10))
	w.Header().Set(jobHeader, run.JobID())
	w.Header().Set(servedByHeader, servedByCluster)
	w.Header().Set(servedModelHeader, string(rt.model))

	// 5. Reverse-proxy. ReverseProxy streams the response and returns only
	// after the body is fully written (or errored, or the client left), so
	// the deferred release never frees the slot while the model streams.
	jr := &jobRequest{addr: run.Addr()}
	if allowed {
		jr.fallback = func() {
			release()
			leaveCluster("the model job failed before answering")
		}
	}
	h.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), jobRequestKey{}, jr)))
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// notReady is the 503 for request spec, which the cluster will not serve
// within its wait limit. The model's job keeps starting.
func (h *Handler) notReady(ns jobs.NamedSpec, spec types.AcquireSpec, wait int) *requestError {
	retry := wait
	if eta, _ := h.eta(ns, spec); eta > 0 {
		retry = eta
	}
	return &requestError{status: http.StatusServiceUnavailable, typ: "server_error", code: "model_not_ready",
		msg:        "model " + string(spec.Model) + " will not serve within the request's wait of " + strconv.Itoa(wait) + " s",
		retryAfter: max(retry, 1)}
}

// parsePreferWait reads RFC 7240 "Prefer: wait=<seconds>".
func parsePreferWait(hdr http.Header) (int, bool) {
	for _, v := range hdr.Values("Prefer") {
		for p := range strings.SplitSeq(v, ",") {
			k, val, ok := strings.Cut(strings.TrimSpace(p), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "wait") {
				if n, err := strconv.Atoi(strings.Trim(strings.TrimSpace(val), `"`)); err == nil && n >= 0 {
					return n, true
				}
			}
		}
	}
	return 0, false
}

// requestError is an OpenAI-style error answer.
type requestError struct {
	status     int
	typ, code  string
	param      string
	msg        string
	retryAfter int
}

func (e *requestError) write(w http.ResponseWriter) {
	if e.retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(e.retryAfter))
	}
	body := map[string]any{"message": e.msg, "type": e.typ}
	if e.code != "" {
		body["code"] = e.code
	}
	if e.param != "" {
		body["param"] = e.param
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": body})
}

// notStarted is the answer when a model's job could not be submitted.
func notStarted(err error) *requestError {
	e := &requestError{status: http.StatusServiceUnavailable, typ: "server_error", msg: err.Error()}
	if errors.Is(err, jobs.ErrNoCompatibleGPU) {
		e.code = string(jobs.ReasonNoCompatibleGPU)
	}
	return e
}

func writeError(w http.ResponseWriter, status int, typ, code, msg string) {
	(&requestError{status: status, typ: typ, code: code, msg: msg}).write(w)
}

// restoreBody sets r.Body to a fresh reader over buf and syncs the length
// headers.
func (h *Handler) restoreBody(r *http.Request, buf []byte) {
	r.Body = io.NopCloser(bytes.NewReader(buf))
	r.ContentLength = int64(len(buf))
	r.Header.Set("Content-Length", strconv.Itoa(len(buf)))
}

func parseRequest(buf []byte) (types.Model, string, []types.ToolCall) {
	if len(bytes.TrimSpace(buf)) == 0 {
		return "", "", nil
	}
	var probe struct {
		Model    string `json:"model"`
		Input    any    `json:"input"`
		Messages []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(buf, &probe); err != nil {
		return "", "", nil
	}
	var prompt string
	toolByID := make(map[string]int)
	var tools []types.ToolCall
	for _, message := range probe.Messages {
		if message.Role == "user" {
			prompt = contentText(message.Content)
		}
		for _, call := range message.ToolCalls {
			toolByID[call.ID] = len(tools)
			tools = append(tools, types.ToolCall{ID: call.ID, Name: call.Function.Name, Arguments: call.Function.Arguments})
		}
		if message.Role == "tool" {
			result := contentText(message.Content)
			if i, ok := toolByID[message.ToolCallID]; ok {
				tools[i].Result = result
			} else {
				tools = append(tools, types.ToolCall{ID: message.ToolCallID, Result: result})
			}
		}
	}
	if prompt == "" && probe.Input != nil {
		prompt = contentText(probe.Input)
	}
	return types.Model(probe.Model), prompt, tools
}

func contentText(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case []any:
		var out strings.Builder
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				if text, ok := m["text"].(string); ok {
					out.WriteString(text)
				}
			}
		}
		return out.String()
	default:
		raw, _ := json.Marshal(value)
		return string(raw)
	}
}

// bearerToken extracts the API key from "Authorization: Bearer X"
// (case-insensitive scheme), falling back to the "X-Api-Key" header.
func bearerToken(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); auth != "" {
		const scheme = "bearer "
		if len(auth) >= len(scheme) && strings.EqualFold(auth[:len(scheme)], scheme) {
			return strings.TrimSpace(auth[len(scheme):])
		}
	}
	return strings.TrimSpace(r.Header.Get("X-Api-Key"))
}

// newRequestID returns a random hex id for an AcquireSpec.
func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failure is effectively fatal for uniqueness; fall back to
		// a timestamp so we never panic in a request path.
		return "req-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return "req-" + hex.EncodeToString(b[:])
}
