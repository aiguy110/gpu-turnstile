package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Upstream providers (ROADMAP.md §2.4): a request that allows it is sent to a
// third-party provider when no model job in the cluster can serve it, or not
// within its wait.

const (
	upstreamHeader    = "X-Turnstile-Upstream"
	servedByHeader    = "X-Turnstile-Served-By"
	servedModelHeader = "X-Turnstile-Served-Model"
	waitHeader        = "X-Turnstile-Wait"
	jobHeader         = "X-Turnstile-Job"
	// servedByCluster is the X-Turnstile-Served-By of a model job.
	servedByCluster = "cluster"
)

// mayLeave reports whether a request may go to an upstream: the key's forbid,
// then the request's header, the virtual model's setting and the key's
// default decide. Upstreams cost money, so a caller without a known key never
// may.
func mayLeave(hdr http.Header, key types.KeyInfo, known bool, vm types.VirtualModelCfg) (bool, *requestError) {
	asked := strings.ToLower(strings.TrimSpace(hdr.Get(upstreamHeader)))
	switch asked {
	case "", types.UpstreamNever, types.UpstreamAllow:
	default:
		return false, &requestError{status: http.StatusBadRequest, typ: "invalid_request_error",
			msg: upstreamHeader + " must be " + types.UpstreamNever + " or " + types.UpstreamAllow}
	}
	if !known || key.Upstream == types.UpstreamForbid {
		return false, nil
	}
	for _, policy := range []string{asked, vm.Upstream, key.Upstream} {
		if policy != "" {
			return policy == types.UpstreamAllow, nil
		}
	}
	return false, nil
}

// waitLimit is how many seconds the request waits for the cluster: what it
// says itself, else its virtual model's wait, else, when it may go upstream,
// the model's.
func waitLimit(hdr http.Header, vm types.VirtualModelCfg, allowed bool, um types.UpstreamModelCfg) (int, bool) {
	if s, ok := parsePreferWait(hdr); ok {
		return s, true
	}
	if vm.Wait != nil {
		return *vm.Wait, true
	}
	if allowed && um.Wait != nil {
		return *um.Wait, true
	}
	return 0, false
}

// eta estimates the seconds until request spec would be served by the
// cluster: its wait in the GPU queue and what is left of its model's start.
// known is false when the model is not ready and nothing tells how long
// either takes.
func (h *Handler) eta(ns jobs.NamedSpec, spec types.AcquireSpec) (secs int, known bool) {
	state, readyIn := h.models.State(spec.Model)
	if state != "ready" && readyIn == nil {
		return 0, false
	}
	until := func(at time.Time) int { return int(math.Ceil(max(time.Until(at), 0).Seconds())) }
	switch state {
	case "ready", "loading":
		at, _ := h.sched.EstimateStart(spec)
		return max(*readyIn, until(at)), true
	}
	at, known := h.sched.EstimateStart(modelJobSpec(ns, spec.Priority, spec.StartBy))
	return until(at) + *readyIn, known
}

// modelJobSpec is the GPU queue request that ns's model job would make.
func modelJobSpec(ns jobs.NamedSpec, prio types.Priority, startBy time.Time) types.AcquireSpec {
	return types.AcquireSpec{
		Kind: types.KindJob, Model: types.Model(ns.Name), Priority: prio, StartBy: startBy,
		VRAMMB: packedVRAM(ns), Slots: ns.Model.Slots, CtxPool: ns.Model.CtxPool,
	}
}

// startSpare starts a request's model for the next one, unless it already
// has a job or there is no free room for it.
func (h *Handler) startSpare(ns jobs.NamedSpec) {
	model := types.Model(ns.Name)
	if state, _ := h.models.State(model); state != "cold" {
		return
	}
	prio := h.ks.AnonymousPriority() // it serves nobody yet, so anyone may evict it
	spec := modelJobSpec(ns, prio, time.Time{})
	spec.Spare = true
	if _, fits := h.sched.EstimateStart(spec); !fits {
		return
	}
	if err := h.models.StartSpare(model, prio); err != nil {
		h.log.Warn("proxy: start model for later requests", "model", string(model), "err", err)
	}
}

// upstreamTarget is one prepared attempt at an upstream.
type upstreamTarget struct {
	name  string // the provider
	model string // the model there
	base  *url.URL
	key   string
	body  []byte
}

// upstreamRequest is what the upstream transport needs beside the request.
type upstreamRequest struct {
	id      string // activity ID
	targets []upstreamTarget
	served  upstreamTarget // set by the transport
}

type upstreamRequestKey struct{}

// serveUpstream sends the client's original body to the model's upstreams,
// the first that takes it, and streams the answer.
func (h *Handler) serveUpstream(w http.ResponseWriter, r *http.Request, id string, body []byte, rt routeResult, waited time.Duration) {
	ur := &upstreamRequest{id: id}
	for _, at := range h.routing.UpstreamModels[rt.model].At {
		cfg := h.routing.Upstreams[at.Upstream]
		base, err := url.Parse(cfg.URL)
		var out []byte
		if err == nil {
			if base.Path == "" {
				base.Path = "/" // JoinPath keeps an empty one relative
			}
			out, err = upstreamBody(body, at, rt.virtual)
		}
		if err != nil {
			h.log.Error("proxy: prepare upstream request", "upstream", at.Upstream, "err", err)
			continue
		}
		ur.targets = append(ur.targets, upstreamTarget{name: at.Upstream, model: at.Model, base: base, key: cfg.Key, body: out})
	}
	for _, k := range []string{jobHeader, servedByHeader, servedModelHeader} {
		w.Header().Del(k)
	}
	w.Header().Set(waitHeader, strconv.FormatInt(waited.Milliseconds(), 10))
	h.upstream.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), upstreamRequestKey{}, ur)))
}

// upstreamBody is the client's body for the model at an upstream. A virtual
// model's inject is meant for the cluster's model server and left out.
func upstreamBody(client []byte, at types.UpstreamTarget, vm types.VirtualModelCfg) ([]byte, error) {
	var body map[string]any
	dec := json.NewDecoder(bytes.NewReader(client))
	dec.UseNumber()
	if err := dec.Decode(&body); err != nil {
		return nil, err
	}
	// OpenRouter's fallback list: it could replace the mapped model.
	delete(body, "models")
	for _, inject := range []map[string]any{at.Inject, vm.UpstreamInject} {
		if len(inject) > 0 {
			deepMerge(body, normalize(inject).(map[string]any))
		}
	}
	body["model"] = at.Model
	return json.Marshal(body)
}

// newUpstreamProxy builds the reverse proxy for upstreams. capture is the
// response hook it shares with the cluster's proxy.
func (h *Handler) newUpstreamProxy(capture func(*http.Response) error) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			// Only what the provider needs: the client's other headers may
			// hold credentials (its turnstile key) or identify it.
			hdr := http.Header{"Accept-Encoding": {"identity"}}
			for _, k := range []string{"Content-Type", "Accept"} {
				if v := pr.In.Header.Values(k); len(v) > 0 {
					hdr[k] = v
				}
			}
			pr.Out.Header = hdr
		},
		Transport: &upstreamTransport{base: http.DefaultTransport, activity: h.activity, log: h.log},
		ModifyResponse: func(resp *http.Response) error {
			for k := range resp.Header {
				if strings.HasPrefix(k, "X-Turnstile-") {
					resp.Header.Del(k) // the provider may be a turnstile too
				}
			}
			ur := resp.Request.Context().Value(upstreamRequestKey{}).(*upstreamRequest)
			resp.Header.Set(servedByHeader, ur.served.name)
			resp.Header.Set(servedModelHeader, ur.served.model)
			return capture(resp)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			gone := r.Context().Err() != nil
			h.log.Warn("proxy: upstream provider error", "path", r.URL.Path, "err", err)
			if c := captureFromContext(r.Context()); c != nil {
				c.fail(err.Error(), gone)
			}
			if !gone {
				(&requestError{status: http.StatusBadGateway, typ: "server_error", code: "upstream_unavailable",
					msg: "no upstream provider could be reached"}).write(w)
			}
		},
	}
}

// upstreamTransport sends a request to its targets in order until one takes
// it. The last one's answer stands, whatever it is.
type upstreamTransport struct {
	base     http.RoundTripper
	activity types.ActivityStore
	log      *slog.Logger
}

func (t *upstreamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	ur := r.Context().Value(upstreamRequestKey{}).(*upstreamRequest)
	err := errors.New("no usable upstream")
	for i, target := range ur.targets {
		out := r.Clone(r.Context())
		// The configured base stands in for the "/v1" clients use.
		out.URL = target.base.JoinPath(strings.TrimPrefix(r.URL.EscapedPath(), "/v1"))
		out.URL.RawQuery = r.URL.RawQuery
		out.Host = ""
		out.Header.Set("Authorization", "Bearer "+target.key)
		out.ContentLength = int64(len(target.body))
		out.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(target.body)), nil }
		out.Body, _ = out.GetBody()

		ur.served = target
		if t.activity != nil {
			t.activity.Upstream(ur.id, target.name, target.model, time.Now())
		}
		var resp *http.Response
		resp, err = t.base.RoundTrip(out)
		if i == len(ur.targets)-1 || r.Context().Err() != nil {
			return resp, err
		}
		if err == nil {
			if !refused(resp.StatusCode) {
				return resp, nil
			}
			_ = resp.Body.Close()
			t.log.Warn("proxy: upstream refused the request; trying the next", "upstream", target.name, "status", resp.StatusCode)
			continue
		}
		t.log.Warn("proxy: upstream unreachable; trying the next", "upstream", target.name, "err", err)
	}
	return nil, err
}

// refused reports whether an answer is about the provider (credentials,
// credit, rate limits, a missing model, an outage) rather than the request, so
// that another provider may do better.
func refused(status int) bool {
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusNotFound,
		http.StatusRequestTimeout, http.StatusTooManyRequests:
		return true
	}
	return status >= 500
}
