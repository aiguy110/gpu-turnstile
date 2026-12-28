package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	activitystore "github.com/aiguy110/gpu-turnstile/internal/activity"
	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/router/routertest"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// provider is a fake upstream that records what it is sent.
type provider struct {
	*httptest.Server
	hits   int
	path   string
	header http.Header
	body   map[string]any
}

func newProvider(t *testing.T, status int, answer string) *provider {
	p := &provider{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.hits++
		p.path, p.header, p.body = r.URL.RequestURI(), r.Header.Clone(), nil
		_ = json.NewDecoder(r.Body).Decode(&p.body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Turnstile-Job", "theirs")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(p.Close)
	return p
}

// upstreamRig is a cluster with upstream p for models "m" and "far" (which
// exists only there), and keys with each policy.
type upstreamRig struct {
	h     *Handler
	f     *routertest.Jobs
	sched *fakeScheduler
	acts  *activitystore.Store
}

func newRig(t *testing.T, p *provider, addr string, granted bool, edit func(*types.RoutingCfg)) *upstreamRig {
	t.Helper()
	routing := types.RoutingCfg{
		Upstreams: map[string]types.UpstreamCfg{"prov": {URL: p.URL + "/api/v1", Key: "provider-key"}},
		UpstreamModels: map[types.Model]types.UpstreamModelCfg{
			"m":   {At: []types.UpstreamTarget{{Upstream: "prov", Model: "org/m"}}},
			"far": {At: []types.UpstreamTarget{{Upstream: "prov", Model: "org/far"}}, ContextLength: 1000},
		},
	}
	if edit != nil {
		edit(&routing)
	}
	keys := &fakeKeyStore{keys: map[string]types.KeyInfo{
		"plain":  {Name: "plain", Priority: 5},
		"allow":  {Name: "allow", Priority: 5, Upstream: types.UpstreamAllow},
		"forbid": {Name: "forbid", Priority: 5, Upstream: types.UpstreamForbid},
	}}
	acts, err := activitystore.New(types.ActivityCfg{}, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	rig := &upstreamRig{sched: &fakeScheduler{ticket: newFakeTicket(granted)}, acts: acts,
		f: routertest.New(routertest.WriteSpecs(t, testSpecs), addr)}
	rig.h = handlerOver(t, rig.sched, keys, rig.f, routing, acts)
	return rig
}

func (rig *upstreamRig) send(key, body string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions?x=1", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	rig.h.ServeHTTP(rec, req)
	return rec
}

func clusterServer(t *testing.T) string {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "cluster") }))
	t.Cleanup(s.Close)
	return strings.TrimPrefix(s.URL, "http://")
}

func wantServed(t *testing.T, what string, rec *httptest.ResponseRecorder, by, model string) {
	t.Helper()
	if rec.Code != http.StatusOK || rec.Header().Get(servedByHeader) != by || rec.Header().Get(servedModelHeader) != model {
		t.Errorf("%s: %d by %q model %q (%s), want 200 by %q model %q", what, rec.Code,
			rec.Header().Get(servedByHeader), rec.Header().Get(servedModelHeader), rec.Body, by, model)
	}
}

// Who may leave the cluster: the key's forbid, then the header, the virtual
// model and the key's default. Model "far" exists only upstream.
func TestUpstreamPolicy(t *testing.T) {
	p := newProvider(t, 200, `{}`)
	rig := newRig(t, p, "", true, func(r *types.RoutingCfg) {
		r.Virtual = map[types.Model]types.VirtualModelCfg{
			"v-allow": {Backend: "far", Upstream: types.UpstreamAllow},
			"v-never": {Backend: "far", Upstream: types.UpstreamNever},
		}
	})
	for _, c := range []struct {
		key, header, model string
		code               int
	}{
		{"plain", "", "far", 403},
		{"plain", "allow", "far", 200},
		{"plain", "never", "far", 403},
		{"plain", "sometimes", "far", 400},
		{"allow", "", "far", 200},
		{"allow", "never", "far", 403},
		{"forbid", "allow", "far", 403},
		{"forbid", "", "v-allow", 403},
		{"unknown", "allow", "far", 403},
		{"plain", "", "v-allow", 200},
		{"plain", "never", "v-allow", 403},
		{"allow", "", "v-never", 403},
		{"plain", "allow", "v-never", 200},
		{"allow", "", "nope", 404},
	} {
		before := p.hits
		var hdr []string
		if c.header != "" {
			hdr = []string{upstreamHeader, c.header}
		}
		rec := rig.send(c.key, `{"model":"`+c.model+`"}`, hdr...)
		if rec.Code != c.code || (p.hits > before) != (c.code == 200) {
			t.Errorf("%+v: %d %s, %d provider calls", c, rec.Code, rec.Body, p.hits-before)
		}
	}
	if rig.sched.acquired != 0 || rig.f.Submits() != 0 {
		t.Errorf("acquired %d, submitted %d; want no GPU use", rig.sched.acquired, rig.f.Submits())
	}
	// Only a POST spends the provider key.
	req := httptest.NewRequest(http.MethodGet, "/v1/key", strings.NewReader(`{"model":"far"}`))
	req.Header.Set("Authorization", "Bearer allow")
	rec := httptest.NewRecorder()
	before := p.hits
	rig.h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || p.hits != before {
		t.Errorf("GET: %d, want 403 without a provider call", rec.Code)
	}
}

// The provider sees its own model name and key, the operator's injected
// fields, and nothing of the client's credentials.
func TestUpstreamRequestAndResponse(t *testing.T) {
	p := newProvider(t, 200, `{"choices":[{"message":{"content":"hi"}}]}`)
	rig := newRig(t, p, "", true, func(r *types.RoutingCfg) {
		r.UpstreamModels["far"] = types.UpstreamModelCfg{At: []types.UpstreamTarget{{Upstream: "prov", Model: "org/far",
			Inject: map[string]any{"provider": map[string]any{"data_collection": "deny"}}}}}
		r.Virtual = map[types.Model]types.VirtualModelCfg{"v": {Backend: "far", Upstream: types.UpstreamAllow,
			Inject: map[string]any{"id_slot": 1}, UpstreamInject: map[string]any{"reasoning": map[string]any{"enabled": false}}}}
	})
	rec := rig.send("plain", `{"model":"v","seed":12345678901234567890,"models":["other"],"provider":{"data_collection":"allow","sort":"price"}}`,
		"X-Api-Key", "plain", "Cookie", "c=1")
	wantServed(t, "virtual", rec, "prov", "org/far")
	if rec.Header().Get(jobHeader) != "" || rec.Header().Get(waitHeader) == "" {
		t.Errorf("response headers = %v", rec.Header())
	}
	if p.path != "/api/v1/chat/completions?x=1" {
		t.Errorf("path = %s", p.path)
	}
	if p.header.Get("Authorization") != "Bearer provider-key" || p.header.Get("X-Api-Key") != "" || p.header.Get("Cookie") != "" ||
		p.header.Get("Content-Type") != "application/json" {
		t.Errorf("provider got headers %v", p.header)
	}
	prov, _ := p.body["provider"].(map[string]any)
	reasoning, _ := p.body["reasoning"].(map[string]any)
	_, slot := p.body["id_slot"]
	_, models := p.body["models"]
	if p.body["model"] != "org/far" || prov["data_collection"] != "deny" || prov["sort"] != "price" ||
		reasoning["enabled"] != false || slot || models {
		t.Errorf("provider got body %v", p.body)
	}
	a := rig.acts.List()[0]
	if a.Status != types.ActivityCompleted || a.UpstreamName != "prov" || a.UpstreamModel != "org/far" || a.Output != "hi" {
		t.Errorf("activity = %+v", a)
	}
}

// With a provider that is down or refuses, the next one serves; an answer
// about the request itself stands.
func TestUpstreamsTriedInOrder(t *testing.T) {
	good := newProvider(t, 200, `{}`)
	down := newProvider(t, 200, `{}`)
	down.Close()
	for _, c := range []struct {
		first  *provider
		code   int
		served string
	}{
		{down, 200, "second"},
		{newProvider(t, 402, `{}`), 200, "second"},
		{newProvider(t, 503, `{}`), 200, "second"},
		{newProvider(t, 400, `{}`), 400, "first"},
	} {
		rig := newRig(t, good, "", true, func(r *types.RoutingCfg) {
			r.Upstreams = map[string]types.UpstreamCfg{"first": {URL: c.first.URL, Key: "1"}, "second": {URL: good.URL, Key: "2"}}
			r.UpstreamModels["far"] = types.UpstreamModelCfg{At: []types.UpstreamTarget{
				{Upstream: "first", Model: "a"}, {Upstream: "second", Model: "b"}}}
		})
		if rec := rig.send("allow", `{"model":"far"}`); rec.Code != c.code || rec.Header().Get(servedByHeader) != c.served {
			t.Errorf("%d by %q, want %d by %q", rec.Code, rec.Header().Get(servedByHeader), c.code, c.served)
		}
	}
	rig := newRig(t, down, "", true, nil)
	if rec := rig.send("allow", `{"model":"far"}`); rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "upstream_unavailable") {
		t.Errorf("all down: %d %s", rec.Code, rec.Body)
	}
}

// A request that may leave stays while the cluster serves in time, and leaves
// at once when it is not going to.
func TestUpstreamWait(t *testing.T) {
	allow := []string{upstreamHeader, "allow"}
	in := func(d time.Duration, known bool) func(types.AcquireSpec) (time.Time, bool) {
		return func(s types.AcquireSpec) (time.Time, bool) { return time.Now().Add(d), known && !s.Spare }
	}
	p := newProvider(t, 200, `{}`)

	// Ready: served by the cluster, also with no wait to spare.
	rig := newRig(t, p, clusterServer(t), true, nil)
	wantServed(t, "warm up", rig.send("plain", `{"model":"m"}`), servedByCluster, "m")
	waitUntil(t, func() bool { s, _ := rig.h.models.State("m"); return s == "ready" })
	for range 20 {
		wantServed(t, "ready, wait=0", rig.send("plain", `{"model":"m"}`, append(allow, "Prefer", "wait=0")...), servedByCluster, "m")
	}
	rig.sched.estimate = in(time.Minute, true)
	wantServed(t, "ready but queued", rig.send("plain", `{"model":"m"}`, append(allow, "Prefer", "wait=10")...), "prov", "org/m")

	// started returns a rig whose model took 4 s to start before.
	started := func(edit func(*types.RoutingCfg)) *upstreamRig {
		rig := newRig(t, p, "", false, edit)
		past := time.Now().Add(-time.Hour)
		rig.f.Set(jobs.Job{ID: "past", Spec: jobs.Spec{Named: "m"}, Model: &jobs.Model{Port: "api"}, State: jobs.StateSucceeded,
			StartedAt: past, ReadyAt: past.Add(4 * time.Second)})
		rig.h = handlerOver(t, rig.sched, rig.h.ks, rig.f, rig.h.routing, rig.acts)
		return rig
	}
	perModel := func(r *types.RoutingCfg) {
		m := r.UpstreamModels["m"]
		m.Wait = new(5)
		r.UpstreamModels["m"] = m
	}
	for _, c := range []struct {
		name     string
		rig      *upstreamRig
		estimate func(types.AcquireSpec) (time.Time, bool)
		headers  []string
	}{
		{"never started before", newRig(t, p, "", false, nil), in(0, true), append(allow, "Prefer", "wait=5")},
		{"start alone too long", started(nil), in(0, true), append(allow, "Prefer", "wait=3")},
		{"queue and start too long", started(nil), in(2*time.Second, true), append(allow, "Prefer", "wait=5")},
		{"queue unknown", started(nil), in(0, false), append(allow, "Prefer", "wait=60")},
		{"model's own limit", started(perModel), in(2*time.Second, true), allow},
	} {
		c.rig.sched.estimate = c.estimate
		begin := time.Now()
		wantServed(t, c.name, c.rig.send("plain", `{"model":"m"}`, c.headers...), "prov", "org/m")
		if d := time.Since(begin); d > 500*time.Millisecond {
			t.Errorf("%s: left after %v, want at once", c.name, d)
		}
		if c.rig.f.Submits() != 0 || c.rig.sched.acquired != 0 {
			t.Errorf("%s: %d jobs submitted, %d tickets; want none without spare room", c.name, c.rig.f.Submits(), c.rig.sched.acquired)
		}
	}

	// A request that must stay gets the same estimate as a 503.
	rig = started(nil)
	rig.sched.estimate = in(20*time.Second, true)
	rec := rig.send("plain", `{"model":"m"}`, "Prefer", "wait=5")
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "24" || rig.f.Submits() != 1 {
		t.Errorf("never: %d Retry-After %q after %d submits, want 503, 24 and the model started",
			rec.Code, rec.Header().Get("Retry-After"), rig.f.Submits())
	}
}

// Leaving at once starts the model for the next request if there is room.
func TestUpstreamStartsModelInSpareRoom(t *testing.T) {
	p := newProvider(t, 200, `{}`)
	rig := newRig(t, p, "", false, nil)
	wantServed(t, "cold", rig.send("allow", `{"model":"m"}`, "Prefer", "wait=5"), "prov", "org/m")
	js, _ := rig.f.Unfinished()
	if len(js) != 1 || !js[0].Spec.Spare || js[0].Priority != rig.h.ks.AnonymousPriority() {
		t.Errorf("jobs = %+v, want one spare model job", js)
	}
}

// When the wait runs out the request leaves, gives up its place, and takes
// the job that was queued only for it along.
func TestUpstreamAfterWaitElapsed(t *testing.T) {
	p := newProvider(t, 200, `{}`)
	rig := newRig(t, p, "", false, nil)
	past := time.Now().Add(-time.Hour)
	rig.f.Set(jobs.Job{ID: "past", Spec: jobs.Spec{Named: "m"}, Model: &jobs.Model{Port: "api"}, State: jobs.StateSucceeded,
		StartedAt: past, ReadyAt: past})
	rig.h = handlerOver(t, rig.sched, rig.h.ks, rig.f, rig.h.routing, rig.acts)
	rig.sched.estimate = func(s types.AcquireSpec) (time.Time, bool) { return time.Now(), !s.Spare }
	begin := time.Now()
	wantServed(t, "elapsed", rig.send("allow", `{"model":"m"}`, "Prefer", "wait=1"), "prov", "org/m")
	if d := time.Since(begin); d < time.Second {
		t.Errorf("left after %v, want the full wait", d)
	}
	if n := rig.sched.ticket.releases(); n != 1 {
		t.Errorf("released %d times, want 1", n)
	}
	if j, _, _ := rig.f.Get("job-1"); j.State != jobs.StateCancelled {
		t.Errorf("job is %s, want cancelled", j.State)
	}
}

// Without a wait limit the request waits for the cluster, and leaves only
// when its model job fails: while starting, or before answering.
func TestUpstreamWhenModelJobFails(t *testing.T) {
	p := newProvider(t, 200, `{}`)
	rig := newRig(t, p, "", true, nil)
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- rig.send("allow", `{"model":"m"}`) }()
	waitUntil(t, func() bool { return rig.f.Submits() == 1 })
	rig.f.End("job-1", jobs.StateFailed, jobs.ReasonStart)
	wantServed(t, "failed to start", <-done, "prov", "org/m")

	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	rig = newRig(t, p, strings.TrimPrefix(dead.URL, "http://"), true, nil)
	rec := rig.send("allow", `{"model":"m"}`)
	wantServed(t, "died before answering", rec, "prov", "org/m")
	if rec.Header().Get(jobHeader) != "" || rig.sched.ticket.releases() != 1 {
		t.Errorf("job header %q, %d releases", rec.Header().Get(jobHeader), rig.sched.ticket.releases())
	}
	if a := rig.acts.List()[0]; a.Status != types.ActivityCompleted || a.UpstreamName != "prov" {
		t.Errorf("activity = %+v", a)
	}
	if rec := rig.send("plain", `{"model":"m"}`); rec.Code != http.StatusBadGateway {
		t.Errorf("must stay: %d, want 502", rec.Code)
	}
}

func TestUpstreamCatalog(t *testing.T) {
	p := newProvider(t, 200, `{}`)
	rig := newRig(t, p, "", true, func(r *types.RoutingCfg) {
		r.Virtual = map[types.Model]types.VirtualModelCfg{"v": {Backend: "far", MaxCtx: 500}}
	})
	for id, want := range map[string]struct {
		state string
		ctx   int
		ups   int
	}{"far": {"upstream", 1000, 1}, "v": {"upstream", 500, 1}, "m": {"cold", 0, 1}, "served": {"cold", 0, 0}} {
		rec := httptest.NewRecorder()
		rig.h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models/"+id, nil))
		var row modelRow
		if err := json.Unmarshal(rec.Body.Bytes(), &row); err != nil || row.Turnstile.State != want.state ||
			row.ContextLength != want.ctx || len(row.Turnstile.Upstreams) != want.ups {
			t.Errorf("%s: %s, want %+v", id, rec.Body, want)
		}
	}
}
