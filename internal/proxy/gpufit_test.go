package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// It still goes upstream when it may.
func TestNoCompatibleGPUGoesUpstream(t *testing.T) {
	p := newProvider(t, 200, `{}`)
	rig := newRig(t, p, "", true, nil)
	rig.f.SubmitErr = fmt.Errorf("%w: needs more", jobs.ErrNoCompatibleGPU)
	wantServed(t, "allowed", rig.send("allow", `{"model":"m"}`), "prov", "org/m")
	if rec := rig.send("plain", `{"model":"m"}`); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("not allowed: %d %s", rec.Code, rec.Body)
	}
}

// A model that no GPU can run is refused with the reason, whether that is
// known when its job is submitted or found out while the job waits.
func TestProxyNoCompatibleGPU(t *testing.T) {
	for _, atSubmit := range []bool{true, false} {
		sched := &fakeScheduler{ticket: newFakeTicket(false)}
		h, f := newHandler(t, sched, nil, nil, nil, types.RoutingCfg{}, nil)
		if atSubmit {
			f.SubmitErr = fmt.Errorf("%w: needs more", jobs.ErrNoCompatibleGPU)
		}
		rec := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`)))
		}()
		waitUntil(t, func() bool { return f.Submits() == 1 })
		if !atSubmit {
			f.End("job-1", jobs.StateFailed, jobs.ReasonNoCompatibleGPU)
		}
		<-done
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"no_compatible_gpu"`) || f.Submits() != 1 {
			t.Errorf("at submit %v: %d %s after %d submits, want one 503", atSubmit, rec.Code, rec.Body, f.Submits())
		}
	}
}
