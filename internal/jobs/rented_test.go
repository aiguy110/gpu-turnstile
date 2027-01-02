package jobs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/hf"
	"github.com/aiguy110/gpu-turnstile/internal/rental"
)

// noMachines is a renter for alice that never gets a machine, or fails with err.
type noMachines struct {
	err      error
	mu       sync.Mutex
	released []string
	asked    atomic.Bool
	order    rental.Order
}

func (r *noMachines) Allowed(name string) bool { return name == "alice" }
func (r *noMachines) MaxCost() float64         { return 2 }
func (r *noMachines) MaxRun() time.Duration    { return time.Hour }
func (r *noMachines) Why(string) string        { return "" }

func (r *noMachines) Machine(ctx context.Context, o rental.Order) (string, error) {
	o.Progress("looking")
	r.mu.Lock()
	r.order = o
	r.mu.Unlock()
	r.asked.Store(true)
	if r.err != nil {
		return "", r.err
	}
	<-ctx.Done()
	return "", ctx.Err()
}

func (r *noMachines) Release(job, _ string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = append(r.released, job)
}

const rentedJob = `{"kind":"service","placement":"rented_only","max_cost_usd":1,"image":"docker.io/x/y",
	"command":["serve"],"ports":[{"name":"api","container":80}],"time":{"max_s":600}}`

func TestRentedSubmit(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) { cfg.Rent = &noMachines{} })
	for _, tc := range []struct {
		key, from, to, want string
		status              int
	}{
		{bobKey, "", "", "may not rent", http.StatusForbidden},
		{aliceKey, `"kind":"service",`, ``, "kind: service", http.StatusBadRequest},
		{aliceKey, `"max_cost_usd":1,`, ``, "max_cost_usd", http.StatusBadRequest},
		{aliceKey, `"command":["serve"],`, ``, "command", http.StatusBadRequest},
		{aliceKey, `docker.io/x/y`, `localhost/y`, "can pull", http.StatusBadRequest},
		{aliceKey, `600`, `7200`, "at most 3600", http.StatusBadRequest},
		{aliceKey, `"max_cost_usd":1,`, `"max_cost_usd":3,`, "at most 2.00", http.StatusBadRequest},
	} {
		body := strings.Replace(rentedJob, tc.from, tc.to, 1)
		resp, b := c.do("POST", "/jobs", tc.key, body)
		if resp.StatusCode != tc.status || !strings.Contains(string(b), tc.want) {
			t.Errorf("%s → %s: %s %s", tc.from, tc.to, resp.Status, b)
		}
	}
}

func TestRentedNeedsRenter(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	if resp, b := h.do("POST", "/jobs", aliceKey, rentedJob); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("%s %s", resp.Status, b)
	}
}

func TestRentedCancelAndFailure(t *testing.T) {
	r := &noMachines{}
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) { cfg.Rent = r })
	j := c.submit(aliceKey, rentedJob)
	c.eventually("the renter to be asked", r.asked.Load)
	c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	c.waitState(j.ID, StateCancelled)

	r.err = errors.New("nothing to rent")
	f := c.submit(aliceKey, rentedJob)
	if got := c.waitState(f.ID, StateFailed); !strings.Contains(got.Reason, "nothing to rent") {
		t.Errorf("reason = %q", got.Reason)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.released) != 2 {
		t.Errorf("released = %v", r.released)
	}
}

func TestRentedHFInputs(t *testing.T) {
	sum := strings.Repeat("ab", 32)
	site := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/o/m/resolve/main/w.gguf":
			w.Header().Set("X-Repo-Commit", "c1")
			w.Header().Set("X-Linked-Etag", `"`+sum+`"`)
			w.Header().Set("X-Linked-Size", "21474836480") // 20 GiB
			http.Redirect(w, r, "https://cdn.invalid/signed", http.StatusFound)
		case "/o/m/resolve/main/config.json", "/o/m/resolve/c1/config.json":
			w.Header().Set("X-Repo-Commit", "c1")
			w.Write([]byte("{}"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer site.Close()
	r := &noMachines{}
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) {
		cfg.Rent = r
		cfg.HF = &hf.Client{Base: site.URL}
		cfg.PinImage = func(_ context.Context, image string) (string, error) {
			if strings.Contains(image, "private") {
				return "", errors.New("needs a login")
			}
			return image + "@sha256:1", nil
		}
	})
	body := strings.Replace(rentedJob, `"max_cost_usd":1,`, `"max_cost_usd":1,"inputs":[
		{"src":"hf:o/m/w.gguf","container":"/m/w.gguf","digest":"sha256:forged","linked":false},
		{"src":"hf:o/m/config.json","container":"/m/config.json"}],`, 1)
	for _, tc := range []struct{ from, to, want string }{
		{"w.gguf", "none.gguf", "no such file"},
		{"docker.io/x/y", "docker.io/x/private", "needs a login"},
		{`"max_s":600`, `"max_s":3000`, "download the inputs"},
		{`"rented_only"`, `"local_only"`, "without placement rented_only"},
	} {
		resp, b := c.do("POST", "/jobs", aliceKey, strings.ReplaceAll(body, tc.from, tc.to))
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(b), tc.want) {
			t.Errorf("%s → %s: %s %s", tc.from, tc.to, resp.Status, b)
		}
	}
	if r.asked.Load() {
		t.Fatal("a machine was asked for a refused job")
	}
	j := c.submit(aliceKey, body)
	c.eventually("the renter to be asked", r.asked.Load)
	big, small := j.Spec.Inputs[0], j.Spec.Inputs[1]
	if big.Src != "hf:o/m@c1/w.gguf" || big.Digest != "sha256:"+sum || !big.Linked || big.Size != 20<<30 {
		t.Errorf("linked input: %+v", big)
	}
	if small.Linked || small.Size != 2 || small.Src != "hf:o/m@c1/config.json" {
		t.Errorf("small input: %+v", small)
	}
	if size, ok := c.blobs.Size(small.Digest); !ok || size != 2 {
		t.Errorf("small file is not a blob: %d %v", size, ok)
	}
	r.mu.Lock()
	order := r.order
	r.mu.Unlock()
	if order.Image != "docker.io/x/y@sha256:1" || order.InputGB != 20 || order.Download != 1024*time.Second {
		t.Errorf("order: %+v", order)
	}
	d := c.mgr.desiredJob(j).Inputs
	if d[0].Source != big.Src || d[0].Digest != big.Digest || d[0].Size != big.Size || d[1].Source != "" || d[1].Digest != small.Digest {
		t.Errorf("desired inputs: %+v", d)
	}
	c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	c.waitState(j.ID, StateCancelled)
}
