package rental

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// fake is the provider and the cluster of a Keeper's tests.
type fake struct {
	t        *testing.T
	store    *Store
	offers   []Offer
	want     Want
	machines map[string]Machine
	nodes    map[string]bool // name → online
	creates  []Launch
	// create, destroy and list, when set, are what those calls return.
	create, destroy, list error
	// silent: a failing Create rents nothing.
	silent bool
	next   int
	billed map[string]float64
}

func (f *fake) Offers(_ context.Context, w Want) ([]Offer, error) {
	f.want = w
	return f.offers, nil
}

func (f *fake) Create(_ context.Context, l Launch) (string, error) {
	job := strings.TrimPrefix(l.Label, "turnstile-me-")
	if _, ok, _ := f.store.Get(job); !ok {
		f.t.Errorf("asked to rent for %s before its plan was saved", job)
	}
	f.creates = append(f.creates, l)
	if f.create != nil && (f.silent || errors.Is(f.create, ErrRefused)) {
		return "", f.create
	}
	f.next++
	id := fmt.Sprint(f.next)
	f.machines[id] = Machine{ID: id, Label: l.Label}
	if f.create != nil {
		return "", f.create
	}
	return id, nil
}

func (f *fake) List(context.Context) ([]Machine, error) {
	return slices.Collect(maps.Values(f.machines)), f.list
}

func (f *fake) Charges(context.Context, time.Time) (map[string]float64, error) {
	return f.billed, nil
}

func (f *fake) Destroy(_ context.Context, id string) error {
	if f.destroy == nil {
		delete(f.machines, id)
	}
	return f.destroy
}

func (f *fake) Add(node, _ string, _ time.Time) (string, error) {
	f.nodes[node] = false
	return "invite-" + node, nil
}
func (f *fake) Online(node string) bool { return f.nodes[node] }
func (f *fake) Remove(node string) error {
	delete(f.nodes, node)
	return nil
}
func (f *fake) Rented() ([]string, error) { return slices.Collect(maps.Keys(f.nodes)), nil }

type rig struct {
	*fake
	k     *Keeper
	clock time.Time
	ended map[string]bool // jobs that are over
}

func newRig(t *testing.T) *rig {
	t.Helper()
	s, err := OpenStore(filepath.Join(t.TempDir(), "rentals.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	r := &rig{
		fake: &fake{t: t, store: s, machines: map[string]Machine{}, nodes: map[string]bool{},
			offers: []Offer{{ID: "a", PricePerHour: 0.1}, {ID: "b", PricePerHour: 0.2}}},
		clock: time.Now(), ended: map[string]bool{},
	}
	r.restart()
	return r
}

// restart is the controller coming back: a Keeper with only the stored plans.
func (r *rig) restart() {
	r.k = NewKeeper(r.fake, r.fake, r.store, Config{
		Controller: "me", MaxPricePerHour: 0.5, MaxCostPerJob: 1, MaxTotalCost: 2, MaxLife: time.Hour, StartTimeout: 10 * time.Minute,
		LostAfter: time.Minute, DiskGB: 16, MaxMachines: 1,
	}, slog.New(slog.DiscardHandler))
	r.k.now = func() time.Time { return r.clock }
}

func order(job string) Order {
	return Order{Job: job, Image: "img", MaxCostUSD: 1, MaxRun: 5 * time.Minute, Progress: func(string) {}}
}

func (r *rig) step(job string) (node string, wait bool, err error) {
	return r.k.step(context.Background(), order(job), func(string) {})
}

func (r *rig) reconcile() {
	r.t.Helper()
	if err := r.k.Reconcile(context.Background(), func(job string) (bool, error) { return !r.ended[job], nil }); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) plans() []Plan {
	r.t.Helper()
	p, err := r.store.All()
	if err != nil {
		r.t.Fatal(err)
	}
	return p
}

// rented rents a machine for job and brings its node online.
func (r *rig) rented(job string) {
	r.t.Helper()
	if _, wait, err := r.step(job); !wait || err != nil {
		r.t.Fatalf("first step: wait %v, %v", wait, err)
	}
	r.nodes["rented-"+job] = true
	if node, wait, err := r.step(job); node != "rented-"+job || wait || err != nil {
		r.t.Fatalf("second step: %q, wait %v, %v", node, wait, err)
	}
}

func TestRentAndRelease(t *testing.T) {
	r := newRig(t)
	r.rented("j1")
	l := r.creates[0]
	if l.Offer != "a" || l.Label != "turnstile-me-j1" || l.Env["TURNSTILE_INVITE"] != "invite-rented-j1" || l.DiskGB != 16 ||
		!slices.Equal(l.Args, []string{"node", "rented", "--max-life", "20m0s", "--lost-after", "1m0s"}) {
		t.Errorf("launch = %+v", l)
	}
	// The job's money must last the machine's 20 minutes.
	if r.want.MaxPricePerHour != 0.5 {
		t.Errorf("price bound = %v", r.want.MaxPricePerHour)
	}
	if _, wait, err := r.step("j2"); !wait || err != nil || len(r.creates) != 1 {
		t.Errorf("second machine: wait %v, %v, %d rented", wait, err, len(r.creates))
	}
	r.reconcile()
	if len(r.machines) != 1 {
		t.Fatal("destroyed a wanted machine")
	}
	r.k.Release("j1", "done")
	r.reconcile()
	if len(r.machines) != 0 || len(r.nodes) != 0 {
		t.Errorf("machines %v, nodes %v", r.machines, r.nodes)
	}
	r.reconcile()
	if p := r.plans(); len(p) != 0 {
		t.Errorf("plans = %+v", p)
	}
}

func TestPriceBound(t *testing.T) {
	r := newRig(t)
	o := order("j")
	o.MaxCostUSD = 0.05 // 20 minutes: $0.15/h
	if err := r.k.rent(context.Background(), o, func(string) {}); err != nil {
		t.Fatal(err)
	}
	if got := r.want.MaxPricePerHour; got < 0.149 || got > 0.151 {
		t.Errorf("price bound = %v", got)
	}
	r = newRig(t)
	o.MaxCostUSD = 0.01
	if err := r.k.rent(context.Background(), o, func(string) {}); err == nil || len(r.creates) != 0 || len(r.plans()) != 0 {
		t.Errorf("too dear: %v, %d rented", err, len(r.creates))
	}
}

func TestRefusedOffer(t *testing.T) {
	r := newRig(t)
	r.fake.create = fmt.Errorf("%w: gone", ErrRefused)
	if _, _, err := r.step("j"); !errors.Is(err, ErrRefused) {
		t.Errorf("err = %v", err)
	}
	if len(r.creates) != 2 || len(r.plans()) != 0 || len(r.nodes) != 0 {
		t.Errorf("tries %d, plans %v, nodes %v", len(r.creates), r.plans(), r.nodes)
	}
}

func TestReconcileAfterCrash(t *testing.T) {
	r := newRig(t)
	// The answer to the order is lost, and the controller stops.
	r.fake.create = errors.New("connection reset")
	if _, _, err := r.step("j"); err == nil {
		t.Fatal("no error")
	}
	r.restart()
	r.machines["orphan"] = Machine{ID: "orphan", Label: "turnstile-me-unknown"}
	r.machines["foreign"] = Machine{ID: "foreign", Label: "turnstile-other-j"}
	r.machines["manual"] = Machine{ID: "manual"}
	r.nodes["rented-unknown"] = false
	r.reconcile()
	if p := r.plans(); len(p) != 1 || p[0].Instance != "1" {
		t.Errorf("plan not taken back: %+v", p)
	}
	if got := slices.Sorted(maps.Keys(r.machines)); !slices.Equal(got, []string{"1", "foreign", "manual"}) {
		t.Errorf("machines = %v", got)
	}
	if len(r.nodes) != 1 {
		t.Errorf("nodes = %v", r.nodes)
	}
	// The job turns out to be over.
	r.ended["j"] = true
	r.reconcile()
	r.reconcile()
	if len(r.machines) != 2 || len(r.plans()) != 0 {
		t.Errorf("machines %v, plans %v", r.machines, r.plans())
	}
}

func TestOrderNeverCarriedOut(t *testing.T) {
	r := newRig(t)
	r.fake.create, r.silent = errors.New("timeout"), true
	r.step("j")
	r.reconcile()
	if p := r.plans(); len(p) != 1 || p[0].Released {
		t.Fatalf("given up before the machine could be listed: %+v", p)
	}
	r.clock = r.clock.Add(appearIn + time.Second)
	r.reconcile()
	if p := r.plans(); len(p) != 0 || len(r.nodes) != 0 {
		t.Errorf("plans %v, nodes %v", p, r.nodes)
	}
}

func TestStoppedGoneAndExpired(t *testing.T) {
	for name, end := range map[string]func(*rig){
		"stopped": func(r *rig) {
			m := r.machines["1"]
			m.Stopped, m.Message = true, "OOM"
			r.machines["1"] = m
		},
		"is gone": func(r *rig) {
			delete(r.machines, "1")
			r.clock = r.clock.Add(appearIn + time.Second)
		},
		"time is up": func(r *rig) { r.clock = r.clock.Add(21 * time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.rented("j")
			end(r)
			r.reconcile()
			if why := r.k.Why("j"); why != "" && !strings.Contains(why, name) {
				t.Errorf("why = %q", why)
			}
			r.reconcile()
			if len(r.machines) != 0 || len(r.nodes) != 0 || len(r.plans()) != 0 {
				t.Errorf("machines %v, nodes %v, plans %v", r.machines, r.nodes, r.plans())
			}
		})
	}
}

func TestStartTimeout(t *testing.T) {
	r := newRig(t)
	r.step("j")
	r.clock = r.clock.Add(11 * time.Minute)
	if _, _, err := r.step("j"); err == nil || !strings.Contains(err.Error(), "did not report") {
		t.Errorf("err = %v", err)
	}
}

func TestDestroyFailureBlocksRenting(t *testing.T) {
	for _, orphan := range []bool{false, true} {
		r := newRig(t)
		r.k.cfg.MaxMachines = 2
		r.fake.destroy = errors.New("500")
		if orphan {
			r.machines["1"] = Machine{ID: "1", Label: "turnstile-me-lost"}
			r.next = 1
		} else {
			r.rented("j1")
			r.k.Release("j1", "done")
		}
		r.reconcile()
		rented := len(r.creates)
		if _, wait, err := r.step("j2"); !wait || err != nil || len(r.creates) != rented {
			t.Errorf("orphan %v: rented although a machine cannot be destroyed (wait %v, %v)", orphan, wait, err)
		}
		r.fake.destroy = nil
		r.reconcile() // tried again
		r.reconcile()
		if len(r.machines) != 0 {
			t.Errorf("orphan %v: machines = %v", orphan, r.machines)
		}
		if _, _, err := r.step("j2"); err != nil || len(r.creates) != rented+1 {
			t.Errorf("orphan %v: still blocked: %v", orphan, err)
		}
	}
}

func TestFailedListChangesNothing(t *testing.T) {
	r := newRig(t)
	r.rented("j")
	r.clock = r.clock.Add(time.Hour)
	r.fake.list = errors.New("unreachable")
	if err := r.k.Reconcile(context.Background(), func(string) (bool, error) { return false, nil }); err == nil {
		t.Error("no error")
	}
	if len(r.plans()) != 1 || r.plans()[0].Released {
		t.Errorf("plans = %+v", r.plans())
	}
}

// spent is what rentals count against the limits: of job, and in all.
func (r *rig) spent(job string, ofJob, total float64) {
	r.t.Helper()
	j, all, err := r.store.Spent(job)
	if err != nil {
		r.t.Fatal(err)
	}
	if math.Abs(j-ofJob) > 1e-6 || math.Abs(all-total) > 1e-6 {
		r.t.Errorf("spent = %v of %s, %v in all; want %v and %v", j, job, all, ofJob, total)
	}
}

// A rental counts its worst case while the machine may exist, then the time it
// existed and the traffic reserved, then the bill.
func TestSpendSettles(t *testing.T) {
	r := newRig(t)
	// 20 minutes at $0.3/h and 16 GB at $0.01.
	r.offers = []Offer{{ID: "a", PricePerHour: 0.3, TrafficPerGB: 0.01}}
	r.rented("j")
	r.spent("j", 0.26, 0.26)
	r.clock = r.clock.Add(10 * time.Minute)
	r.k.Release("j", "done")
	r.reconcile() // destroys
	r.reconcile() // sees it gone
	r.spent("j", 0.21, 0.21)
	r.billed = map[string]float64{"1": 0.04}
	r.reconcile()
	r.spent("j", 0.21, 0.21) // too early to trust the bill
	r.clock = r.clock.Add(settleAfter)
	r.reconcile()
	r.spent("j", 0.04, 0.04)
}

func TestSpendWithoutBill(t *testing.T) {
	r := newRig(t)
	r.rented("j")
	r.k.Release("j", "done")
	r.reconcile()
	r.reconcile()
	_, estimate, _ := r.store.Spent("j")
	r.clock = r.clock.Add(giveUpAfter)
	r.reconcile()
	r.spent("j", estimate, estimate)
	if due, err := r.store.Unsettled(r.clock); err != nil || len(due) != 0 {
		t.Errorf("still waiting for %v, %v", due, err)
	}
}

func TestSpendingLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		job, total float64
		offer      Offer
		want       string // "" = rented
	}{
		"fits":                   {1, 2, Offer{PricePerHour: 0.3, TrafficPerGB: 0.05}, ""},
		"traffic over the job":   {1, 2, Offer{PricePerHour: 0.3, TrafficPerGB: 0.06}, "the job's limit"},
		"server's limit per job": {0.05, 2, Offer{PricePerHour: 0.3}, "the job's limit"},
		"total":                  {1, 0.05, Offer{PricePerHour: 0.3}, "total limit"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.k.cfg.MaxCostPerJob, r.k.cfg.MaxTotalCost = tc.job, tc.total
			tc.offer.ID = "a"
			r.offers = []Offer{tc.offer}
			_, _, err := r.step("j")
			if tc.want == "" {
				if err != nil || len(r.creates) != 1 {
					t.Errorf("not rented: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || len(r.creates) != 0 || len(r.plans()) != 0 {
				t.Errorf("err = %v, %d rented", err, len(r.creates))
			}
			r.spent("j", 0, 0)
		})
	}
}

// What one machine holds and has cost is not there for the next, and a
// restart forgets nothing.
func TestSpentAddsUp(t *testing.T) {
	r := newRig(t)
	r.k.cfg.MaxTotalCost, r.k.cfg.MaxMachines = 0.15, 2
	r.offers = []Offer{{ID: "a", PricePerHour: 0.3}} // $0.10 at most
	r.rented("j1")
	r.restart()
	r.k.cfg.MaxTotalCost, r.k.cfg.MaxMachines = 0.15, 2
	if _, _, err := r.step("j2"); err == nil || !strings.Contains(err.Error(), "total limit") {
		t.Errorf("err = %v", err)
	}
	// Neither a refused order nor one that came to nothing costs anything.
	r.k.cfg.MaxTotalCost = 2
	r.fake.create = fmt.Errorf("%w: gone", ErrRefused)
	r.step("j3")
	r.spent("j3", 0, 0.1)
	r.fake.create, r.silent = errors.New("timeout"), true
	r.step("j4")
	r.k.Release("j4", "failed")
	r.clock = r.clock.Add(appearIn + time.Second)
	r.reconcile()
	r.spent("j4", 0, 0.1)
}
