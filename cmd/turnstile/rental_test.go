package main

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/rental"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// marketplace rents "machines" that are agents in this process.
type marketplace struct {
	t        *testing.T
	mu       sync.Mutex
	machines map[string]rental.Machine
	stop     map[string]context.CancelFunc
	rented   int
	wg       sync.WaitGroup
}

func (m *marketplace) Offers(context.Context, rental.Want) ([]rental.Offer, error) {
	return []rental.Offer{{ID: "offer", PricePerHour: 0.1}}, nil
}

func (m *marketplace) Charges(context.Context, time.Time) (map[string]float64, error) {
	return nil, nil
}

func (m *marketplace) Create(_ context.Context, l rental.Launch) (string, error) {
	invite, err := tunnel.ParseInvite(l.Env[inviteEnv])
	if err != nil {
		return "", err
	}
	r := newRental(m.t, invite)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rented++
	id := fmt.Sprint(m.rented)
	m.machines[id] = rental.Machine{ID: id, Label: l.Label}
	ctx, cancel := context.WithCancel(context.Background())
	m.stop[id] = cancel
	m.wg.Go(func() {
		_, stopped := r.run(ctx)
		<-stopped
	})
	return id, nil
}

func (m *marketplace) List(context.Context) (out []rental.Machine, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, machine := range m.machines {
		out = append(out, machine)
	}
	return out, nil
}

func (m *marketplace) Destroy(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.machines, id)
	if stop := m.stop[id]; stop != nil {
		stop()
	}
	return nil
}

func (m *marketplace) count() (left, rented int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.machines), m.rented
}

// A rented_only job from order to destroyed machine, with a controller restart
// while it runs.
func TestRentedOnlyJob(t *testing.T) {
	dir := t.TempDir()
	reg, err := nodes.Open(filepath.Join(dir, "nodes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	h := nodes.NewHandler(reg, nil, 3*time.Second, quiet)
	serverKey, port := irohKey(t), freePort(t)
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port)
	srv, err := tunnel.Listen(tunnel.ServerConfig{
		Key: serverKey, Port: port, Advertise: []netip.AddrPort{addr}, Handler: h.Guard(h), Node: h.NodeOfKey, Join: h.Join, Log: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	market := &marketplace{t: t, machines: map[string]rental.Machine{}, stop: map[string]context.CancelFunc{}}
	defer func() {
		for id := range market.stop {
			market.Destroy(context.Background(), id)
		}
		market.wg.Wait()
		h.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()

	store, err := jobs.OpenSQLite(filepath.Join(dir, "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	plans, err := rental.OpenStore(filepath.Join(dir, rentalsDB))
	if err != nil {
		t.Fatal(err)
	}
	defer plans.Close()
	sched := queue.New(types.SchedulerConfig{}, quiet)
	defer sched.Shutdown(context.Background())
	nodesFor := rentedNodes{reg: reg, h: h, invite: tunnel.Address{ID: serverKey.ID(), IPs: []netip.AddrPort{addr}}}

	// controller starts what a controller restart starts again.
	controller := func() (mgr *jobs.Manager, stop func()) {
		keeper := rental.NewKeeper(market, nodesFor, plans, rental.Config{
			Controller: "me", Keys: []string{"alice"}, MaxPricePerHour: 1, MaxCostPerJob: 1, MaxTotalCost: 1, MaxLife: time.Hour,
			StartTimeout: time.Minute, LostAfter: time.Minute, MaxMachines: 1,
		}, quiet)
		mgr = jobs.NewManager(store, sched, node.CLI{Bin: "false"}, jobs.Config{DataDir: dir, Nodes: h, Rent: keeper}, quiet)
		if err := mgr.Recover(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			keeper.Run(ctx, func(id string) (bool, error) {
				j, ok, err := mgr.Get(id)
				return ok && !j.State.Terminal(), err
			})
		}()
		return mgr, func() { mgr.Shutdown(); cancel(); <-done }
	}
	eventually := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(30 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	mgr, stop := controller()
	jobPort := freePort(t)
	j, _, err := mgr.Submit(types.KeyInfo{Name: "alice"}, jobs.Spec{
		Kind: jobs.KindService, Placement: jobs.PlacementRentedOnly, MaxCostUSD: 1, Image: "docker.io/x/y",
		Command: []string{os.Args[0], "-test.run=^TestRentedJob$"},
		Env:     map[string]string{"RENTED_JOB_ADDR": fmt.Sprintf("127.0.0.1:%d", jobPort)},
		Ports:   []jobs.Port{{Name: "api", Container: int(jobPort)}}, Time: jobs.TimeLimits{MaxS: 600},
	})
	if err != nil {
		t.Fatal(err)
	}
	get := func() jobs.Job {
		got, _, err := mgr.Get(j.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.State.Terminal() && got.State != jobs.StateCancelled {
			t.Fatalf("job %s: %s", got.State, got.Reason)
		}
		return got
	}
	eventually("the job to serve", func() bool { return len(get().Endpoints) > 0 })

	stop()
	mgr, stop = controller()
	defer stop()
	eventually("the job to serve again", func() bool { return len(get().Endpoints) > 0 })
	if left, rented := market.count(); left != 1 || rented != 1 {
		t.Errorf("after the restart: %d machines, %d rented", left, rented)
	}
	if err := mgr.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	eventually("the machine to be destroyed", func() bool {
		left, _ := market.count()
		return get().State == jobs.StateCancelled && left == 0
	})
	if names, err := reg.Rented(); err != nil || len(names) != 0 {
		t.Errorf("rented nodes left: %v, %v", names, err)
	}
}
