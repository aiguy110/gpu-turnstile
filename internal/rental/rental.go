// Package rental keeps the machines that the controller rents for single jobs
// (ROADMAP.md §6.1): what is to be rented is on disk before the provider is
// asked, every machine is labelled with its controller and job, and the Keeper
// compares what the provider lists with those plans until every machine that no
// job wants is destroyed.
package rental

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// Offer is a machine that can be rented.
type Offer struct {
	ID           string
	GPU          string
	VRAMMB       int
	PricePerHour float64 // with the disk that was asked for
	Location     string
	Driver       string  // NVIDIA driver version
	Compute      float64 // CUDA compute capability
	TrafficPerGB float64 // one GB in each direction
}

// Want is what an offered machine has to be.
type Want struct {
	VRAMMB, DiskGB  int
	MaxPricePerHour float64
	Countries       []string // ISO codes; empty = anywhere
}

// Launch is the container to start on an offered machine.
type Launch struct {
	Offer, Image, Label string
	DiskGB              int
	Env                 map[string]string
	Entrypoint          string
	Args                []string
}

// Machine is one the account has rented.
type Machine struct {
	ID, Label, Message string
	// Stopped: its container ended and does not start again, while the
	// machine stays rented.
	Stopped bool
}

// ErrRefused wraps the error of a request that the provider answered and did
// not carry out: nothing was rented.
var ErrRefused = errors.New("the provider refused")

// Provider rents out machines.
type Provider interface {
	// Offers lists machines to rent, the cheapest first.
	Offers(ctx context.Context, w Want) ([]Offer, error)
	// Create rents an offered machine and returns its ID. After an error that
	// is not ErrRefused, the machine may exist nevertheless.
	Create(ctx context.Context, l Launch) (id string, err error)
	// List returns every machine of the account, or an error: never a part.
	List(ctx context.Context) ([]Machine, error)
	// Destroy gives a machine back. A machine that does not exist is not an
	// error.
	Destroy(ctx context.Context, id string) error
	// Charges is what the provider has billed, by machine ID, on the days
	// from since's on. It may lag behind by hours.
	Charges(ctx context.Context, since time.Time) (map[string]float64, error)
}

// Nodes is where rented machines join the cluster.
type Nodes interface {
	// Add adds the node of a job's machine and returns an invite that is good
	// until expires.
	Add(node, job string, expires time.Time) (invite string, err error)
	// Online reports whether the node has reported lately.
	Online(node string) bool
	Remove(node string) error
	Rented() ([]string, error)
}

// Config bounds what is rented.
type Config struct {
	// Controller tells this controller's machines from others of the account;
	// it must not change over restarts.
	Controller      string
	Keys            []string // names of the API keys that may rent
	MaxPricePerHour float64
	MaxCostPerJob   float64 // US dollars
	MaxTotalCost    float64 // US dollars, over all jobs ever
	MaxLife         time.Duration
	StartTimeout    time.Duration // from the order until the node reports
	LostAfter       time.Duration // a machine's patience without the controller
	DiskGB          int
	Countries       []string
	MaxMachines     int
}

// margin is the time a machine's life has beyond its start and its job's
// max_s, to hand over the log and the outputs.
const margin = 5 * time.Minute

const (
	nodePrefix  = "rented-" // nodes.RentedPrefix
	labelPrefix = "turnstile-"
	offerTries  = 3
	callTimeout = 30 * time.Second
	// appearIn is how long a new machine may take to be listed.
	appearIn = 2 * time.Minute
	// settleAfter is how long after its machine is gone a charge is taken to
	// be complete. The provider is asked once an hour from then on, and after
	// giveUpAfter the estimate stands.
	settleAfter = 24 * time.Hour
	giveUpAfter = 7 * 24 * time.Hour
)

// Order is a job's wish for a machine.
type Order struct {
	Job, Image     string
	VRAMMB, DiskGB int
	MaxCostUSD     float64
	MaxRun         time.Duration
	// InputGB is the size of what the machine downloads for the job, beside
	// DiskGB, and Download the time it may take.
	InputGB  int
	Download time.Duration
	// Fits rejects offers the job cannot use; nil takes any.
	Fits func(Offer) bool
	// Progress is told what happens, in the caller's goroutine.
	Progress func(string)
}

// Keeper rents, watches and destroys.
type Keeper struct {
	provider Provider
	nodes    Nodes
	store    *Store
	cfg      Config
	log      *slog.Logger
	now      func() time.Time
	poll     time.Duration
	interval time.Duration
	kick     chan struct{}

	// mu is held over every change of plans and every call to the provider, so
	// that a plan without a machine ID is never one that is being carried out.
	mu sync.Mutex
	// orphanFailed: a machine without a plan could not be destroyed.
	orphanFailed bool
	askedCharges time.Time
}

// NewKeeper builds a Keeper. Run must run beside it: it is what destroys.
func NewKeeper(p Provider, n Nodes, s *Store, cfg Config, log *slog.Logger) *Keeper {
	return &Keeper{
		provider: p, nodes: n, store: s, cfg: cfg, log: log, now: time.Now,
		poll: 2 * time.Second, interval: 30 * time.Second, kick: make(chan struct{}, 1),
	}
}

// Allowed reports whether the key called name may rent.
func (k *Keeper) Allowed(name string) bool {
	for _, n := range k.cfg.Keys {
		if n == name {
			return true
		}
	}
	return false
}

// MaxCost is the most a job may be allowed to cost, in US dollars.
func (k *Keeper) MaxCost() float64 { return k.cfg.MaxCostPerJob }

// MaxRun is the longest a job on a rented machine may run.
func (k *Keeper) MaxRun() time.Duration { return k.cfg.MaxLife - k.cfg.StartTimeout - margin }

// Run compares the provider's machines with the plans, now and then and after
// every Release. wanted reports whether the job is still unfinished.
func (k *Keeper) Run(ctx context.Context, wanted func(job string) (bool, error)) {
	tick := time.NewTicker(k.interval)
	defer tick.Stop()
	for {
		if err := k.Reconcile(ctx, wanted); err != nil && ctx.Err() == nil {
			k.log.Error("check rented machines", "err", err)
		}
		select {
		case <-tick.C:
		case <-k.kick:
		case <-ctx.Done():
			return
		}
	}
}

// Machine rents a machine for the order's job, or goes on with the plan there
// is for it, and returns the node it joined as. It blocks while other machines
// take up the room, and until the node reports. On an error other than ctx's
// the machine is released.
func (k *Keeper) Machine(ctx context.Context, o Order) (node string, err error) {
	said := ""
	say := func(msg string) {
		if msg != said {
			said = msg
			o.Progress(msg)
		}
	}
	tick := time.NewTicker(k.poll)
	defer tick.Stop()
	for {
		node, wait, err := k.step(ctx, o, say)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			k.Release(o.Job, err.Error())
			return "", err
		}
		if !wait {
			return node, nil
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// step gets the order's job one step closer to its machine.
func (k *Keeper) step(ctx context.Context, o Order, say func(string)) (node string, wait bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	plans, err := k.store.All()
	if err != nil {
		return "", false, err
	}
	for _, p := range plans {
		if p.Job != o.Job {
			continue
		}
		switch {
		case p.Released:
			return "", false, errors.New(p.Reason)
		case p.Instance != "" && k.nodes.Online(p.Node):
			return p.Node, false, nil
		case k.now().Sub(p.PlannedAt) > k.cfg.StartTimeout:
			msg := fmt.Sprintf("the rented machine did not report within %s", k.cfg.StartTimeout)
			if p.Message != "" {
				msg += "; its provider said: " + p.Message
			}
			return "", false, errors.New(msg)
		}
		return "", true, nil
	}
	stuck := k.orphanFailed
	for _, p := range plans {
		stuck = stuck || p.Failed != ""
	}
	switch {
	case stuck:
		say("waiting to rent: a machine could not be destroyed")
		return "", true, nil
	case len(plans) >= k.cfg.MaxMachines:
		say("waiting to rent: no more machines may be rented at once")
		return "", true, nil
	}
	if err := k.rent(ctx, o, say); err != nil {
		return "", false, err
	}
	return "", true, nil
}

// rent reserves the most the machine can cost, plans and rents it. mu is held.
func (k *Keeper) rent(ctx context.Context, o Order, say func(string)) error {
	life := min(k.cfg.MaxLife, k.cfg.StartTimeout+o.Download+o.MaxRun+margin)
	disk := max(o.DiskGB, k.cfg.DiskGB) + o.InputGB
	jobSpent, total, err := k.store.Spent(o.Job)
	if err != nil {
		return err
	}
	jobLeft := min(o.MaxCostUSD, k.cfg.MaxCostPerJob) - jobSpent
	totalLeft := k.cfg.MaxTotalCost - total
	left, limit := jobLeft, "the job's limit"
	if totalLeft < jobLeft {
		left, limit = totalLeft, fmt.Sprintf("the server's total limit, of which $%.2f of $%.2f is spent or reserved", total, k.cfg.MaxTotalCost)
	}
	if left <= 0 {
		return fmt.Errorf("nothing is left of %s", limit)
	}
	price := min(k.cfg.MaxPricePerHour, left/life.Hours())
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	offers, err := k.provider.Offers(callCtx, Want{VRAMMB: o.VRAMMB, DiskGB: disk, MaxPricePerHour: price, Countries: k.cfg.Countries})
	cancel()
	if err != nil {
		return fmt.Errorf("search for a machine: %w", err)
	}
	tries := 0
	var refused error
	for _, offer := range offers {
		// The worst case: the whole life, and the disk filled and sent back.
		cost := offer.PricePerHour*life.Hours() + offer.TrafficPerGB*float64(disk)
		if offer.PricePerHour > price || cost > left || o.Fits != nil && !o.Fits(offer) {
			continue
		}
		if tries++; tries > offerTries {
			break
		}
		now := k.now()
		p := Plan{
			Job: o.Job, Node: nodePrefix + o.Job, PricePerHour: offer.PricePerHour,
			PlannedAt: now, Deadline: now.Add(life),
		}
		if err := k.store.Reserve(p, cost); err != nil {
			return fmt.Errorf("save the rental plan: %w", err)
		}
		invite, err := k.nodes.Add(p.Node, o.Job, now.Add(k.cfg.StartTimeout))
		if err != nil {
			// Nothing was asked of the provider.
			return errors.Join(fmt.Errorf("add the machine's node: %w", err), k.store.End(p, 0, now))
		}
		say(fmt.Sprintf("renting %s (%d MiB) in %s at $%.3f/h, for at most %s and $%.3f", offer.GPU, offer.VRAMMB, offer.Location, offer.PricePerHour, life, cost))
		// Not cancelled with the job: an answer lost here leaves a machine
		// that only the next look at the list finds.
		callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		p.Instance, err = k.provider.Create(callCtx, Launch{
			Offer: offer.ID, Image: o.Image, Label: k.label(o.Job), DiskGB: disk,
			Env:        map[string]string{"TURNSTILE_INVITE": invite},
			Entrypoint: "turnstile",
			Args:       []string{"node", "rented", "--max-life", life.String(), "--lost-after", k.cfg.LostAfter.String()},
		})
		cancel()
		switch {
		case errors.Is(err, ErrRefused):
			k.log.Warn("rent a machine", "job", o.Job, "offer", offer.ID, "err", err)
			refused = err
			if err := errors.Join(k.nodes.Remove(p.Node), k.store.End(p, 0, now)); err != nil {
				return err
			}
			continue
		case err != nil:
			return fmt.Errorf("rent a machine: %w", err)
		}
		k.log.Info("rented a machine", "job", o.Job, "instance", p.Instance, "gpu", offer.GPU, "usd_per_hour", offer.PricePerHour, "reserved_usd", cost, "total_usd", total+cost)
		if err := k.store.Put(p); err != nil {
			return fmt.Errorf("save the rented machine: %w", err)
		}
		return nil
	}
	if refused != nil {
		return refused
	}
	return fmt.Errorf("no machine is offered that fits the job for $%.3f/h or less and $%.2f in all over at most %s (%s)", price, left, life, limit)
}

func (k *Keeper) label(job string) string { return labelPrefix + k.cfg.Controller + "-" + job }

// Why says why the job's machine was released, while that is still known.
func (k *Keeper) Why(job string) string {
	p, _, err := k.store.Get(job)
	if err != nil {
		k.log.Error("read rental plan", "job", job, "err", err)
	}
	return p.Reason
}

// Release gives up the job's machine, if it has one.
func (k *Keeper) Release(job, why string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	p, ok, err := k.store.Get(job)
	if err == nil && ok && !p.Released {
		err = k.release(&p, why)
	}
	if err != nil {
		// Reconcile releases the machine of a finished job anyway.
		k.log.Error("release rented machine", "job", job, "err", err)
		return
	}
	select {
	case k.kick <- struct{}{}:
	default:
	}
}

// release marks the plan for destruction and shuts its node out. mu is held.
func (k *Keeper) release(p *Plan, why string) error {
	p.Released, p.Reason = true, why
	if err := k.store.Put(*p); err != nil {
		return err
	}
	return k.nodes.Remove(p.Node)
}

// Reconcile keeps the machines that an unfinished job's plan names and destroys
// every other machine of this controller. A plan goes once its machine is no
// longer listed.
func (k *Keeper) Reconcile(ctx context.Context, wanted func(job string) (bool, error)) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	machines, err := k.provider.List(callCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("list machines: %w", err)
	}
	all, err := k.store.All()
	if err != nil {
		return err
	}
	plans := make(map[string]*Plan, len(all))
	for i := range all {
		plans[all[i].Job] = &all[i]
	}
	now := k.now()
	for _, p := range plans {
		if p.Released {
			continue
		}
		want, err := wanted(p.Job)
		if err != nil {
			return err
		}
		why := ""
		switch {
		case !want:
			why = "the job is over"
		case now.After(p.Deadline):
			why = "the machine's time is up"
		case p.Instance == "" && now.Sub(p.PlannedAt) > appearIn && !listed(machines, k.label(p.Job)):
			why = "the controller stopped while renting, and no machine appeared"
		}
		if why != "" {
			k.log.Info("releasing a rented machine", "job", p.Job, "instance", p.Instance, "why", why)
			if err := k.release(p, why); err != nil {
				return err
			}
		}
	}

	present := make(map[string]bool) // jobs with a machine in the list
	failed := make(map[string]string)
	orphanFailed := false
	prefix := k.label("")
	for _, m := range machines {
		job, ours := strings.CutPrefix(m.Label, prefix)
		if !ours {
			continue
		}
		p := plans[job]
		if p != nil && p.Instance == "" {
			p.Instance = m.ID // rented, but the answer never arrived
			k.log.Info("found a rented machine", "job", job, "instance", m.ID)
			if err := k.store.Put(*p); err != nil {
				return err
			}
		}
		if p != nil && !p.Released {
			if p.Instance == m.ID {
				present[job] = true
				if !m.Stopped {
					if m.Message != p.Message {
						p.Message = m.Message
						if err := k.store.Put(*p); err != nil {
							return err
						}
					}
					continue
				}
				why := "the rented machine stopped"
				if m.Message != "" {
					why += ": " + m.Message
				}
				k.log.Warn("releasing a rented machine", "job", job, "instance", m.ID, "why", why)
				if err := k.release(p, why); err != nil {
					return err
				}
			}
		}
		if p != nil {
			present[job] = true
		}
		k.log.Info("destroying a rented machine", "job", job, "instance", m.ID)
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		err := k.provider.Destroy(callCtx, m.ID)
		cancel()
		if err != nil {
			k.log.Error("destroy a rented machine; no other is rented until that succeeds", "job", job, "instance", m.ID, "err", err)
			if p == nil {
				orphanFailed = true
			} else {
				failed[job] = err.Error()
			}
		}
	}
	k.orphanFailed = orphanFailed

	for job, p := range plans {
		switch {
		case p.Released && !present[job] && (p.Instance != "" || now.Sub(p.PlannedAt) > appearIn):
			// Until the provider's bill is in, the time the machine may
			// have existed counts, and all of the traffic reserved.
			cost := 0.0
			if p.Instance != "" {
				if cost, err = k.store.Reserved(*p); err != nil {
					return err
				}
				cost -= p.PricePerHour * p.Deadline.Sub(now).Hours()
			}
			if err := k.store.End(*p, max(cost, 0), now); err != nil {
				return err
			}
		case p.Released && p.Failed != failed[job]:
			p.Failed = failed[job]
			if err := k.store.Put(*p); err != nil {
				return err
			}
		case !p.Released && p.Instance != "" && !present[job] && now.Sub(p.PlannedAt) > appearIn:
			k.log.Warn("a rented machine is gone", "job", job, "instance", p.Instance)
			if err := k.release(p, "the rented machine is gone"); err != nil {
				return err
			}
		}
	}

	// Nodes whose plan is gone.
	names, err := k.nodes.Rented()
	if err != nil {
		return err
	}
	for _, name := range names {
		job := strings.TrimPrefix(name, nodePrefix)
		if p := plans[job]; p == nil || p.Released {
			if err := k.nodes.Remove(name); err != nil {
				return err
			}
		}
	}
	return k.settle(ctx, now)
}

// settle replaces the estimated cost of machines that are long gone with what
// the provider billed. mu is held.
func (k *Keeper) settle(ctx context.Context, now time.Time) error {
	if now.Sub(k.askedCharges) < time.Hour {
		return nil
	}
	due, err := k.store.Unsettled(now.Add(-settleAfter))
	if err != nil || len(due) == 0 {
		return err
	}
	k.askedCharges = now
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	// They are in the order they were planned.
	billed, err := k.provider.Charges(callCtx, due[0].PlannedAt)
	if err != nil {
		return fmt.Errorf("read what machines cost: %w", err)
	}
	for _, c := range due {
		usd, ok := billed[c.Instance]
		switch {
		case ok:
			k.log.Info("a rented machine's bill", "job", c.Job, "instance", c.Instance, "usd", usd, "estimated_usd", c.USD)
		case now.Sub(c.GoneAt) < giveUpAfter:
			continue
		default:
			usd = c.USD
			k.log.Warn("no bill for a rented machine; the estimate stands", "job", c.Job, "instance", c.Instance, "usd", usd)
		}
		if err := k.store.Settle(c, usd); err != nil {
			return err
		}
	}
	return nil
}

func listed(machines []Machine, label string) bool {
	for _, m := range machines {
		if m.Label == label {
			return true
		}
	}
	return false
}
