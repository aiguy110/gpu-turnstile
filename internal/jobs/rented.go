package jobs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/hf"
	"github.com/aiguy110/gpu-turnstile/internal/rental"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// A job with placement rented_only does not queue for a GPU of the cluster: it
// waits for a machine of its own, runs on it as on any node, and that machine
// is destroyed when the job has ended.

// Renter rents machines for jobs; rental.Keeper is one.
type Renter interface {
	// Allowed reports whether the key called name may rent.
	Allowed(name string) bool
	// MaxCost is the most a job's max_cost_usd may be.
	MaxCost() float64
	// MaxRun is the longest a rented job may run.
	MaxRun() time.Duration
	// Machine blocks until the job's machine has joined as the node it
	// returns, renting one unless that has begun already.
	Machine(ctx context.Context, o rental.Order) (node string, err error)
	// Release gives up the job's machine, if it has one.
	Release(job, why string)
	// Why says why the job's machine was released; "" if unknown.
	Why(job string) string
}

func (j Job) rented() bool { return j.Spec.Placement == PlacementRentedOnly }

// checkRent is what submit requires of a rented_only job beyond its spec.
func (m *Manager) checkRent(owner types.KeyInfo, spec Spec, model *Model) error {
	r := m.cfg.Rent
	switch {
	case r == nil:
		return fmt.Errorf("%w: this server does not rent machines", ErrInvalidSpec)
	case !r.Allowed(owner.Name):
		return ErrMayNotRent
	case model != nil:
		return fmt.Errorf("%w: model specs cannot be rented_only yet", ErrInvalidSpec)
	case spec.MaxCostUSD > r.MaxCost():
		return fmt.Errorf("%w: max_cost_usd of a rented job is at most %.2f", ErrInvalidSpec, r.MaxCost())
	case time.Duration(spec.Time.MaxS)*time.Second > r.MaxRun():
		return fmt.Errorf("%w: time.max_s of a rented job is at most %d", ErrInvalidSpec, int(r.MaxRun()/time.Second))
	}
	return nil
}

// downloadRate is the pace, in bytes a second, that a rented machine is taken
// to fetch from Hugging Face at least.
const downloadRate = 20 << 20

// downloadTime is how long a rented job's machine may need for the files it
// fetches itself, and their size.
func downloadTime(s Spec) (time.Duration, int64) {
	var n int64
	for _, in := range s.Inputs {
		if in.Linked {
			n += in.Size
		}
	}
	return time.Duration(n/downloadRate) * time.Second, n
}

// prepareRented pins the image and the hf: inputs of a rented job, and returns
// the image by digest. A file without a download link becomes a blob here.
func (m *Manager) prepareRented(ctx context.Context, s *Spec) (image string, err error) {
	image = s.Image
	if m.cfg.PinImage != nil {
		if image, err = m.cfg.PinImage(ctx, s.Image); err != nil {
			return "", fmt.Errorf("%w: %v", ErrInvalidSpec, err)
		}
	}
	for i := range s.Inputs {
		in := &s.Inputs[i]
		if !strings.HasPrefix(in.Src, hf.Prefix) {
			continue
		}
		if err := m.prepareHF(ctx, in); err != nil {
			return "", fmt.Errorf("%w: inputs[%d].src %s: %v", ErrInvalidSpec, i, in.Src, err)
		}
	}
	download, _ := downloadTime(*s)
	if most := m.cfg.Rent.MaxRun(); time.Duration(s.Time.MaxS)*time.Second+download > most {
		return "", fmt.Errorf("%w: time.max_s and %s to download the inputs are more than the %s a rented job may take", ErrInvalidSpec, download, most)
	}
	return image, nil
}

func (m *Manager) prepareHF(ctx context.Context, in *Input) error {
	if m.cfg.HF == nil {
		return errors.New("this server reads nothing from Hugging Face")
	}
	ref, err := hf.Parse(in.Src)
	if err != nil {
		return err
	}
	f, err := m.cfg.HF.Stat(ctx, ref)
	if err != nil {
		return err
	}
	ref.Revision = f.Commit
	in.Src = ref.String()
	if f.SHA256 != "" {
		in.Digest, in.Size, in.Linked = blobs.Prefix+f.SHA256, f.Size, true
		return nil
	}
	w, err := m.cfg.Blobs.Create()
	if err != nil {
		return err
	}
	defer w.Close()
	if in.Size, err = m.cfg.HF.Download(ctx, ref, w); err != nil {
		return err
	}
	in.Digest, err = w.Commit("")
	return err
}

// rentMachine is waitForGPU for a rented job: it sets j.Node once the machine
// is there. It reports false when the job finished meanwhile or the manager is
// shutting down; the machine, or its plan, stays then.
func (m *Manager) rentMachine(j *Job, cancel <-chan struct{}) bool {
	if m.cfg.Rent == nil {
		m.finish(j, nil, StateFailed, ReasonStart, "this server no longer rents machines")
		return false
	}
	r := j.Spec.Resources
	ctx, stop := m.withCancel(cancel)
	defer stop()
	download, size := downloadTime(j.Spec)
	node, err := m.cfg.Rent.Machine(ctx, rental.Order{
		InputGB: int((size + 1<<30 - 1) >> 30), Download: download,
		Job: j.ID, Image: j.ImageRef, VRAMMB: r.VRAMMB, DiskGB: r.DiskGB,
		MaxCostUSD: j.Spec.MaxCostUSD, MaxRun: time.Duration(j.Spec.Time.MaxS) * time.Second,
		Fits: func(o rental.Offer) bool {
			return o.Compute >= r.MinComputeCapability && (r.MinNvidiaDriver == "" || driverAtLeast(o.Driver, r.MinNvidiaDriver))
		},
		Progress: func(msg string) { m.event(j, msg) },
	})
	switch {
	case m.ctx.Err() != nil:
		return false
	case cancelled(cancel):
		m.finish(j, nil, StateCancelled, ReasonCancelled, "cancelled while waiting for a rented machine")
		return false
	case err != nil:
		m.finish(j, nil, StateFailed, ReasonStart, "rent a machine: "+err.Error())
		return false
	}
	j.Node = node
	return true
}
