package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/hf"
	"github.com/aiguy110/gpu-turnstile/internal/image"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/rental"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
	"github.com/aiguy110/gpu-turnstile/internal/types"
	"github.com/aiguy110/gpu-turnstile/internal/vast"
)

// rentalsDB, in jobs.dataDir, holds the plans of rented machines.
const rentalsDB = "rentals.db"

// rentalDefaults completes and checks the rental: block; dir is the config
// file's directory.
func rentalDefaults(cfg *types.Config, dir string) error {
	r := &cfg.Rental
	if r.APIKeyFile == "" {
		if len(r.Keys) > 0 || r.MaxPricePerHour != 0 {
			return errors.New("rental.apiKeyFile is required")
		}
		return nil
	}
	if r.MaxLifeSeconds == 0 {
		r.MaxLifeSeconds = 7200
	}
	if r.StartTimeoutSeconds == 0 {
		r.StartTimeoutSeconds = 600
	}
	if r.LostAfterSeconds == 0 {
		r.LostAfterSeconds = 600
	}
	if r.DiskGB == 0 {
		r.DiskGB = 16
	}
	if r.MaxMachines == 0 {
		r.MaxMachines = 1
	}
	switch {
	case cfg.Jobs.Runtime == "" || !cfg.Iroh.Enabled:
		return errors.New("rental needs jobs.runtime and iroh.enabled: rented machines join over iroh")
	case len(r.Keys) == 0:
		return errors.New("rental.keys must name the API keys that may rent")
	case !(r.MaxPricePerHour > 0):
		return errors.New("rental.maxPricePerHour is required")
	case !(r.MaxCostPerJob > 0) || !(r.MaxTotalCost > 0):
		return errors.New("rental.maxCostPerJob and rental.maxTotalCost are required")
	case r.StartTimeoutSeconds < 0 || r.LostAfterSeconds < 0 || r.DiskGB < 0 || r.MaxMachines < 0:
		return errors.New("rental: values must be >= 0")
	case r.MaxLifeSeconds <= r.StartTimeoutSeconds+300:
		return errors.New("rental.maxLifeSeconds must be more than startTimeoutSeconds + 300")
	}
	var err error
	if r.APIKey, err = readKeyFile(r.APIKeyFile, dir); err != nil {
		return fmt.Errorf("rental.apiKeyFile: %w", err)
	}
	if r.HFTokenFile != "" {
		if r.HFToken, err = readKeyFile(r.HFTokenFile, dir); err != nil {
			return fmt.Errorf("rental.hfTokenFile: %w", err)
		}
	}
	return nil
}

// rentedNodes is where rented machines join this controller.
type rentedNodes struct {
	reg    *nodes.Registry
	h      *nodes.Handler
	invite tunnel.Address
}

func (n rentedNodes) Add(node, job string, expires time.Time) (string, error) {
	// A node left over from an attempt to rent must not keep its credentials.
	if err := n.h.RemoveRented(node); err != nil {
		return "", err
	}
	name, err := n.reg.AddRented(job)
	if err != nil {
		return "", err
	}
	token, err := n.reg.Invite(name, expires)
	if err != nil {
		return "", errors.Join(err, n.h.RemoveRented(name))
	}
	return tunnel.Invite{Controller: n.invite, Node: name, Token: token}.String(), nil
}

func (n rentedNodes) Online(node string) bool   { return n.h.Online(node) }
func (n rentedNodes) Remove(node string) error  { return n.h.RemoveRented(node) }
func (n rentedNodes) Rented() ([]string, error) { return n.reg.Rented() }

// rentedSources is what a rented machine downloads from, as the controller
// checks it before renting. The zero value is for a server that does not rent.
type rentedSources struct {
	hf       *hf.Client
	pinImage func(context.Context, string) (string, error)
}

// newRentedSources also has h answer rented nodes' requests for download links.
func newRentedSources(cfg types.RentalCfg, h *nodes.Handler) rentedSources {
	c := &hf.Client{Token: cfg.HFToken}
	h.SetLinker(func(ctx context.Context, source string) (string, error) {
		ref, err := hf.Parse(source)
		if err != nil {
			return "", err
		}
		f, err := c.Stat(ctx, ref)
		if err == nil && f.Link == "" {
			err = hf.ErrNotFound
		}
		return f.Link, err
	})
	return rentedSources{hf: c, pinImage: (&image.Registries{}).Pin}
}

// newKeeper builds what rents machines, and opens its plans.
func newKeeper(cfg types.Config, reg *nodes.Registry, h *nodes.Handler, log *slog.Logger) (*rental.Keeper, *rental.Store, error) {
	key, err := tunnel.LoadKey(cfg.Iroh.KeyFile)
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(cfg.Jobs.DataDir, 0o755); err != nil {
		return nil, nil, err
	}
	plans, err := rental.OpenStore(filepath.Join(cfg.Jobs.DataDir, rentalsDB))
	if err != nil {
		return nil, nil, err
	}
	r := cfg.Rental
	// A stranger's machine is told no private address of this one.
	ips := slices.DeleteFunc(irohAddrs(cfg.Iroh), func(a netip.AddrPort) bool { return a.Addr().IsPrivate() })
	n := rentedNodes{reg: reg, h: h, invite: tunnel.Address{ID: key.ID(), IPs: ips, Relays: cfg.Iroh.Relays}}
	return rental.NewKeeper(vast.NewAccount(r.APIKey), n, plans, rental.Config{
		Controller:      key.ID()[:12],
		Keys:            r.Keys,
		MaxPricePerHour: r.MaxPricePerHour,
		MaxCostPerJob:   r.MaxCostPerJob,
		MaxTotalCost:    r.MaxTotalCost,
		MaxLife:         time.Duration(r.MaxLifeSeconds) * time.Second,
		StartTimeout:    time.Duration(r.StartTimeoutSeconds) * time.Second,
		LostAfter:       time.Duration(r.LostAfterSeconds) * time.Second,
		DiskGB:          r.DiskGB,
		Countries:       r.Countries,
		MaxMachines:     r.MaxMachines,
	}, log), plans, nil
}

// warnForgottenRentals warns when rental was switched off while machines were
// still planned: nothing watches them then.
func warnForgottenRentals(dataDir string, log *slog.Logger) {
	path := filepath.Join(dataDir, rentalsDB)
	if _, err := os.Stat(path); err != nil {
		return
	}
	plans, err := rental.OpenStore(path)
	if err != nil {
		log.Warn("read rental plans", "err", err)
		return
	}
	defer plans.Close()
	if all, err := plans.All(); err != nil || len(all) > 0 {
		log.Warn("rental is not configured, but machines were planned: check the vast.ai account", "plans", len(all), "err", err)
	}
}
