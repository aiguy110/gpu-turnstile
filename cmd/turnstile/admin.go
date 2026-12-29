package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/aiguy110/gpu-turnstile/internal/keys"
	"github.com/aiguy110/gpu-turnstile/internal/types"

	"golang.org/x/term"
)

// cmdAdmin manages the admin password and keys in the server's key database.
// Whoever may write that file is an admin, so no login is needed; the running
// server sees the changes at once.
func cmdAdmin(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet("admin "+args[0], flag.ContinueOnError)
	config := fs.String("config", "config.yaml", "the server's config file")
	var want types.KeyInfo
	nargs := 0
	var run func(*keys.Store) error
	switch args[0] {
	case "passwd":
		run = adminPasswd
	case "keys":
		run = adminKeys
	case "mint":
		fs.StringVar(&want.Name, "name", "", "the consumer's name")
		fs.IntVar((*int)(&want.Priority), "priority", 0, "priority tier")
		fs.IntVar(&want.MaxWaitSeconds, "max-wait", 0, "default max_wait in seconds (0: the server's default)")
		fs.StringVar(&want.Upstream, "upstream", "", "never, allow or forbid")
		run = func(ks *keys.Store) error {
			k, err := ks.Mint(want)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "key %s for %s; it is not shown again:\n", k.ID, k.Name)
			fmt.Println(k.Key)
			return nil
		}
	case "revoke":
		nargs = 1
		run = func(ks *keys.Store) error {
			k, err := ks.Revoke(fs.Arg(0))
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "revoked key %s of %s\n", k.ID, k.Name)
			if k.FromConfig {
				fmt.Fprintln(os.Stderr, "it stays revoked; you can remove it from the config file")
			}
			return nil
		}
	default:
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != nargs {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	if err := withKeys(*config, run); err != nil {
		fmt.Fprintf(os.Stderr, "turnstile admin %s: %v\n", args[0], err)
		return 1
	}
	return 0
}

func withKeys(config string, run func(*keys.Store) error) error {
	cfg, err := loadConfig(config)
	if err != nil {
		return fmt.Errorf("config %q: %w", config, err)
	}
	ks, err := keys.Open(cfg.KeysDB, cfg.Keys, cfg.AnonymousPriority, nil)
	if err != nil {
		return fmt.Errorf("key database %q: %w", cfg.KeysDB, err)
	}
	defer ks.Close()
	return run(ks)
}

func adminPasswd(ks *keys.Store) error {
	password, err := promptSecret(fmt.Sprintf("New admin password (at least %d characters): ", keys.MinPasswordLen))
	if err != nil {
		return err
	}
	password = strings.TrimRight(password, "\r\n")
	if term.IsTerminal(int(os.Stdin.Fd())) {
		again, err := promptSecret("Again: ")
		if err != nil {
			return err
		}
		if again != password {
			return errors.New("the passwords differ")
		}
	}
	if err := ks.SetAdminPassword(password); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "admin password set; all console sessions ended")
	return nil
}

func adminKeys(ks *keys.Store) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tNAME\tENDS IN\tPRIORITY\tMAX WAIT\tUPSTREAM\tCREATED")
	for _, k := range ks.List() {
		wait, created := "default", "config file"
		if k.MaxWaitSeconds > 0 {
			wait = fmt.Sprintf("%ds", k.MaxWaitSeconds)
		}
		if !k.FromConfig {
			created = k.Created.Format("2006-01-02 15:04")
		}
		upstream := k.Upstream
		if upstream == "" {
			upstream = types.UpstreamNever
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%s\t%s\n", k.ID, k.Name, k.Suffix, k.Priority, wait, upstream, created)
	}
	return w.Flush()
}
