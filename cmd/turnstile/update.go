package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/aiguy110/gpu-turnstile/internal/setup"
	"github.com/aiguy110/gpu-turnstile/internal/update"
)

func cmdUpdate(args []string) int {
	fs := flag.NewFlagSet("update", flag.ContinueOnError)
	check := fs.Bool("check", false, "report the running and latest versions; change nothing")
	force := fs.Bool("force", false, "reinstall even if the latest release is the running version")
	from := fs.String("from", update.BaseURL(), "release download base URL ($"+update.BaseURLEnv+" overrides the default)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	exe, err := update.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile update: locate running binary:", err)
		return 1
	}
	o := update.Options{
		BaseURL: *from,
		Current: version,
		Exe:     exe,
		Check:   *check,
		Force:   *force,
		Systemd: update.HaveSystemd(),
		Out:     os.Stdout,
	}
	if env, err := setup.FromEnv(); err == nil {
		o.ClientConfig = env.ConfigPath()
	}
	if err := update.Run(o); err != nil {
		fmt.Fprintln(os.Stderr, "turnstile update:", err)
		return 1
	}
	return 0
}
