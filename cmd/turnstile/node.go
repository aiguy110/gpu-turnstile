package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

func cmdNode(args []string) int {
	if len(args) == 0 || args[0] != "inventory" {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet("node inventory", flag.ContinueOnError)
	bin := fs.String("nvidia-smi", "", "path to nvidia-smi (default: resolve on PATH)")
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gpus, err := (node.NvidiaSMI{Bin: *bin}).Inventory(ctx)
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(gpus)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile node inventory:", err)
		return 1
	}
	return 0
}
