package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/aiguy110/gpu-turnstile/internal/setup"

	"golang.org/x/term"
)

// The server remains the default so "turnstile -config …" units keep working.
var commands = map[string]func(args []string) int{
	"admin":      cmdAdmin,
	"setup":      cmdSetup,
	"skill":      cmdSkill,
	"completion": cmdCompletion,
	"node":       cmdNode,
	"update":     cmdUpdate,
	"version":    func([]string) int { fmt.Printf("turnstile %s\n", version); return 0 },
}

const usage = `usage:
  turnstile [serve] [-config config.yaml]     run the server
  turnstile admin passwd [-config config.yaml]
                                              set the console's admin password
  turnstile admin keys [-config config.yaml]  list API keys (never their secrets)
  turnstile admin mint [-config config.yaml] --name NAME [--priority N] [--max-wait S]
                       [--upstream never|allow|forbid]
                                              create an API key and print it once
  turnstile admin revoke [-config config.yaml] ID
                                              revoke an API key for good
  turnstile admin invite [-config config.yaml] [-valid 1h] NODE
                                              print a one-time invite with which a node
                                              from the config can join over iroh
  turnstile admin revoke-node [-config config.yaml] NODE
                                              revoke a node's iroh key and invite
  turnstile setup [--server URL] [--key KEY] [--yes] [--json]
                                              install the skill into every detected agent
                                              harness, write ~/.config/turnstile/client.yaml,
                                              install shell completion
  turnstile skill update [--server URL] [--json]
                                              refresh the skill from the server
  turnstile update [--check] [--force] [--from URL]
                                              replace this binary with the latest release
                                              build (sha256-verified), restart an active
                                              turnstile-node user unit, refresh the skill;
                                              --from or $TURNSTILE_RELEASE_URL sets a mirror
  turnstile completion bash|zsh|fish          print a completion script
  turnstile node inventory [--nvidia-smi PATH]
                                              print local NVIDIA GPU inventory as JSON
  turnstile node rented --max-life DURATION [--lost-after DURATION] [--data-dir PATH]
                                              entrypoint of a container rented from
                                              vast.ai: join with $TURNSTILE_INVITE, run its
                                              job, destroy the machine at the end
  turnstile node join [--data-dir PATH] [INVITE]
                                              join a controller on another network with an
                                              invite from it (prompts without one); then
                                              node run needs only --name
  turnstile node run [--controller URL] --name NAME [--token-file PATH] [--nvidia-smi PATH]
                     [--runtime podman|docker] [--device DEV]... [--cache NAME=PATH[:ro]]...
                     [--data-dir PATH] [--listen 127.0.0.1:PORT] [--volatile]
                                              register this machine with a controller and
                                              keep reporting its GPU inventory; the node
                                              token comes from --token-file or
                                              $TURNSTILE_NODE_TOKEN. With --runtime it also
                                              runs the jobs the controller assigns to it.
                                              With --listen it serves the controller's API
                                              and job ports to this machine. --volatile is
                                              for a laptop: only jobs that tolerate being
                                              interrupted, and none on battery or in sleep
  turnstile version
`

func cmdSetup(args []string) int {
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	server := fs.String("server", "", "turnstile server URL (default: the one in client.yaml)")
	key := fs.String("key", os.Getenv("TURNSTILE_KEY"), "API key (default $TURNSTILE_KEY, then client.yaml, then a prompt)")
	yes := fs.Bool("yes", false, "never prompt")
	asJSON := fs.Bool("json", false, "report steps as JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	env, err := setup.FromEnv()
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile setup:", err)
		return 1
	}
	o := setup.Options{Server: *server, Key: *key}
	if !*yes && term.IsTerminal(int(os.Stdin.Fd())) {
		o.Prompt = promptSecret
	}
	return report(setup.Setup(env, o), *asJSON)
}

func cmdSkill(args []string) int {
	if len(args) == 0 || args[0] != "update" {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet("skill update", flag.ContinueOnError)
	server := fs.String("server", "", "turnstile server URL (default: the one in client.yaml)")
	asJSON := fs.Bool("json", false, "report steps as JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	env, err := setup.FromEnv()
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile skill update:", err)
		return 1
	}
	return report(setup.UpdateSkill(env, *server), *asJSON)
}

func cmdCompletion(args []string) int {
	if len(args) != 1 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	script, err := setup.Completion(args[0])
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnstile completion:", err)
		return 2
	}
	fmt.Print(script)
	return 0
}

// promptSecret reads a line from the terminal without echoing it.
func promptSecret(label string) (string, error) {
	fmt.Fprint(os.Stderr, label)
	defer fmt.Fprintln(os.Stderr)
	b, err := term.ReadPassword(int(os.Stdin.Fd()))
	if err == nil {
		return string(b), nil
	}
	// Not a terminal after all: read a plain line.
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err == io.EOF {
		err = nil
	}
	return line, err
}

// report prints steps and returns the exit code: 1 if any step failed.
func report(steps []setup.Step, asJSON bool) int {
	code := 0
	for _, s := range steps {
		if s.Status == setup.Failed {
			code = 1
		}
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		enc.Encode(steps)
		return code
	}
	for _, s := range steps {
		line := fmt.Sprintf("%-10s %-10s %s", s.Step, s.Status, s.Target)
		if s.Detail != "" {
			line += "  (" + s.Detail + ")"
		}
		fmt.Println(line)
	}
	return code
}
