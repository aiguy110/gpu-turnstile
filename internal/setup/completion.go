package setup

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Completion returns the completion script for shell (bash, zsh or fish).
func Completion(shell string) (string, error) {
	switch shell {
	case "bash":
		return bashCompletion, nil
	case "zsh":
		return zshCompletion, nil
	case "fish":
		return fishCompletion, nil
	}
	return "", fmt.Errorf("unknown shell %q (bash, zsh or fish)", shell)
}

// installCompletion writes a completion file for each shell on this machine,
// where that shell loads completions from without editing an rc file (zsh
// needs its directory on fpath; the step says so).
func (e Env) installCompletion() []Step {
	type target struct {
		shell, path, hint string
		present           bool
	}
	_, bashErr := e.LookPath("bash")
	_, zshErr := e.LookPath("zsh")
	_, fishErr := os.Stat(filepath.Join(e.ConfigHome, "fish"))
	zshDir := filepath.Join(e.DataHome, "zsh", "site-functions")
	targets := []target{
		{"bash", filepath.Join(e.DataHome, "bash-completion", "completions", "turnstile"), "", bashErr == nil},
		{"zsh", filepath.Join(zshDir, "_turnstile"), "needs fpath+=(" + zshDir + ") before compinit in ~/.zshrc", zshErr == nil},
		{"fish", filepath.Join(e.ConfigHome, "fish", "completions", "turnstile.fish"), "", fishErr == nil},
	}
	var steps []Step
	for _, t := range targets {
		if !t.present {
			continue
		}
		script, _ := Completion(t.shell)
		s := Step{Step: "completion", Target: t.path, Detail: t.shell}
		old, err := os.ReadFile(t.path)
		switch {
		case err == nil && bytes.Equal(old, []byte(script)):
			s.Status = Unchanged
		case err != nil && !errors.Is(err, fs.ErrNotExist):
			s.Status, s.Detail = Failed, err.Error()
		default:
			s.Status = Installed
			if err == nil {
				s.Status = Updated
			}
			if err := writeFileAtomic(t.path, []byte(script), 0o644); err != nil {
				s.Status, s.Detail = Failed, err.Error()
			}
		}
		if t.hint != "" && s.Status != Failed {
			s.Detail += "; " + t.hint
		}
		steps = append(steps, s)
	}
	return steps
}

const bashCompletion = `# bash completion for turnstile
_turnstile() {
  local cur=${COMP_WORDS[COMP_CWORD]}
  if [ "$COMP_CWORD" -eq 1 ]; then
    COMPREPLY=($(compgen -W "setup skill update completion node admin version serve" -- "$cur"))
    return
  fi
  case ${COMP_WORDS[1]} in
    setup) COMPREPLY=($(compgen -W "--server --key --yes --json" -- "$cur")) ;;
    skill)
      if [ "$COMP_CWORD" -eq 2 ]; then
        COMPREPLY=($(compgen -W "update" -- "$cur"))
      else
        COMPREPLY=($(compgen -W "--server --json" -- "$cur"))
      fi ;;
    update) COMPREPLY=($(compgen -W "--check --force --from" -- "$cur")) ;;
    completion) COMPREPLY=($(compgen -W "bash zsh fish" -- "$cur")) ;;
    node)
      if [ "$COMP_CWORD" -eq 2 ]; then
        COMPREPLY=($(compgen -W "inventory join run" -- "$cur"))
      elif [ "${COMP_WORDS[2]}" = inventory ]; then
        COMPREPLY=($(compgen -W "--nvidia-smi" -- "$cur"))
      elif [ "${COMP_WORDS[2]}" = join ]; then
        COMPREPLY=($(compgen -W "--data-dir" -- "$cur"))
      elif [ "${COMP_WORDS[2]}" = run ]; then
        COMPREPLY=($(compgen -W "--controller --name --token-file --nvidia-smi --data-dir" -- "$cur"))
      fi ;;
    admin)
      if [ "$COMP_CWORD" -eq 2 ]; then
        COMPREPLY=($(compgen -W "passwd keys mint revoke invite revoke-node" -- "$cur"))
      elif [ "${COMP_WORDS[2]}" = mint ]; then
        COMPREPLY=($(compgen -W "-config --name --priority --max-wait --upstream" -- "$cur"))
      elif [ "${COMP_WORDS[2]}" = invite ]; then
        COMPREPLY=($(compgen -W "-config -valid" -- "$cur"))
      else
        COMPREPLY=($(compgen -W "-config" -- "$cur"))
      fi ;;
    serve) COMPREPLY=($(compgen -W "-config" -- "$cur")) ;;
  esac
}
complete -o default -F _turnstile turnstile
`

const zshCompletion = `#compdef turnstile
# zsh completion for turnstile
_turnstile() {
  local -a cmds
  cmds=(
    'setup:install the skill, client config and shell completion'
    'skill:manage the consumer skill'
    'update:replace this binary with the latest release build'
    'completion:print a shell completion script'
    'node:inspect the local node or run it as a cluster node'
    'admin:manage the admin password and API keys on the server'
    'version:print the version'
    'serve:run the turnstile server'
  )
  if (( CURRENT == 2 )); then
    _describe command cmds
    return
  fi
  case $words[2] in
    setup) _arguments '--server[server URL]:url:' '--key[API key]:key:' '--yes[never prompt]' '--json[report as JSON]' ;;
    skill)
      if (( CURRENT == 3 )); then
        _values command 'update[refresh the skill from the server]'
      else
        _arguments '--server[server URL]:url:' '--json[report as JSON]'
      fi ;;
    update) _arguments '--check[report current and latest versions, change nothing]' '--force[reinstall even if up to date]' '--from[release base URL]:url:' ;;
    completion) _values shell bash zsh fish ;;
    node)
      if (( CURRENT == 3 )); then
        _values command 'inventory[print local NVIDIA GPU inventory as JSON]' 'join[join a controller over iroh]' 'run[register with a controller and report inventory]'
      elif [[ $words[3] == join ]]; then
        _arguments '--data-dir[node state directory]:directory:_directories'
      elif [[ $words[3] == run ]]; then
        _arguments '--controller[controller URL]:url:' '--name[node name]:name:' '--token-file[node token file]:file:_files' '--nvidia-smi[path to nvidia-smi]:executable:_files' '--data-dir[node state directory]:directory:_directories'
      else
        _arguments '--nvidia-smi[path to nvidia-smi]:executable:_files'
      fi ;;
    admin)
      if (( CURRENT == 3 )); then
        _values command 'passwd[set the admin password]' 'keys[list API keys]' 'mint[create an API key]' 'revoke[revoke an API key]' 'invite[issue a node invite]' 'revoke-node[revoke a node key and invite]'
      elif [[ $words[3] == mint ]]; then
        _arguments '-config[config file]:file:_files' '--name[consumer name]:name:' '--priority[priority tier]:priority:' '--max-wait[default max_wait in seconds]:seconds:' '--upstream[upstream policy]:policy:(never allow forbid)'
      elif [[ $words[3] == invite ]]; then
        _arguments '-config[config file]:file:_files' '-valid[invite lifetime]:duration:'
      else
        _arguments '-config[config file]:file:_files'
      fi ;;
    serve) _arguments '-config[config file]:file:_files' ;;
  esac
}
if [ "$funcstack[1]" = "_turnstile" ]; then
  _turnstile "$@"
else
  compdef _turnstile turnstile
fi
`

const fishCompletion = `# fish completion for turnstile
complete -c turnstile -f
complete -c turnstile -n __fish_use_subcommand -a setup -d 'install the skill, client config and shell completion'
complete -c turnstile -n __fish_use_subcommand -a skill -d 'manage the consumer skill'
complete -c turnstile -n __fish_use_subcommand -a update -d 'replace this binary with the latest release build'
complete -c turnstile -n __fish_use_subcommand -a completion -d 'print a shell completion script'
complete -c turnstile -n __fish_use_subcommand -a node -d 'inspect the local node or run it as a cluster node'
complete -c turnstile -n __fish_use_subcommand -a admin -d 'manage the admin password and API keys on the server'
complete -c turnstile -n __fish_use_subcommand -a version -d 'print the version'
complete -c turnstile -n __fish_use_subcommand -a serve -d 'run the turnstile server'
complete -c turnstile -n '__fish_seen_subcommand_from setup' -l server -r -d 'server URL'
complete -c turnstile -n '__fish_seen_subcommand_from setup' -l key -r -d 'API key'
complete -c turnstile -n '__fish_seen_subcommand_from setup' -l yes -d 'never prompt'
complete -c turnstile -n '__fish_seen_subcommand_from setup skill' -l json -d 'report as JSON'
complete -c turnstile -n '__fish_seen_subcommand_from skill; and not __fish_seen_subcommand_from update' -a update -d 'refresh the skill from the server'
complete -c turnstile -n '__fish_seen_subcommand_from skill' -l server -r -d 'server URL'
complete -c turnstile -n '__fish_seen_subcommand_from update; and not __fish_seen_subcommand_from skill' -l check -d 'report current and latest versions, change nothing'
complete -c turnstile -n '__fish_seen_subcommand_from update; and not __fish_seen_subcommand_from skill' -l force -d 'reinstall even if up to date'
complete -c turnstile -n '__fish_seen_subcommand_from update; and not __fish_seen_subcommand_from skill' -l from -r -d 'release base URL'
complete -c turnstile -n '__fish_seen_subcommand_from completion' -a 'bash zsh fish'
complete -c turnstile -n '__fish_seen_subcommand_from node; and not __fish_seen_subcommand_from inventory join run' -a inventory -d 'print local NVIDIA GPU inventory as JSON'
complete -c turnstile -n '__fish_seen_subcommand_from node; and not __fish_seen_subcommand_from inventory join run' -a join -d 'join a controller over iroh'
complete -c turnstile -n '__fish_seen_subcommand_from node; and not __fish_seen_subcommand_from inventory join run' -a run -d 'register with a controller and report inventory'
complete -c turnstile -n '__fish_seen_subcommand_from node; and __fish_seen_subcommand_from join run' -l data-dir -r -F -d 'node state directory'
complete -c turnstile -n '__fish_seen_subcommand_from node; and __fish_seen_subcommand_from inventory run' -l nvidia-smi -r -F -d 'path to nvidia-smi'
complete -c turnstile -n '__fish_seen_subcommand_from node; and __fish_seen_subcommand_from run' -l controller -r -d 'controller URL'
complete -c turnstile -n '__fish_seen_subcommand_from node; and __fish_seen_subcommand_from run' -l name -r -d 'node name'
complete -c turnstile -n '__fish_seen_subcommand_from node; and __fish_seen_subcommand_from run' -l token-file -r -F -d 'node token file'
complete -c turnstile -n '__fish_seen_subcommand_from admin; and not __fish_seen_subcommand_from passwd keys mint revoke invite revoke-node' -a 'passwd keys mint revoke invite revoke-node'
complete -c turnstile -n '__fish_seen_subcommand_from admin; and __fish_seen_subcommand_from invite' -o valid -r -d 'invite lifetime'
complete -c turnstile -n '__fish_seen_subcommand_from admin; and __fish_seen_subcommand_from mint' -l name -r -d 'consumer name'
complete -c turnstile -n '__fish_seen_subcommand_from admin; and __fish_seen_subcommand_from mint' -l priority -r -d 'priority tier'
complete -c turnstile -n '__fish_seen_subcommand_from admin; and __fish_seen_subcommand_from mint' -l max-wait -r -d 'default max_wait in seconds'
complete -c turnstile -n '__fish_seen_subcommand_from admin; and __fish_seen_subcommand_from mint' -l upstream -r -a 'never allow forbid' -d 'upstream policy'
complete -c turnstile -n '__fish_seen_subcommand_from serve admin' -o config -r -F -d 'config file'
`
