package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// NamedSpec is a job spec kept on the server under a name (ROADMAP.md §2.2):
// the file <name>.yaml in jobs.specsDir, holding the fields of a POST /jobs
// body plus an optional model block. Submitting {"spec": "<name>"} runs it.
type NamedSpec struct {
	Name string `json:"name"`
	Spec Spec   `json:"spec"`
	// Model makes the spec an LLM server reachable through /v1 under Name.
	Model *Model `json:"model,omitempty"`
	// Error is set (and Spec left empty) when the file is invalid.
	Error string `json:"error,omitempty"`
}

// Model is the model block of a named spec: how the service it starts serves
// an OpenAI-compatible API, and what GET /v1/models advertises for it.
type Model struct {
	// ServedName is the model name the server expects in requests; empty uses
	// the spec's name.
	ServedName string `json:"served_name,omitempty"`
	// Port names the port that serves /v1; it may be left out when the spec
	// has one port.
	Port string `json:"port,omitempty"`
	// Slots is the max number of concurrent requests (the server's
	// --parallel); 0 or 1 = one at a time.
	Slots int `json:"slots,omitempty"`
	// CtxPool is the server's total context (-c). When > 0, co-admitted
	// requests' estimated tokens must fit in it.
	CtxPool int `json:"ctx_pool,omitempty"`
	// ContextLength is the context one request may use; 0 = CtxPool / Slots.
	ContextLength   int    `json:"context_length,omitempty"`
	MaxOutputTokens int    `json:"max_output_tokens,omitempty"`
	DisplayName     string `json:"display_name,omitempty"`
	Vision          *bool  `json:"vision,omitempty"`
	Reasoning       *bool  `json:"reasoning,omitempty"`
	// ReasoningLevels are the reasoning_effort values the model accepts;
	// DefaultReasoningLevel must be one of them.
	ReasoningLevels       []string `json:"reasoning_levels,omitempty"`
	DefaultReasoningLevel string   `json:"default_reasoning_level,omitempty"`
}

// specFile is the on-disk form of a named spec.
type specFile struct {
	Spec
	Model *Model `json:"model"`
}

// ErrNoSpec is returned for a name with no spec file.
var ErrNoSpec = errors.New("no such named spec")

// Specs reads named specs from a directory. Files are read on every lookup,
// so adding or editing a spec needs no restart.
type Specs struct {
	Dir    string
	Caches map[string]types.CacheCfg
}

const specExt = ".yaml"

// ValidSpecName reports whether n can name a spec (and so a /v1 model).
func ValidSpecName(n string) bool {
	if n == "" || len(n) > 128 || n[0] == '.' || n[0] == '-' {
		return false
	}
	for _, c := range n {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// Get reads and validates the spec called name. A missing file is ErrNoSpec;
// any other error describes what is wrong with the file.
func (r *Specs) Get(name string) (NamedSpec, error) {
	if r == nil || r.Dir == "" || !ValidSpecName(name) {
		return NamedSpec{}, fmt.Errorf("%w %q", ErrNoSpec, name)
	}
	b, err := os.ReadFile(filepath.Join(r.Dir, name+specExt))
	if errors.Is(err, os.ErrNotExist) {
		return NamedSpec{}, fmt.Errorf("%w %q", ErrNoSpec, name)
	}
	if err != nil {
		return NamedSpec{}, err
	}
	return r.parse(name, b)
}

// List returns every spec in the directory by name; invalid files are listed
// with Error set. A missing directory has no specs.
func (r *Specs) List() ([]NamedSpec, error) {
	if r == nil || r.Dir == "" {
		return nil, nil
	}
	ents, err := os.ReadDir(r.Dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []NamedSpec
	for _, e := range ents {
		name, ok := strings.CutSuffix(e.Name(), specExt)
		if !ok || e.IsDir() {
			continue
		}
		ns, err := r.Get(name)
		if !ValidSpecName(name) {
			err = errors.New("file name is not a valid spec name (letters, digits, '.', '_', '-'; not starting with '.' or '-')")
		}
		if err != nil {
			ns = NamedSpec{Name: name, Error: err.Error()}
		}
		out = append(out, ns)
	}
	return out, nil
}

func (r *Specs) parse(name string, b []byte) (NamedSpec, error) {
	// YAML is decoded generically and re-encoded as JSON so the file follows
	// exactly the POST /jobs schema (json tags, unknown fields rejected).
	var doc any
	if err := yaml.Unmarshal(b, &doc); err != nil {
		return NamedSpec{}, fmt.Errorf("%s%s: %w", name, specExt, err)
	}
	j, err := json.Marshal(doc)
	if err != nil {
		return NamedSpec{}, fmt.Errorf("%s%s: %w", name, specExt, err)
	}
	var f specFile
	dec := json.NewDecoder(bytes.NewReader(j))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return NamedSpec{}, fmt.Errorf("%s%s: %w", name, specExt, err)
	}
	switch {
	case f.Named != "":
		return NamedSpec{}, fmt.Errorf("%s%s: spec cannot refer to another spec", name, specExt)
	case f.IdempotencyKey != "":
		return NamedSpec{}, fmt.Errorf("%s%s: idempotency_key belongs in the submission, not the spec", name, specExt)
	}
	check := f.Spec
	if err := check.normalize(r.Caches); err != nil {
		return NamedSpec{}, fmt.Errorf("%s%s: %w", name, specExt, err)
	}
	if f.Model != nil {
		if err := f.Model.normalize(&check); err != nil {
			return NamedSpec{}, fmt.Errorf("%s%s: model: %w", name, specExt, err)
		}
		if f.Model.ServedName == "" {
			f.Model.ServedName = name
		}
	}
	return NamedSpec{Name: name, Spec: f.Spec, Model: f.Model}, nil
}

// normalize validates the model block against its (normalized) spec and
// fills Port.
func (md *Model) normalize(s *Spec) error {
	if s.Kind != KindService {
		return errors.New("a model spec must be kind: service")
	}
	if s.Ready == nil {
		return errors.New("a model spec needs a ready check, so requests are sent only once it serves")
	}
	if md.Port == "" {
		if len(s.Ports) != 1 {
			return errors.New("port must name one of the spec's ports")
		}
		md.Port = s.Ports[0].Name
	}
	i := slices.IndexFunc(s.Ports, func(p Port) bool { return p.Name == md.Port })
	if i < 0 {
		return fmt.Errorf("port %q is not one of the spec's ports", md.Port)
	}
	if md.Slots < 0 || md.CtxPool < 0 || md.ContextLength < 0 || md.MaxOutputTokens < 0 {
		return errors.New("slots, ctx_pool, context_length and max_output_tokens must not be negative")
	}
	if md.DefaultReasoningLevel != "" && !slices.Contains(md.ReasoningLevels, md.DefaultReasoningLevel) {
		return fmt.Errorf("default_reasoning_level %q is not in reasoning_levels", md.DefaultReasoningLevel)
	}
	return nil
}

// submission turns a POST /jobs body that names a spec into the spec to run.
// Besides the name it may set only max_wait, on_miss, idempotency_key and
// labels (merged over the spec's).
func (ns NamedSpec) submission(req Spec) (Spec, error) {
	rest := req
	rest.Named, rest.MaxWait, rest.OnMiss, rest.IdempotencyKey, rest.Labels, rest.Spare = "", 0, "", "", nil, false
	if !reflect.ValueOf(rest).IsZero() {
		return Spec{}, fmt.Errorf("a submission of spec %q may set only max_wait, on_miss, idempotency_key and labels", ns.Name)
	}
	s := ns.Spec
	s.Named = ns.Name
	s.Spare = req.Spare
	if req.MaxWait != 0 {
		s.MaxWait = req.MaxWait
	}
	if req.OnMiss != "" {
		s.OnMiss = req.OnMiss
	}
	s.IdempotencyKey = req.IdempotencyKey
	if len(req.Labels) > 0 {
		s.Labels = maps.Clone(s.Labels)
		if s.Labels == nil {
			s.Labels = make(map[string]string, len(req.Labels))
		}
		maps.Copy(s.Labels, req.Labels)
	}
	return s, nil
}
