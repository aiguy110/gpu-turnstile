package proxy

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Catalog rows follow the OpenAI model object, plus the top-level metadata
// OpenAI-compatible clients read for discovery (context_length,
// max_output_tokens, input_modalities, reasoning, supported_reasoning_levels,
// metadata.display_name). turnstile's own state sits under "turnstile".
type modelRow struct {
	ID                       types.Model    `json:"id"`
	Object                   string         `json:"object"`
	Created                  int64          `json:"created"`
	OwnedBy                  string         `json:"owned_by"`
	ContextLength            int            `json:"context_length,omitempty"`
	MaxOutputTokens          int            `json:"max_output_tokens,omitempty"`
	InputModalities          []string       `json:"input_modalities,omitempty"`
	Reasoning                *bool          `json:"reasoning,omitempty"`
	SupportedReasoningLevels []string       `json:"supported_reasoning_levels,omitempty"`
	DefaultReasoningLevel    string         `json:"default_reasoning_level,omitempty"`
	Metadata                 *modelMetadata `json:"metadata,omitempty"`
	Turnstile                modelState     `json:"turnstile"`
}

type modelMetadata struct {
	DisplayName string `json:"display_name"`
}

// modelState is the model's state on the GPU (router.State): "cold" (no
// job), "queued" (job waiting for the GPU or its image), "loading" (job
// running, not yet serving) or "ready"; "upstream" for a model that only
// upstream providers have.
type modelState struct {
	State string `json:"state"`
	// Warm is true while the model's job runs (loading or ready).
	Warm bool `json:"warm"`
	// Backend is the real model a virtual model maps onto.
	Backend types.Model `json:"backend,omitempty"`
	// Upstreams are the providers a request for the model may go to, if it
	// allows that.
	Upstreams []string `json:"upstreams,omitempty"`
	// VRAMMB is the GPU memory the model's spec declares (0 = it holds the
	// GPU alone).
	VRAMMB int `json:"vram_mb,omitempty"`
	// ReadyInS estimates the seconds until the model serves: 0 when ready,
	// from its last observed start-to-ready time otherwise (not counting the
	// wait for the GPU or an image pull); absent when unknown.
	ReadyInS *int `json:"ready_in_s,omitempty"`
}

// isCatalogPath reports whether path is the model list or one model in it.
func isCatalogPath(path string) bool {
	return path == "/v1/models" || strings.HasPrefix(path, "/v1/models/")
}

// serveCatalog answers GET /v1/models and GET /v1/models/{id} from the named
// specs and the router's state. It never queues and never contacts a model,
// so it answers while the GPU is busy.
func (h *Handler) serveCatalog(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeRequestError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rows, err := h.catalogRows()
	if err != nil {
		h.log.Warn("proxy: list model specs", "err", err)
	}
	w.Header().Set("Content-Type", "application/json")
	if id, one := strings.CutPrefix(r.URL.Path, "/v1/models/"); one {
		for _, row := range rows {
			if string(row.ID) == id {
				json.NewEncoder(w).Encode(row)
				return
			}
		}
		writeRequestError(w, http.StatusNotFound, "model "+id+" not found")
		return
	}
	json.NewEncoder(w).Encode(struct {
		Object string     `json:"object"`
		Data   []modelRow `json:"data"`
	}{"list", rows})
}

// catalogRows lists the real models (named specs with a model block, and
// models that exist only upstream) by name, then the virtual ones whose
// backend is among them. An unreadable specs directory is returned as an error
// beside the rows it could read.
func (h *Handler) catalogRows() ([]modelRow, error) {
	specs, err := h.models.Models()
	rows := make([]modelRow, 0, len(specs)+len(h.routing.Virtual))
	backends := make(map[types.Model]modelRow, len(specs))
	levels := make(map[types.Model]*jobs.Model, len(specs))
	for _, ns := range specs {
		name := types.Model(ns.Name)
		backends[name], levels[name] = h.modelRow(name, ns), ns.Model
		rows = append(rows, backends[name])
	}
	for name, um := range h.routing.UpstreamModels {
		if _, ok := backends[name]; !ok {
			backends[name], levels[name] = h.upstreamRow(name, um), &jobs.Model{}
			rows = append(rows, backends[name])
		}
	}
	real := len(rows)
	sortRows(rows)
	for name, v := range h.routing.Virtual {
		row, ok := backends[v.Backend]
		if !ok {
			continue // its backend serves nothing: the alias would 404
		}
		m := levels[v.Backend]
		row.ID = name
		row.Turnstile.Backend = v.Backend
		row.Metadata = nil
		if v.DisplayName != "" {
			row.Metadata = &modelMetadata{DisplayName: v.DisplayName}
		}
		if v.MaxCtx > 0 && (row.ContextLength == 0 || v.MaxCtx < row.ContextLength) {
			row.ContextLength = v.MaxCtx
		}
		if row.MaxOutputTokens > row.ContextLength && row.ContextLength > 0 {
			row.MaxOutputTokens = row.ContextLength
		}
		if v.Reasoning != nil {
			setReasoning(&row, *v.Reasoning, m.ReasoningLevels, m.DefaultReasoningLevel)
		}
		rows = append(rows, row)
	}
	sortRows(rows[real:])
	return rows, err
}

// upstreamRow is the row of a model that exists only upstream.
func (h *Handler) upstreamRow(name types.Model, um types.UpstreamModelCfg) modelRow {
	return h.rowOf(name, &jobs.Model{
		DisplayName: um.DisplayName, ContextLength: um.ContextLength, MaxOutputTokens: um.MaxOutputTokens,
		Vision: um.Vision, Reasoning: um.Reasoning,
	}, modelState{State: "upstream", Upstreams: h.upstreamsOf(name)})
}

func (h *Handler) modelRow(name types.Model, ns jobs.NamedSpec) modelRow {
	return h.rowOf(name, ns.Model, h.stateOf(name, ns))
}

func (h *Handler) rowOf(name types.Model, m *jobs.Model, state modelState) modelRow {
	row := modelRow{
		ID: name, Object: "model", Created: h.created, OwnedBy: "turnstile",
		ContextLength:   m.ContextLength,
		MaxOutputTokens: m.MaxOutputTokens,
		Turnstile:       state,
	}
	if row.ContextLength == 0 && m.CtxPool > 0 {
		row.ContextLength = m.CtxPool / max(m.Slots, 1)
	}
	if m.DisplayName != "" {
		row.Metadata = &modelMetadata{DisplayName: m.DisplayName}
	}
	if m.Vision != nil {
		row.InputModalities = []string{"text"}
		if *m.Vision {
			row.InputModalities = append(row.InputModalities, "image")
		}
	}
	if m.Reasoning != nil {
		setReasoning(&row, *m.Reasoning, m.ReasoningLevels, m.DefaultReasoningLevel)
	}
	return row
}

func setReasoning(row *modelRow, on bool, levels []string, def string) {
	row.Reasoning = &on
	row.SupportedReasoningLevels, row.DefaultReasoningLevel = nil, ""
	if on {
		row.SupportedReasoningLevels, row.DefaultReasoningLevel = levels, def
	}
}

func (h *Handler) stateOf(name types.Model, ns jobs.NamedSpec) modelState {
	state, readyIn := h.models.State(name)
	return modelState{State: state, Warm: state == "loading" || state == "ready", VRAMMB: packedVRAM(ns),
		ReadyInS: readyIn, Upstreams: h.upstreamsOf(name)}
}

func (h *Handler) upstreamsOf(name types.Model) []string {
	var out []string
	for _, at := range h.routing.UpstreamModels[name].At {
		out = append(out, at.Upstream)
	}
	return out
}

// packedVRAM is the GPU memory ns's job is packed with, 0 when it holds the
// GPU alone.
func packedVRAM(ns jobs.NamedSpec) int {
	if s := ns.Spec.Sharing; s == jobs.SharingShareable || s == "" { // "" with vram_mb defaults to shareable
		return ns.Spec.Resources.VRAMMB
	}
	return 0
}

func sortRows(rows []modelRow) {
	sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
}

// writeRequestError writes an OpenAI-style invalid_request_error.
func writeRequestError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": msg, "type": "invalid_request_error"}})
}
