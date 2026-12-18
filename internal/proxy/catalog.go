package proxy

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"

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

// modelState is the model's state on the GPU. State is "cold" (not resident),
// "loading" (resident, first request still running) or "ready".
type modelState struct {
	State string `json:"state"`
	// Warm is true while the model is resident (loading or ready).
	Warm bool `json:"warm"`
	// Backend is the real model a virtual model maps onto.
	Backend types.Model `json:"backend,omitempty"`
	// ReadyInS is 0 when ready; unknown (absent) otherwise.
	ReadyInS *int `json:"ready_in_s,omitempty"`
}

// isCatalogPath reports whether path is the model list or one model in it.
func isCatalogPath(path string) bool {
	return path == "/v1/models" || strings.HasPrefix(path, "/v1/models/")
}

// serveCatalog answers GET /v1/models and GET /v1/models/{id} from the
// configuration and the scheduler's lock-free warm state. It never queues and
// never contacts the upstream, so it answers while the GPU is busy.
func (h *Handler) serveCatalog(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeRequestError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rows := h.catalogRows()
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

// catalogRows lists the real models sorted by name, then the virtual ones.
func (h *Handler) catalogRows() []modelRow {
	warm := h.sched.Warm()
	rows := make([]modelRow, 0, len(h.routing.Models)+len(h.routing.Virtual))
	for name, m := range h.routing.Models {
		rows = append(rows, h.modelRow(name, m, warm))
	}
	sortRows(rows)
	real := len(rows)
	for name, v := range h.routing.Virtual {
		m := h.routing.Models[v.Backend]
		row := h.modelRow(name, m, warm)
		row.Turnstile = stateOf(v.Backend, warm)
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
	return rows
}

func (h *Handler) modelRow(name types.Model, m types.ModelCfg, warm types.WarmState) modelRow {
	row := modelRow{
		ID: name, Object: "model", Created: h.created, OwnedBy: "turnstile",
		ContextLength:   m.ContextLength,
		MaxOutputTokens: m.MaxOutputTokens,
		Turnstile:       stateOf(name, warm),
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

func stateOf(name types.Model, warm types.WarmState) modelState {
	switch {
	case warm.Model != name:
		return modelState{State: "cold"}
	case !warm.Loaded:
		return modelState{State: "loading", Warm: true}
	default:
		return modelState{State: "ready", Warm: true, ReadyInS: new(0)}
	}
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
