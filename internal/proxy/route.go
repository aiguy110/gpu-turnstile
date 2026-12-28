package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/router"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// charsPerToken is the deliberately pessimistic chars→tokens ratio used for
// context budgeting (real tokenizers average ~3.5–4 chars/token on English and
// code, so this overestimates).
const charsPerToken = 3

// perMessageTokens covers chat-template overhead (role markers etc.) per message.
const perMessageTokens = 8

// routeResult is what the proxy learned from a request body before acquiring.
type routeResult struct {
	model     types.Model // the model (named spec) that serves the request
	alias     types.Model // virtual name the client used, "" if none
	body      []byte      // the body to forward
	ctxTokens int         // estimated prompt + max_tokens, 0 = unknown

	virtual types.VirtualModelCfg // alias's settings, zero without one
	spec    jobs.NamedSpec        // model's spec; unusable with clusterErr
	// clusterErr is why no model job can serve the model: it has no valid
	// spec. An upstream still may.
	clusterErr *requestError
}

// route finds the request's model, applies virtual-model rewriting and
// injection, names the model as its server expects, and estimates the
// request's context. The body is forwarded byte-identical when nothing
// changes.
func (h *Handler) route(buf []byte) (routeResult, *requestError) {
	rt := routeResult{body: buf}
	var body map[string]any
	dec := json.NewDecoder(bytes.NewReader(buf))
	dec.UseNumber()
	if err := dec.Decode(&body); err != nil || body == nil {
		return rt, &requestError{status: http.StatusBadRequest, typ: "invalid_request_error",
			msg: "the request body must be a JSON object naming a model"}
	}
	name, _ := body["model"].(string)
	if name == "" {
		return rt, &requestError{status: http.StatusBadRequest, typ: "invalid_request_error", param: "model",
			msg: "model is required"}
	}
	rt.model = types.Model(name)
	rewrite := false
	vm, isVirtual := h.routing.Virtual[rt.model]
	if isVirtual {
		rt.alias, rt.model, rt.virtual = rt.model, vm.Backend, vm
		if len(vm.Inject) > 0 {
			deepMerge(body, normalize(vm.Inject).(map[string]any))
		}
		rewrite = true
	}
	ns, err := h.models.Spec(rt.model)
	limit := 0
	switch {
	case errors.Is(err, router.ErrUnknownModel):
		rt.clusterErr = &requestError{status: http.StatusNotFound, typ: "invalid_request_error", param: "model",
			code: "model_not_found", msg: fmt.Sprintf("the model %q does not exist", name)}
	case err != nil:
		rt.clusterErr = &requestError{status: http.StatusInternalServerError, typ: "server_error", msg: err.Error()}
	default:
		rt.spec, limit = ns, ns.Model.CtxPool
		if served := ns.Model.ServedName; served != name {
			body["model"] = served
			rewrite = true
		}
	}
	if rewrite {
		out, err := json.Marshal(body)
		if err != nil {
			return rt, &requestError{status: http.StatusBadRequest, typ: "invalid_request_error", msg: err.Error()}
		}
		rt.body = out
	}

	if vm.MaxCtx > 0 {
		limit = vm.MaxCtx
	}
	if limit <= 0 {
		return rt, nil
	}
	prompt := estimatePromptTokens(body)
	maxTok := requestedMaxTokens(body)
	if maxTok <= 0 {
		maxTok = vm.DefaultMaxTokens
	}
	if maxTok <= 0 {
		maxTok = max(limit-prompt, 0) // unbounded: budget the rest of the context
	}
	if vm.MaxCtx > 0 && prompt+maxTok > vm.MaxCtx {
		return rt, &requestError{status: http.StatusBadRequest, typ: "invalid_request_error", param: "messages",
			code: "context_length_exceeded",
			msg: fmt.Sprintf("estimated %d prompt tokens + %d max_tokens exceeds %s's context of %d tokens",
				prompt, maxTok, rt.alias, vm.MaxCtx)}
	}
	rt.ctxTokens = prompt + maxTok
	return rt, nil
}

// estimatePromptTokens is ceil(chars/3) over message contents, tool
// definitions, and prompt/input, plus a fixed per-message template overhead.
func estimatePromptTokens(body map[string]any) int {
	chars, msgs := 0, 0
	if list, ok := body["messages"].([]any); ok {
		for _, m := range list {
			msg, ok := m.(map[string]any)
			if !ok {
				continue
			}
			msgs++
			chars += len(contentText(msg["content"]))
			if rc, ok := msg["reasoning_content"].(string); ok {
				chars += len(rc)
			}
			if calls, ok := msg["tool_calls"]; ok {
				raw, _ := json.Marshal(calls)
				chars += len(raw)
			}
		}
	}
	for _, k := range []string{"tools", "functions"} {
		if v, ok := body[k]; ok {
			raw, _ := json.Marshal(v)
			chars += len(raw)
		}
	}
	for _, k := range []string{"prompt", "input"} {
		if v, ok := body[k]; ok && v != nil {
			chars += len(contentText(v))
		}
	}
	return (chars+charsPerToken-1)/charsPerToken + msgs*perMessageTokens
}

// requestedMaxTokens reads max_tokens, max_completion_tokens, or n_predict.
func requestedMaxTokens(body map[string]any) int {
	for _, k := range []string{"max_tokens", "max_completion_tokens", "n_predict"} {
		var v int64
		switch n := body[k].(type) {
		case json.Number: // from the client body
			v, _ = n.Int64()
		case int: // from YAML inject
			v = int64(n)
		case float64:
			v = int64(n)
		}
		if v > 0 {
			return int(v)
		}
	}
	return 0
}

// deepMerge copies src into dst; nested objects merge, everything else in src
// replaces dst's value.
func deepMerge(dst, src map[string]any) {
	for k, v := range src {
		sv, sok := v.(map[string]any)
		dv, dok := dst[k].(map[string]any)
		if sok && dok {
			deepMerge(dv, sv)
			continue
		}
		dst[k] = v
	}
}

// normalize deep-copies YAML-decoded values into JSON-shaped ones
// (map[any]any → map[string]any) so they marshal and merge cleanly.
func normalize(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, x := range t {
			out[k] = normalize(x)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(t))
		for k, x := range t {
			out[fmt.Sprint(k)] = normalize(x)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, x := range t {
			out[i] = normalize(x)
		}
		return out
	default:
		return v
	}
}
