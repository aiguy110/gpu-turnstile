package nodes

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"github.com/aiguy110/gpu-turnstile/internal/hf"
)

// Linker returns a short-lived link that serves what source names, to anyone
// who has it.
type Linker func(ctx context.Context, source string) (string, error)

// SetLinker sets what GET /nodes/{name}/links/{digest} answers with.
func (h *Handler) SetLinker(l Linker) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.linker = l
}

// link is the reply to GET /nodes/{name}/links/{digest}.
type link struct {
	URL string `json:"url"`
}

// handleLink gives a node the link to an input of one of its jobs. Only what
// the controller's own desired state names is ever linked.
func (h *Handler) handleLink(w http.ResponseWriter, r *http.Request) {
	name, digest := r.PathValue("name"), r.PathValue("digest")
	if code, msg := h.check(name, r); code != 0 {
		writeError(w, code, msg)
		return
	}
	d, err := h.reg.Desired(name)
	if err != nil {
		h.log.Error("read desired state", "node", name, "err", err)
		writeError(w, http.StatusInternalServerError, "read desired state")
		return
	}
	source := ""
	for _, j := range d.Jobs {
		if i := slices.IndexFunc(j.Inputs, func(in JobInput) bool { return in.Digest == digest && in.Source != "" }); i >= 0 {
			source = j.Inputs[i].Source
		}
	}
	h.mu.Lock()
	linker := h.linker
	h.mu.Unlock()
	if source == "" || linker == nil {
		writeError(w, http.StatusNotFound, "no job of this node has such an input")
		return
	}
	url, err := linker(r.Context(), source)
	switch {
	case errors.Is(err, hf.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case err != nil:
		h.log.Warn("get a download link", "node", name, "source", source, "err", err)
		// The node asks again.
		writeError(w, http.StatusBadGateway, "get a download link: "+err.Error())
	default:
		writeJSON(w, http.StatusOK, link{URL: url})
	}
}
