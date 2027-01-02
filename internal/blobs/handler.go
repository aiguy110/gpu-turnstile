package blobs

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// Handler serves the controller's store:
//
//	POST /blobs                  store the request body -> {digest, size}
//	GET  /blobs/sha256/{digest}  the blob (HEAD and Range too)
//
// Consumers use both with a known API key; nodes read with their node token.
type Handler struct {
	s       *Store
	isKey   func(token string) bool
	mayRead func(token, digest string) bool
	log     *slog.Logger
	mux     *http.ServeMux
}

// NewHandler serves s to the holders of API keys. mayRead reports whether a
// node token gives access to a blob.
func NewHandler(s *Store, isKey func(token string) bool, mayRead func(token, digest string) bool, log *slog.Logger) *Handler {
	h := &Handler{s: s, isKey: isKey, mayRead: mayRead, log: log, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /blobs", h.handleUpload)
	h.mux.HandleFunc("GET /blobs/sha256/{digest}", h.handleGet)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

func (h *Handler) handleUpload(w http.ResponseWriter, r *http.Request) {
	if !h.isKey(bearer(r)) {
		refuse(w, http.StatusUnauthorized, "uploading requires a known API key (Authorization: Bearer ...)")
		return
	}
	if free, err := node.DiskFree(h.s.files); err == nil && r.ContentLength > 0 && uint64(r.ContentLength) >= free {
		refuse(w, http.StatusInsufficientStorage, "not enough disk space on the server")
		return
	}
	b, err := h.s.Create()
	if err != nil {
		h.fail(w, err)
		return
	}
	defer b.Close()
	body := &bodyReader{r: r.Body}
	if _, err := io.Copy(b, body); err != nil {
		if body.err != nil {
			refuse(w, http.StatusBadRequest, "read upload: "+err.Error())
			return
		}
		h.fail(w, err)
		return
	}
	digest, err := b.Commit("")
	if err != nil {
		h.fail(w, err)
		return
	}
	h.log.Info("blob stored", "digest", digest, "size", b.Size())
	writeJSON(w, http.StatusCreated, struct {
		Digest string `json:"digest"`
		Size   int64  `json:"size"`
	}{digest, b.Size()})
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	digest := Prefix + r.PathValue("digest")
	if tok := bearer(r); !h.isKey(tok) && !h.mayRead(tok, digest) {
		writeError(w, http.StatusUnauthorized, "reading a blob requires a known API key or the token of a node that may have it")
		return
	}
	if !ValidDigest(digest) {
		writeError(w, http.StatusBadRequest, "a digest is 64 lower-case hex digits")
		return
	}
	// A caller that finds the blob is about to submit a job with it.
	ok, err := h.s.Use(digest)
	if err != nil {
		h.fail(w, err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "no such blob")
		return
	}
	f, err := os.Open(h.s.Path(digest))
	if err != nil {
		h.fail(w, err)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", `"`+digest+`"`)
	http.ServeContent(w, r, "", time.Time{}, f)
}

func (h *Handler) fail(w http.ResponseWriter, err error) {
	h.log.Error("blob store", "err", err)
	code := http.StatusInternalServerError
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		code = http.StatusInsufficientStorage
	}
	refuse(w, code, err.Error())
}

// bodyReader remembers a read error, to tell it from a failed write.
type bodyReader struct {
	r   io.Reader
	err error
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && err != io.EOF {
		b.err = err
	}
	return n, err
}

func bearer(r *http.Request) string {
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return strings.TrimSpace(tok)
}

// refuse answers without waiting for the rest of the request body.
func refuse(w http.ResponseWriter, code int, msg string) {
	http.NewResponseController(w).SetReadDeadline(time.Now())
	writeError(w, code, msg)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
