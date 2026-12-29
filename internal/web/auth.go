package web

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/keys"
)

const sessionCookie = "turnstile_session"

// Each address may guess the admin password this often.
const (
	loginAttempts = 5
	loginWindow   = time.Minute
)

// attempts counts recent logins per client address.
type attempts struct {
	mu sync.Mutex
	by map[string]attempt
}

type attempt struct {
	n     int
	since time.Time
}

// take counts one attempt and reports whether it may go ahead.
func (a *attempts) take(addr string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, v := range a.by {
		if now.Sub(v.since) >= loginWindow {
			delete(a.by, k)
		}
	}
	v, ok := a.by[addr]
	if !ok {
		v.since = now
	}
	v.n++
	a.by[addr] = v
	return v.n <= loginAttempts
}

func (a *attempts) reset(addr string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.by, addr)
}

// admin wraps a handler that needs an admin session. Requests that change
// something must also come from the console's own origin: the browser sends the
// cookie along from other ports of this host.
func (h *Handler) admin(next http.HandlerFunc) http.HandlerFunc {
	return h.sameOrigin(func(w http.ResponseWriter, r *http.Request) {
		if !h.isAdmin(r) {
			h.writeError(w, http.StatusUnauthorized, "admin login required")
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		next(w, r)
	})
}

func (h *Handler) sameOrigin(next http.HandlerFunc) http.HandlerFunc {
	csrf := http.NewCrossOriginProtection()
	return func(w http.ResponseWriter, r *http.Request) {
		if err := csrf.Check(r); err != nil {
			h.writeError(w, http.StatusForbidden, "cross-origin request refused")
			return
		}
		next(w, r)
	}
}

func (h *Handler) isAdmin(r *http.Request) bool {
	c, err := r.Cookie(sessionCookie)
	return err == nil && h.ks.ValidSession(c.Value)
}

// handleSession tells the console whether to offer a login.
func (h *Handler) handleSession(w http.ResponseWriter, r *http.Request) {
	configured, err := h.ks.HasAdminPassword()
	if err != nil {
		h.log.Error("read admin password", "err", err)
		h.writeError(w, http.StatusInternalServerError, "key database unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	h.writeJSON(w, http.StatusOK, map[string]bool{"admin": h.isAdmin(r), "password_set": configured})
}

func (h *Handler) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	addr, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		addr = r.RemoteAddr
	}
	if !h.logins.take(addr, time.Now()) {
		h.writeError(w, http.StatusTooManyRequests, "too many attempts; wait a minute")
		return
	}
	token, err := h.ks.Login(req.Password)
	switch {
	case errors.Is(err, keys.ErrNoPassword):
		h.writeError(w, http.StatusConflict, "no admin password is set; run turnstile admin passwd on the server")
		return
	case errors.Is(err, keys.ErrWrongPassword):
		h.log.Warn("admin login failed", "remote", addr)
		h.writeError(w, http.StatusUnauthorized, "wrong password")
		return
	case err != nil:
		h.log.Error("admin login", "err", err)
		h.writeError(w, http.StatusInternalServerError, "could not log in")
		return
	}
	h.logins.reset(addr)
	h.log.Info("admin login", "remote", addr)
	http.SetCookie(w, newCookie(r, token, int(keys.SessionTTL.Seconds())))
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleLogout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(sessionCookie); err == nil {
		if err := h.ks.Logout(c.Value); err != nil {
			h.log.Error("admin logout", "err", err)
			h.writeError(w, http.StatusInternalServerError, "could not log out")
			return
		}
	}
	http.SetCookie(w, newCookie(r, "", -1))
	w.WriteHeader(http.StatusNoContent)
}

func newCookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name: sessionCookie, Value: value, Path: "/", MaxAge: maxAge,
		HttpOnly: true, SameSite: http.SameSiteStrictMode,
		Secure: r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https"),
	}
}
