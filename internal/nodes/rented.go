package nodes

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
)

// A rented node is a machine of a stranger, rented for a single job. It is
// added while the controller runs, and with its token or its iroh key it can
// use only its own part of the node API and read the inputs of its job. Its
// name and token say that they are a rented node's, so that they stay as
// restricted after the node is removed: to the rest of the API, another
// unknown token is an anonymous client.

// RentedPrefix starts the name and the token of every rented node, and the name
// of no configured one.
const RentedPrefix = "rented-"

const rentedSchema = `
CREATE TABLE IF NOT EXISTS rented (
  name  TEXT PRIMARY KEY,
  token TEXT NOT NULL
);`

// jobOf returns the only job that the node called name may have; ok is false
// for a node that is not rented.
func jobOf(name string) (job string, ok bool) { return strings.CutPrefix(name, RentedPrefix) }

// rentedNode returns the name of the rented node that token belongs, or once
// belonged, to; "" for any other token.
func rentedNode(token string) string {
	i := strings.LastIndexByte(token, '.')
	if i < 0 || !strings.HasPrefix(token, RentedPrefix) {
		return ""
	}
	return token[:i]
}

// AddRented adds a node for job and returns its name. It gets its token by
// joining with an Invite.
func (r *Registry) AddRented(job string) (name string, err error) {
	if job == "" || strings.ContainsAny(job, "/?#%") {
		return "", fmt.Errorf("invalid job ID %q", job)
	}
	name = RentedPrefix + job
	if _, err := r.db.Exec(`INSERT INTO rented (name,token) VALUES (?,?)`, name, name+"."+rand.Text()); err != nil {
		return "", fmt.Errorf("add rented node %s: %w", name, err)
	}
	return name, nil
}

// RemoveRented forgets everything about a rented node. Its token, key and
// invites are worthless from then on.
func (r *Registry) RemoveRented(name string) error {
	if _, ok := jobOf(name); !ok {
		return fmt.Errorf("node %q is not rented", name)
	}
	tx, err := r.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, table := range []string{"rented", "node_keys", "invites", "desired", "nodes"} {
		if _, err := tx.Exec(`DELETE FROM `+table+` WHERE name = ?`, name); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Rented returns the names of the rented nodes, sorted.
func (r *Registry) Rented() (names []string, err error) {
	rows, err := r.db.Query(`SELECT name FROM rented ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

func (r *Registry) rentedToken(name string) (token []byte, err error) {
	err = r.db.QueryRow(`SELECT token FROM rented WHERE name = ?`, name).Scan(&token)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return token, err
}

// Online reports whether a node has reported lately.
func (h *Handler) Online(name string) bool {
	rec, ok, err := h.reg.Get(name)
	if err != nil {
		h.log.Error("read node", "node", name, "err", err)
		return false
	}
	return ok && h.status(rec, h.now()) == StatusOnline
}

// A stranger's machine may send no more than this of one attempt's log, and of
// its outputs or checkpoint at a time.
const (
	rentedLogMax   = 256 << 20
	rentedFilesMax = 4 << 30
)

// RemoveRented is Registry.RemoveRented, and ends the node's desired-state
// stream.
func (h *Handler) RemoveRented(name string) error {
	if err := h.reg.RemoveRented(name); err != nil {
		return err
	}
	h.wake(h.streams, name)
	h.wake(h.watchers, name)
	return nil
}

// Guard keeps rented nodes from everything in api but what their job needs. It
// belongs around the whole API, whichever way requests come in. They are known
// by their iroh key or else by their token; a request with neither is as
// anonymous as any other.
func (h *Handler) Guard(api http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := tunnel.NodeOf(r.Context())
		if _, rented := jobOf(name); !rented {
			name = rentedNode(bearer(r))
		}
		if name == "" {
			api.ServeHTTP(w, r)
			return
		}
		if code, msg := h.check(name, r); code != 0 {
			h.refuse(w, code, msg)
			return
		}
		rest, isNode := strings.CutPrefix(r.URL.Path, "/nodes/")
		as, _, _ := strings.Cut(rest, "/")
		// The blob handler asks MayRead.
		if !(isNode && as == name) && !strings.HasPrefix(r.URL.Path, "/blobs/sha256/") {
			h.refuse(w, http.StatusForbidden, "a rented node can use only the node API for its own job")
			return
		}
		api.ServeHTTP(w, r)
	})
}

// MayRead reports whether token belongs to a node that may read the blob
// digest: any configured one, or a rented one whose job has it as an input.
func (h *Handler) MayRead(token, digest string) bool {
	name := rentedNode(token)
	if name == "" {
		return h.IsNodeToken(token)
	}
	want, err := h.tokenOf(name)
	var d Desired
	if err == nil && sameToken(token, want) {
		d, err = h.reg.Desired(name)
	}
	if err != nil {
		h.log.Error("look up rented node", "node", name, "err", err)
		return false
	}
	return slices.ContainsFunc(d.Jobs, func(j DesiredJob) bool {
		return slices.ContainsFunc(j.Inputs, func(in JobInput) bool { return in.Digest == digest })
	})
}
