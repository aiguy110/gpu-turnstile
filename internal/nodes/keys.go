package nodes

import (
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
)

// A node that reaches the controller over iroh proves who it is with a key of
// its own, which the controller learned when the node used its invite. The
// commands `turnstile admin invite` and `revoke-node` write here while the
// server runs, so it looks everything up when needed.

const keysSchema = `
CREATE TABLE IF NOT EXISTS node_keys (
  name        TEXT PRIMARY KEY,
  endpoint_id TEXT NOT NULL UNIQUE,
  joined      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS invites (
  token_hash TEXT PRIMARY KEY,
  name       TEXT NOT NULL,
  expires    INTEGER NOT NULL,
  used_by    TEXT NOT NULL DEFAULT ''
);`

func inviteHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Invite returns a one-time token with which the node called name can join
// until expires. It replaces earlier ones for that name.
func (r *Registry) Invite(name string, expires time.Time) (token string, err error) {
	token = rand.Text()
	tx, err := r.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM invites WHERE name = ? OR expires <= ?`, name, time.Now().UnixNano()); err != nil {
		return "", err
	}
	if _, err := tx.Exec(`INSERT INTO invites (token_hash,name,expires) VALUES (?,?,?)`, inviteHash(token), name, expires.UnixNano()); err != nil {
		return "", err
	}
	return token, tx.Commit()
}

// Join records the key id for the node that token invites, in place of any it
// had. The same key may use its token again, in case the answer got lost. The
// error is tunnel.ErrBadInvite for a token that is not valid.
func (r *Registry) Join(token, id string, now time.Time) (name string, err error) {
	tx, err := r.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	err = tx.QueryRow(`UPDATE invites SET used_by = ?
		WHERE token_hash = ? AND expires > ? AND used_by IN ('', ?)
		AND NOT EXISTS (SELECT 1 FROM node_keys WHERE endpoint_id = ? AND name != invites.name)
		RETURNING name`, id, inviteHash(token), now.UnixNano(), id, id).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", tunnel.ErrBadInvite
	}
	if err != nil {
		return "", err
	}
	if _, err := tx.Exec(`INSERT INTO node_keys (name,endpoint_id,joined) VALUES (?,?,?)
		ON CONFLICT(name) DO UPDATE SET endpoint_id = excluded.endpoint_id, joined = excluded.joined`,
		name, id, now.UnixNano()); err != nil {
		return "", err
	}
	return name, tx.Commit()
}

// NodeOfKey returns the node that has the key id.
func (r *Registry) NodeOfKey(id string) (name string, ok bool, err error) {
	err = r.db.QueryRow(`SELECT name FROM node_keys WHERE endpoint_id = ?`, id).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return name, err == nil, err
}

// RevokeKey forgets the key and any open invite of the node called name, and
// reports whether there was one.
func (r *Registry) RevokeKey(name string) (existed bool, err error) {
	tx, err := r.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	for _, table := range []string{"node_keys", "invites"} {
		res, err := tx.Exec(`DELETE FROM `+table+` WHERE name = ?`, name)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			existed = true
		}
	}
	return existed, tx.Commit()
}

// NodeOfKey is Registry.NodeOfKey for nodes that still exist.
func (h *Handler) NodeOfKey(id string) (name string, ok bool, err error) {
	name, ok, err = h.reg.NodeOfKey(id)
	if !ok || err != nil {
		return "", false, err
	}
	token, err := h.tokenOf(name)
	return name, token != nil, err
}

// Join admits the node that token invites under the key id and returns its
// node token.
func (h *Handler) Join(token, id string) (tunnel.JoinReply, error) {
	name, err := h.reg.Join(token, id, h.now())
	if err != nil {
		return tunnel.JoinReply{}, err
	}
	nodeToken, err := h.tokenOf(name)
	if err != nil {
		return tunnel.JoinReply{}, err
	}
	if nodeToken == nil {
		return tunnel.JoinReply{}, tunnel.ErrBadInvite
	}
	return tunnel.JoinReply{Node: name, Token: string(nodeToken)}, nil
}
