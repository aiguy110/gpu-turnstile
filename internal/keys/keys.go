// Package keys implements types.KeyStore, and the admin password and sessions
// that guard changes to it, in one SQLite database.
//
// Keys come from two places: the config file, read at startup, and the
// database, where minted keys live. The database holds only SHA-256 hashes, so
// a minted secret is shown once and cannot be recovered. Revocations are
// recorded there for both kinds: a revoked config key stays dead although the
// file still names it. Every lookup reads the database, so changes made by
// another process (turnstile admin) apply at once.
package keys

import (
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// secretPrefix is prepended to every minted secret. Callers present the whole
// string (prefix included) as the bearer token.
const secretPrefix = "tk-"

// idLen is how many hex digits of a key's hash make up its ID.
const idLen = 12

// ErrNotFound is returned by Revoke when no live key has the ID.
var ErrNotFound = errors.New("no key with this id")

// ErrInvalid wraps what Mint rejects about a requested key.
var ErrInvalid = errors.New("invalid key")

// Store is the key database plus the keys of the config file.
type Store struct {
	db     *sql.DB
	config map[string]types.KeyInfo // by hash
	anon   types.Priority
	log    *slog.Logger

	verify sync.Mutex // one password hash at a time
}

const schema = `
CREATE TABLE IF NOT EXISTS keys (
  hash         TEXT PRIMARY KEY,
  suffix       TEXT NOT NULL,
  name         TEXT NOT NULL,
  priority     INTEGER NOT NULL,
  max_wait     INTEGER NOT NULL,
  min_max_wait INTEGER NOT NULL,
  upstream     TEXT NOT NULL,
  created      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS revoked (
  hash TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  at   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS admin (
  id       INTEGER PRIMARY KEY CHECK (id = 1),
  password TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
  hash    TEXT PRIMARY KEY,
  expires INTEGER NOT NULL
);`

// Open opens (creating if needed) the database at path. seed holds the config
// file's keys; entries without a secret are skipped, since nothing can present
// them.
func Open(path string, seed []types.KeyInfo, anon types.Priority, log *slog.Logger) (*Store, error) {
	if log == nil {
		log = slog.Default()
	}
	// SQLite would create it world-readable; its side files copy this mode.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()
	// synchronous(FULL): a revocation must survive a power failure.
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{db: db, config: make(map[string]types.KeyInfo, len(seed)), anon: anon, log: log}
	for _, k := range seed {
		if k.Key == "" {
			continue
		}
		hash := hashOf(k.Key)
		k.ID, k.Suffix, k.FromConfig, k.Key = hash[:idLen], suffixOf(k.Key), true, ""
		s.config[hash] = k
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func hashOf(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// suffixOf is the part of a secret that listings show. A short, hand-picked
// secret gets none: four characters would be too much of it.
func suffixOf(secret string) string {
	if len(secret) < 16 {
		return ""
	}
	return secret[len(secret)-4:]
}

const columns = `hash, suffix, name, priority, max_wait, min_max_wait, upstream, created`

func scan(row interface{ Scan(...any) error }) (hash string, k types.KeyInfo, err error) {
	var created int64
	err = row.Scan(&hash, &k.Suffix, &k.Name, &k.Priority, &k.MaxWaitSeconds, &k.MinMaxWaitSeconds, &k.Upstream, &created)
	if err == nil {
		k.ID, k.Created = hash[:idLen], time.Unix(0, created)
	}
	return hash, k, err
}

// Lookup resolves a raw secret to its identity. An empty, unknown or revoked
// key is not found, and neither is any key while the database cannot tell
// whether it was revoked.
func (s *Store) Lookup(secret string) (types.KeyInfo, bool) {
	if secret == "" {
		return types.KeyInfo{}, false
	}
	hash := hashOf(secret)
	if k, ok := s.config[hash]; ok {
		var revoked bool
		if err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM revoked WHERE hash = ?)`, hash).Scan(&revoked); err != nil {
			s.log.Error("look up key", "name", k.Name, "err", err)
			return types.KeyInfo{}, false
		}
		if revoked {
			return types.KeyInfo{}, false
		}
		return k, true
	}
	_, k, err := scan(s.db.QueryRow(`SELECT `+columns+` FROM keys WHERE hash = ?`, hash))
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			s.log.Error("look up key", "err", err)
		}
		return types.KeyInfo{}, false
	}
	return k, true
}

// AnonymousPriority returns the configured tier for unknown/missing keys.
func (s *Store) AnonymousPriority() types.Priority { return s.anon }

// Mint stores a new key with want's name, priority, waits and upstream policy,
// and returns it with its secret. Names are labels, not identities: a second
// key of the same name lets a client be moved over before the first is revoked.
func (s *Store) Mint(want types.KeyInfo) (types.KeyInfo, error) {
	k := types.KeyInfo{
		Name: strings.TrimSpace(want.Name), Priority: want.Priority,
		MaxWaitSeconds: want.MaxWaitSeconds, MinMaxWaitSeconds: want.MinMaxWaitSeconds, Upstream: want.Upstream,
		Created: time.Now(),
	}
	switch {
	case k.Name == "":
		return types.KeyInfo{}, fmt.Errorf("%w: name is required", ErrInvalid)
	case k.MaxWaitSeconds < 0 || k.MinMaxWaitSeconds < 0:
		return types.KeyInfo{}, fmt.Errorf("%w: max_wait and min_max_wait must be >= 0", ErrInvalid)
	case !types.ValidKeyUpstream(k.Upstream):
		return types.KeyInfo{}, fmt.Errorf("%w: upstream must be %s, %s or %s", ErrInvalid,
			types.UpstreamNever, types.UpstreamAllow, types.UpstreamForbid)
	}
	k.Key = secretPrefix + randomToken()
	hash := hashOf(k.Key)
	k.ID, k.Suffix = hash[:idLen], suffixOf(k.Key)
	_, err := s.db.Exec(`INSERT INTO keys (`+columns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		hash, k.Suffix, k.Name, k.Priority, k.MaxWaitSeconds, k.MinMaxWaitSeconds, k.Upstream, k.Created.UnixNano())
	if err != nil {
		return types.KeyInfo{}, err
	}
	return k, nil
}

// randomToken is 256 random bits, url-safe.
func randomToken() string {
	b := make([]byte, 32)
	rand.Read(b) // never fails
	return base64.RawURLEncoding.EncodeToString(b)
}

// live returns every key that is not revoked, by hash.
func (s *Store) live() (map[string]types.KeyInfo, error) {
	out := make(map[string]types.KeyInfo)
	rows, err := s.db.Query(`SELECT ` + columns + ` FROM keys`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		hash, k, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out[hash] = k
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for hash, k := range s.config {
		out[hash] = k
	}
	revoked, err := s.db.Query(`SELECT hash FROM revoked`)
	if err != nil {
		return nil, err
	}
	defer revoked.Close()
	for revoked.Next() {
		var hash string
		if err := revoked.Scan(&hash); err != nil {
			return nil, err
		}
		delete(out, hash)
	}
	return out, revoked.Err()
}

// List returns every live key without its secret, by name, then age.
func (s *Store) List() []types.KeyInfo {
	live, err := s.live()
	if err != nil {
		s.log.Error("list keys", "err", err)
		return nil
	}
	out := make([]types.KeyInfo, 0, len(live))
	for _, k := range live {
		out = append(out, k)
	}
	slices.SortFunc(out, func(a, b types.KeyInfo) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), a.Created.Compare(b.Created), cmp.Compare(a.ID, b.ID))
	})
	return out
}

// Revoke ends the key with this ID for good and returns what it was.
func (s *Store) Revoke(id string) (types.KeyInfo, error) {
	live, err := s.live()
	if err != nil {
		return types.KeyInfo{}, err
	}
	for hash, k := range live {
		if k.ID != id {
			continue
		}
		tx, err := s.db.Begin()
		if err != nil {
			return k, err
		}
		defer tx.Rollback()
		if _, err := tx.Exec(`INSERT OR IGNORE INTO revoked (hash, name, at) VALUES (?, ?, ?)`, hash, k.Name, time.Now().UnixNano()); err != nil {
			return k, err
		}
		if _, err := tx.Exec(`DELETE FROM keys WHERE hash = ?`, hash); err != nil {
			return k, err
		}
		return k, tx.Commit()
	}
	return types.KeyInfo{}, ErrNotFound
}
