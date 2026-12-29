package keys

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

// MinPasswordLen is the shortest admin password SetAdminPassword accepts.
const MinPasswordLen = 12

// SessionTTL is how long a login lasts.
const SessionTTL = 30 * 24 * time.Hour

// pbkdf2Iterations follows OWASP's advice for PBKDF2-HMAC-SHA256.
const pbkdf2Iterations = 600_000

var (
	// ErrNoPassword is returned by Login while no admin password is set.
	ErrNoPassword = errors.New("no admin password is set")
	// ErrWrongPassword is returned by Login.
	ErrWrongPassword = errors.New("wrong password")
)

// SetAdminPassword replaces the admin password and ends every session.
func (s *Store) SetAdminPassword(password string) error {
	if utf8.RuneCountInString(password) < MinPasswordLen {
		return fmt.Errorf("the admin password needs at least %d characters", MinPasswordLen)
	}
	salt := make([]byte, 16)
	rand.Read(salt) // never fails
	sum, err := pbkdf2.Key(sha256.New, password, salt, pbkdf2Iterations, sha256.Size)
	if err != nil {
		return err
	}
	stored := fmt.Sprintf("pbkdf2-sha256 %d %s %s", pbkdf2Iterations,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(sum))
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO admin (id, password) VALUES (1, ?)
		ON CONFLICT (id) DO UPDATE SET password = excluded.password`, stored); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM sessions`); err != nil {
		return err
	}
	return tx.Commit()
}

// HasAdminPassword reports whether anyone can log in.
func (s *Store) HasAdminPassword() (bool, error) {
	var ok bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM admin)`).Scan(&ok)
	return ok, err
}

// Login checks the admin password and starts a session.
func (s *Store) Login(password string) (token string, err error) {
	// Serialized, so that guessing cannot take more than one CPU.
	s.verify.Lock()
	defer s.verify.Unlock()
	var stored string
	if err := s.db.QueryRow(`SELECT password FROM admin`).Scan(&stored); errors.Is(err, sql.ErrNoRows) {
		return "", ErrNoPassword
	} else if err != nil {
		return "", err
	}
	var iterations int
	var salt64, sum64 string
	if _, err := fmt.Sscanf(stored, "pbkdf2-sha256 %d %s %s", &iterations, &salt64, &sum64); err != nil {
		return "", fmt.Errorf("stored admin password: %w", err)
	}
	salt, err := base64.RawStdEncoding.DecodeString(salt64)
	if err != nil {
		return "", fmt.Errorf("stored admin password: %w", err)
	}
	want, err := base64.RawStdEncoding.DecodeString(sum64)
	if err != nil {
		return "", fmt.Errorf("stored admin password: %w", err)
	}
	got, err := pbkdf2.Key(sha256.New, password, salt, iterations, len(want))
	if err != nil {
		return "", err
	}
	if subtle.ConstantTimeCompare(got, want) != 1 {
		return "", ErrWrongPassword
	}
	token = randomToken()
	now := time.Now()
	if _, err := s.db.Exec(`DELETE FROM sessions WHERE expires <= ?`, now.UnixNano()); err != nil {
		return "", err
	}
	// Only while the password just checked is still the current one.
	res, err := s.db.Exec(`INSERT INTO sessions (hash, expires) SELECT ?, ? FROM admin WHERE password = ?`,
		hashOf(token), now.Add(SessionTTL).UnixNano(), stored)
	if err != nil {
		return "", err
	}
	if n, err := res.RowsAffected(); err != nil {
		return "", err
	} else if n == 0 {
		return "", ErrWrongPassword
	}
	return token, nil
}

// ValidSession reports whether token is a live admin session.
func (s *Store) ValidSession(token string) bool {
	if token == "" {
		return false
	}
	var ok bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM sessions WHERE hash = ? AND expires > ?)`,
		hashOf(token), time.Now().UnixNano()).Scan(&ok)
	if err != nil {
		s.log.Error("check admin session", "err", err)
	}
	return err == nil && ok
}

// Logout ends a session.
func (s *Store) Logout(token string) error {
	_, err := s.db.Exec(`DELETE FROM sessions WHERE hash = ?`, hashOf(token))
	return err
}
