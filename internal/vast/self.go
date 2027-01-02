// Package vast talks to vast.ai, which rents out machines of others.
package vast

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

const api = "https://console.vast.ai/api/v0"

// KeyEnv holds, in every rented container, a key that can destroy its machine.
const KeyEnv = "CONTAINER_API_KEY"

// Self is the rented machine this process runs on.
type Self struct {
	API string // base URL
	ID  string
	key string
}

// NewSelf reads what vast.ai put in the container's environment.
func NewSelf(getenv func(string) string) (Self, error) {
	s := Self{API: api, ID: getenv("CONTAINER_ID"), key: getenv(KeyEnv)}
	if s.ID == "" || s.key == "" {
		return s, errors.New("this is not a machine rented from vast.ai: CONTAINER_ID or " + KeyEnv + " is not set")
	}
	return s, nil
}

// Destroy gives the machine back, which ends its cost, its data and, moments
// later, this process.
func (s Self) Destroy(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.API+"/instances/"+url.PathEscape(s.ID)+"/", strings.NewReader("{}"))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		return err
	}
	var reply struct {
		Success bool `json:"success"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &reply) != nil || !reply.Success {
		return fmt.Errorf("vast.ai replied %s: %s", resp.Status, bytes.TrimSpace(raw))
	}
	return nil
}
