package vast

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/rental"
)

// Account rents machines with a vast.ai account's key. It is the
// rental.Provider of vast.ai.
type Account struct {
	base string // without the API's path
	key  string
}

// NewAccount uses the account of key.
func NewAccount(key string) *Account {
	return &Account{base: strings.TrimSuffix(api, "/api/v0"), key: key}
}

// Offers of hosts below this are not worth a try.
const (
	minReliability = 0.98
	minInetMbps    = 100
	offerLimit     = 64
)

// call makes one request and decodes the reply. A reply that says the request
// was not carried out is a rental.ErrRefused.
func (a *Account) call(ctx context.Context, method, path string, in, out any) (status int, err error) {
	var body []byte
	if in != nil {
		if body, err = json.Marshal(in); err != nil {
			return 0, err
		}
	}
	for wait := 500 * time.Millisecond; ; wait *= 2 {
		req, err := http.NewRequestWithContext(ctx, method, a.base+path, bytes.NewReader(body))
		if err != nil {
			return 0, err
		}
		req.Header.Set("Authorization", "Bearer "+a.key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		// Too many requests: nothing was done, so any request can be repeated.
		if resp.StatusCode == http.StatusTooManyRequests && wait <= 4*time.Second {
			select {
			case <-time.After(wait):
				continue
			case <-ctx.Done():
				return resp.StatusCode, ctx.Err()
			}
		}
		if err != nil {
			return resp.StatusCode, err
		}
		var ok struct {
			Success *bool `json:"success"`
		}
		decoded := json.Unmarshal(raw, &ok)
		failed := fmt.Errorf("vast.ai replied %s: %.300s", resp.Status, bytes.TrimSpace(raw))
		switch {
		case resp.StatusCode >= 400 && resp.StatusCode < 500, resp.StatusCode == http.StatusOK && ok.Success != nil && !*ok.Success:
			return resp.StatusCode, fmt.Errorf("%w: %w", rental.ErrRefused, failed)
		case resp.StatusCode != http.StatusOK || decoded != nil:
			return resp.StatusCode, failed
		}
		return resp.StatusCode, json.Unmarshal(raw, out)
	}
}

// Offers lists verified on-demand machines with one GPU, the cheapest first.
func (a *Account) Offers(ctx context.Context, w rental.Want) ([]rental.Offer, error) {
	eq := func(v any) map[string]any { return map[string]any{"eq": v} }
	atLeast := func(v any) map[string]any { return map[string]any{"gte": v} }
	q := map[string]any{
		"type": "on-demand", "verified": eq(true), "external": eq(false), "rentable": eq(true), "rented": eq(false),
		"num_gpus": eq(1), "gpu_ram": atLeast(w.VRAMMB), "disk_space": atLeast(w.DiskGB),
		"reliability2": atLeast(minReliability), "inet_down": atLeast(minInetMbps),
		"dph_total":         map[string]any{"lte": w.MaxPricePerHour},
		"allocated_storage": w.DiskGB,
		"order":             [][]string{{"dph_total", "asc"}},
		"limit":             offerLimit,
	}
	if len(w.Countries) > 0 {
		q["geolocation"] = map[string]any{"in": w.Countries}
	}
	var reply struct {
		Offers []struct {
			ID         int64   `json:"id"`
			GPU        string  `json:"gpu_name"`
			RAM        float64 `json:"gpu_ram"` // MiB
			Price      float64 `json:"dph_total"`
			Location   string  `json:"geolocation"`
			Driver     string  `json:"driver_version"`
			ComputeCap int     `json:"compute_cap"`    // capability × 100
			DownCost   float64 `json:"inet_down_cost"` // US dollars per GB
			UpCost     float64 `json:"inet_up_cost"`
		} `json:"offers"`
	}
	if _, err := a.call(ctx, http.MethodPost, "/api/v0/bundles/", q, &reply); err != nil {
		return nil, err
	}
	offers := make([]rental.Offer, len(reply.Offers))
	for i, o := range reply.Offers {
		offers[i] = rental.Offer{
			ID: strconv.FormatInt(o.ID, 10), GPU: o.GPU, VRAMMB: int(o.RAM), PricePerHour: o.Price,
			Location: o.Location, Driver: o.Driver, Compute: float64(o.ComputeCap) / 100,
			TrafficPerGB: o.DownCost + o.UpCost,
		}
	}
	return offers, nil
}

// Create starts a container on an offered machine, with its entrypoint
// replaced and no SSH or Jupyter added.
func (a *Account) Create(ctx context.Context, l rental.Launch) (string, error) {
	req := map[string]any{
		"client_id": "me", "image": l.Image, "env": l.Env, "disk": l.DiskGB, "label": l.Label,
		"runtype": "args", "onstart": l.Entrypoint, "args": l.Args,
		// Rather no machine than one that waits stopped for its GPU.
		"cancel_unavail": true,
	}
	var reply struct {
		ID int64 `json:"new_contract"`
	}
	if _, err := a.call(ctx, http.MethodPut, "/api/v0/asks/"+url.PathEscape(l.Offer)+"/", req, &reply); err != nil {
		return "", err
	}
	if reply.ID == 0 {
		return "", fmt.Errorf("vast.ai accepted the order without naming the machine")
	}
	return strconv.FormatInt(reply.ID, 10), nil
}

// List returns every instance of the account.
func (a *Account) List(ctx context.Context) ([]rental.Machine, error) {
	var out []rental.Machine
	query := url.Values{"limit": {"25"}, "order_by": {`[{"col":"id","dir":"asc"}]`}, "select_filters": {"{}"}}
	for {
		var page struct {
			Instances *[]struct {
				ID      int64  `json:"id"`
				Label   string `json:"label"`
				Status  string `json:"actual_status"`
				Message string `json:"status_msg"`
			} `json:"instances"`
			Next string `json:"next_token"`
		}
		if _, err := a.call(ctx, http.MethodGet, "/api/v1/instances/?"+query.Encode(), nil, &page); err != nil {
			return nil, err
		}
		if page.Instances == nil {
			return nil, fmt.Errorf("vast.ai's reply lists no instances")
		}
		for _, i := range *page.Instances {
			out = append(out, rental.Machine{
				ID: strconv.FormatInt(i.ID, 10), Label: i.Label,
				Message: strings.TrimSpace(i.Message),
				Stopped: i.Status == "exited" || i.Status == "stopped",
			})
		}
		if page.Next == "" {
			return out, nil
		}
		query.Set("after_token", page.Next)
	}
}

// Charges sums the account's instance charges, which are kept by day (UTC).
func (a *Account) Charges(ctx context.Context, since time.Time) (map[string]float64, error) {
	day := since.Unix() - since.Unix()%(24*60*60)
	query := url.Values{
		"select_filters": {fmt.Sprintf(`{"day":{"gte":%d,"lte":%d},"type":{"in":["instance"]}}`, day, time.Now().Unix())},
		"format":         {"table"}, "latest_first": {"false"}, "limit": {"100"},
	}
	billed := map[string]float64{}
	for {
		var page struct {
			Results *[]struct {
				Source string  `json:"source"` // "instance-<id>"
				Amount float64 `json:"amount"`
			} `json:"results"`
			Next string `json:"next_token"`
		}
		if _, err := a.call(ctx, http.MethodGet, "/api/v0/charges/?"+query.Encode(), nil, &page); err != nil {
			return nil, err
		}
		if page.Results == nil {
			return nil, fmt.Errorf("vast.ai's reply lists no charges")
		}
		for _, c := range *page.Results {
			if id, ok := strings.CutPrefix(c.Source, "instance-"); ok {
				billed[id] += c.Amount
			}
		}
		if page.Next == "" {
			return billed, nil
		}
		query.Set("after_token", page.Next)
	}
}

// Destroy ends an instance, and with it its cost and its data.
func (a *Account) Destroy(ctx context.Context, id string) error {
	var reply struct{}
	status, err := a.call(ctx, http.MethodDelete, "/api/v0/instances/"+url.PathEscape(id)+"/", struct{}{}, &reply)
	if status == http.StatusNotFound {
		return nil
	}
	return err
}
