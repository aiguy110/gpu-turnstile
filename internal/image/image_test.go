package image

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"
)

type transport func(*http.Request) (int, http.Header, string)

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	code, h, body := t(r)
	return &http.Response{StatusCode: code, Status: http.StatusText(code), Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func TestPin(t *testing.T) {
	const index = `{"manifests":[{"platform":{"os":"linux","architecture":"amd64"}}]}`
	const armOnly = `{"manifests":[{"platform":{"os":"linux","architecture":"arm64"}}]}`
	sum := sha256.Sum256([]byte(index))
	digest := "sha256:" + hex.EncodeToString(sum[:])
	g := &Registries{
		Lookup: func(_ context.Context, host string) ([]netip.Addr, error) {
			if host == "inside.example" {
				return []netip.Addr{netip.MustParseAddr("100.100.1.2")}, nil
			}
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		},
		HTTP: &http.Client{Transport: transport(func(r *http.Request) (int, http.Header, string) {
			switch {
			case r.URL.Host == "auth.example":
				if r.URL.Query().Get("scope") != "repository:o/i:pull" || r.Header.Get("Authorization") != "" {
					return 403, nil, ""
				}
				return 200, nil, `{"token":"anon"}`
			case r.Header.Get("Authorization") != "Bearer anon":
				return 401, http.Header{"Www-Authenticate": {`Bearer realm="https://auth.example/token",service="reg",scope="repository:o/i:pull"`}}, ""
			case strings.HasSuffix(r.URL.Path, "/manifests/arm"):
				return 200, nil, armOnly
			case strings.HasSuffix(r.URL.Path, "/manifests/gone"):
				return 404, nil, ""
			}
			return 200, nil, index
		})},
	}
	ctx := context.Background()
	for in, want := range map[string]string{
		"reg.example/o/i":           "reg.example/o/i@" + digest,
		"reg.example:5000/o/i:v1":   "reg.example:5000/o/i@" + digest,
		"reg.example/o/i@" + digest: "reg.example/o/i@" + digest,
		"debian:bookworm":           "debian@" + digest,
	} {
		if got, err := g.Pin(ctx, in); err != nil || got != want {
			t.Errorf("%s = %q %v, want %q", in, got, err, want)
		}
	}
	for in, want := range map[string]string{
		"inside.example/o/i":   "public internet",
		"reg.example/o/i:arm":  "linux/amd64",
		"reg.example/o/i:gone": "without a login",
		"reg.example/o/i@sha256:" + strings.Repeat("0", 64): "another manifest",
	} {
		if got, err := g.Pin(ctx, in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s = %q %v, want %q", in, got, err, want)
		}
	}
}
