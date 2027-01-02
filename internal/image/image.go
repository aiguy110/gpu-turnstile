// Package image checks that a rented machine can pull a container image: from
// a public registry, without a login (ROADMAP.md §9 M5a).
package image

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	timeout     = 30 * time.Second
	maxManifest = 4 << 20
)

var manifestTypes = []string{
	"application/vnd.oci.image.index.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json",
	"application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.v2+json",
}

// Registries asks registries as a stranger.
type Registries struct {
	// HTTP makes the requests; nil uses http.DefaultClient.
	HTTP *http.Client
	// Lookup resolves a registry's name; nil uses the system's resolver.
	Lookup func(ctx context.Context, host string) ([]netip.Addr, error)
}

// ref is an image reference taken apart: where its registry's API is, and what
// to ask it for.
type ref struct {
	name   string // as written, without tag and digest
	host   string
	repo   string
	target string // tag or digest
}

func parse(s string) (ref, error) {
	var r ref
	name, digest, _ := strings.Cut(s, "@")
	tag := "latest"
	// A colon before the last slash is a registry port.
	if i := strings.LastIndexByte(name, ':'); i > strings.LastIndexByte(name, '/') {
		name, tag = name[:i], name[i+1:]
	}
	r.name, r.target = name, tag
	if digest != "" {
		r.target = digest
	}
	first, rest, slashed := strings.Cut(name, "/")
	if slashed && (strings.ContainsAny(first, ".:") || first == "localhost") {
		r.host, r.repo = first, rest
	} else {
		r.host, r.repo = "docker.io", name
	}
	if r.host == "docker.io" || r.host == "index.docker.io" {
		r.host = "registry-1.docker.io"
		if !strings.Contains(r.repo, "/") {
			r.repo = "library/" + r.repo
		}
	}
	if r.repo == "" || r.target == "" || strings.ContainsAny(s, " ?#%") {
		return ref{}, fmt.Errorf("%q is not an image reference", s)
	}
	return r, nil
}

// Pin returns the image by its digest, if anyone can pull it for linux/amd64
// as far as its manifest tells.
func (g *Registries) Pin(ctx context.Context, image string) (string, error) {
	r, err := parse(image)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := g.public(ctx, r.host); err != nil {
		return "", err
	}
	u := "https://" + r.host + "/v2/" + r.repo + "/manifests/" + r.target
	resp, err := g.get(ctx, u, "")
	if err != nil {
		return "", err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		challenge := resp.Header.Get("Www-Authenticate")
		resp.Body.Close()
		token, err := g.anonymous(ctx, challenge)
		if err != nil {
			return "", fmt.Errorf("%s cannot be pulled without a login: %w", image, err)
		}
		if resp, err = g.get(ctx, u, token); err != nil {
			return "", err
		}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s cannot be pulled without a login: its registry replied %s", image, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxManifest))
	if err != nil {
		return "", fmt.Errorf("read the manifest of %s: %w", image, err)
	}
	var m struct {
		Manifests []struct {
			Platform struct{ OS, Architecture string }
		}
	}
	if err := json.Unmarshal(body, &m); err != nil {
		return "", fmt.Errorf("read the manifest of %s: %w", image, err)
	}
	amd64 := len(m.Manifests) == 0
	for _, p := range m.Manifests {
		amd64 = amd64 || p.Platform.OS == "linux" && p.Platform.Architecture == "amd64"
	}
	if !amd64 {
		return "", fmt.Errorf("%s has no linux/amd64 image", image)
	}
	sum := sha256.Sum256(body)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	if strings.HasPrefix(r.target, "sha256:") && r.target != digest {
		return "", fmt.Errorf("the registry sent another manifest than %s", image)
	}
	return r.name + "@" + digest, nil
}

// public fails unless every address of the registry is one a stranger can
// reach.
func (g *Registries) public(ctx context.Context, hostport string) error {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	lookup := g.Lookup
	if lookup == nil {
		lookup = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	addrs, err := lookup(ctx, host)
	if err != nil {
		return fmt.Errorf("find the registry %s: %w", host, err)
	}
	shared := netip.MustParsePrefix("100.64.0.0/10") // carriers, and tailnets
	if len(addrs) == 0 || slices.ContainsFunc(addrs, func(a netip.Addr) bool {
		a = a.Unmap()
		return !a.IsGlobalUnicast() || a.IsPrivate() || shared.Contains(a)
	}) {
		return fmt.Errorf("the registry %s is not on the public internet, so a rented machine cannot reach it", host)
	}
	return nil
}

func (g *Registries) get(ctx context.Context, u, token string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", strings.Join(manifestTypes, ", "))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := g.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ask the registry: %w", err)
	}
	return resp, nil
}

// anonymous gets the token that the registry's challenge offers to anyone.
func (g *Registries) anonymous(ctx context.Context, challenge string) (string, error) {
	params, ok := strings.CutPrefix(challenge, "Bearer ")
	if !ok {
		return "", errors.New("it wants a login")
	}
	values := url.Values{}
	realm := ""
	for params != "" {
		key, rest, ok := strings.Cut(params, `="`)
		if !ok {
			break
		}
		value, rest, _ := strings.Cut(rest, `"`)
		if key = strings.TrimLeft(key, ", "); key == "realm" {
			realm = value
		} else if key == "service" || key == "scope" {
			values.Set(key, value)
		}
		params = rest
	}
	u, err := url.Parse(realm)
	if err != nil || u.Scheme != "https" {
		return "", errors.New("it wants a login")
	}
	if err := g.public(ctx, u.Host); err != nil {
		return "", err
	}
	u.RawQuery = values.Encode()
	resp, err := g.get(ctx, u.String(), "")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var t struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("its token service replied %s", resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&t); err != nil {
		return "", fmt.Errorf("read the token: %w", err)
	}
	if t.Token == "" {
		t.Token = t.AccessToken
	}
	return t.Token, nil
}
