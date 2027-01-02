// Package hf reads files of Hugging Face repositories for rented machines
// (ROADMAP.md §9 M5a): the controller, which alone holds the account token,
// finds out what a file is and gets a short-lived link that serves only it.
package hf

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Prefix starts a reference to a file, "hf:<owner>/<repo>[@<revision>]/<path>".
const Prefix = "hf:"

// SmallFile bounds a file that Hugging Face gives no link for: one that is not
// stored with LFS or Xet.
const SmallFile = 16 << 20

// ErrNotFound: there is no such file, or the token may not read it.
var ErrNotFound = errors.New("no such file on Hugging Face, or not readable with this server's token")

// Ref names a file of a model repository.
type Ref struct{ Repo, Revision, Path string }

// Parse reads a reference; the revision is "main" when left out. A repository
// is always named with its owner.
func Parse(s string) (Ref, error) {
	bad := fmt.Errorf("%q is not %s<owner>/<repo>[@<revision>]/<path>", s, Prefix)
	rest, ok := strings.CutPrefix(s, Prefix)
	parts := strings.Split(rest, "/")
	if !ok || len(parts) < 3 {
		return Ref{}, bad
	}
	for _, p := range parts {
		if p == "" || p == "." || p == ".." || strings.ContainsAny(p, "?#%\\\x00") {
			return Ref{}, bad
		}
	}
	repo, rev, at := strings.Cut(parts[1], "@")
	if !at {
		rev = "main"
	}
	if repo == "" || rev == "" {
		return Ref{}, bad
	}
	return Ref{Repo: parts[0] + "/" + repo, Revision: rev, Path: strings.Join(parts[2:], "/")}, nil
}

func (r Ref) String() string { return Prefix + r.Repo + "@" + r.Revision + "/" + r.Path }

// File is what a reference names.
type File struct {
	Commit string
	Size   int64
	// SHA256 of the content, and a Link that serves it without a token, of a
	// file stored with LFS or Xet; else both are "" and Size is 0.
	SHA256, Link string
}

// Client reads from Hugging Face.
type Client struct {
	Token string // "" = public files only
	// Base is the site, https://huggingface.co unless a test says otherwise.
	Base string
	// HTTP makes the requests; nil uses http.DefaultClient.
	HTTP *http.Client
}

const timeout = 30 * time.Second

func (c *Client) request(ctx context.Context, method string, r Ref) (*http.Request, error) {
	base := c.Base
	if base == "" {
		base = "https://huggingface.co"
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, err
	}
	// A revision with a slash, like refs/pr/1, is one segment.
	u = u.JoinPath(r.Repo, "resolve", url.PathEscape(r.Revision), (&url.URL{Path: r.Path}).EscapedPath())
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err == nil && c.Token != "" {
		// net/http drops it on a redirect to another host.
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	return req, err
}

func (c *Client) client() *http.Client {
	if c.HTTP == nil {
		return http.DefaultClient
	}
	return c.HTTP
}

// Stat says what r names now.
func (c *Client) Stat(ctx context.Context, r Ref) (File, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := c.request(ctx, http.MethodHead, r)
	if err != nil {
		return File{}, err
	}
	hc := *c.client()
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	// A renamed repository answers with a redirect on the same site.
	for range 4 {
		resp, err := hc.Do(req)
		if err != nil {
			return File{}, fmt.Errorf("ask Hugging Face: %w", err)
		}
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusUnauthorized, resp.StatusCode == http.StatusForbidden, resp.StatusCode == http.StatusNotFound:
			return File{}, ErrNotFound
		case resp.StatusCode >= 400:
			return File{}, fmt.Errorf("Hugging Face replied %s", resp.Status)
		}
		f := File{Commit: resp.Header.Get("X-Repo-Commit")}
		loc, err := resp.Location()
		if err != nil && !errors.Is(err, http.ErrNoLocation) {
			return File{}, fmt.Errorf("Hugging Face: %w", err)
		}
		sum := strings.Trim(resp.Header.Get("X-Linked-Etag"), `"`)
		if _, err := hex.DecodeString(sum); err == nil && len(sum) == 64 {
			if loc == nil || loc.Host == req.URL.Host {
				return File{}, errors.New("Hugging Face gave no link for the file")
			}
			f.SHA256, f.Link = sum, loc.String()
			if f.Size, err = strconv.ParseInt(resp.Header.Get("X-Linked-Size"), 10, 64); err != nil {
				return File{}, fmt.Errorf("Hugging Face gave no size: %w", err)
			}
		} else if f.Commit == "" && loc != nil && loc.Host == req.URL.Host {
			req.URL = loc
			continue
		}
		if f.Commit == "" {
			return File{}, errors.New("Hugging Face gave no commit")
		}
		return f, nil
	}
	return File{}, errors.New("Hugging Face redirects in circles")
}

// Download writes a file that has no link to w, at most SmallFile of it.
func (c *Client) Download(ctx context.Context, r Ref, w io.Writer) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := c.request(ctx, http.MethodGet, r)
	if err != nil {
		return 0, err
	}
	resp, err := c.client().Do(req)
	if err != nil {
		return 0, fmt.Errorf("ask Hugging Face: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("Hugging Face replied %s", resp.Status)
	}
	n, err := io.Copy(w, io.LimitReader(resp.Body, SmallFile+1))
	if err == nil && n > SmallFile {
		err = fmt.Errorf("the file is over %d MiB and has no download link", SmallFile>>20)
	}
	return n, err
}
