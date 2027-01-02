package hf

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	r, err := Parse("hf:org/model@refs-v1/sub/w.gguf")
	if err != nil || r != (Ref{"org/model", "refs-v1", "sub/w.gguf"}) {
		t.Fatalf("%+v %v", r, err)
	}
	if r, err = Parse("hf:org/model/w.gguf"); err != nil || r.String() != "hf:org/model@main/w.gguf" {
		t.Fatalf("%s %v", r, err)
	}
	for _, s := range []string{"hf:model/w", "hf:org/model", "hf:org/model/../w", "hf:org/model@/w", "hf:org/model/w?x=1", "org/model/w", "hf:org//w"} {
		if _, err := Parse(s); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
}

func TestStatAndDownload(t *testing.T) {
	const sum = "8111d5afb0715dbf5a31396d31432cb56370ba23f6650a035ea0fc8a20b4e500"
	var authAtCDN string
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authAtCDN += r.Header.Get("Authorization")
		w.Write([]byte("redirected"))
	}))
	defer cdn.Close()
	// Another host name, as the token is kept from.
	elsewhere := strings.Replace(cdn.URL, "127.0.0.1", "localhost", 1)
	site := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/org/m/resolve/main/big":
			w.Header().Set("X-Repo-Commit", "c1")
			w.Header().Set("X-Linked-Etag", `"`+sum+`"`)
			w.Header().Set("X-Linked-Size", "42")
			http.Redirect(w, r, elsewhere+"/signed", http.StatusFound)
		case "/org/m/resolve/main/small":
			w.Header().Set("X-Repo-Commit", "c1")
			w.Header().Set("X-Linked-Etag", `"4ff64fe5192d88c0b5dbfc578c775c0ce05dd7d0"`)
			http.Redirect(w, r, "/cache/small", http.StatusTemporaryRedirect)
		case "/cache/small":
			w.Write([]byte("{}"))
		case "/org/old/resolve/main/small":
			http.Redirect(w, r, "/org/m/resolve/main/small", http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer site.Close()
	c := &Client{Token: "secret", Base: site.URL}
	ctx := context.Background()

	f, err := c.Stat(ctx, Ref{"org/m", "main", "big"})
	if err != nil || f != (File{Commit: "c1", Size: 42, SHA256: sum, Link: elsewhere + "/signed"}) {
		t.Errorf("big: %+v %v", f, err)
	}
	for _, repo := range []string{"org/m", "org/old"} {
		f, err = c.Stat(ctx, Ref{repo, "main", "small"})
		if err != nil || f != (File{Commit: "c1"}) {
			t.Errorf("small of %s: %+v %v", repo, f, err)
		}
	}
	var b bytes.Buffer
	if n, err := c.Download(ctx, Ref{"org/m", "main", "small"}, &b); err != nil || n != 2 || b.String() != "{}" {
		t.Errorf("download: %d %q %v", n, b.String(), err)
	}
	b.Reset()
	if _, err := c.Download(ctx, Ref{"org/m", "main", "big"}, &b); err != nil || authAtCDN != "" {
		t.Errorf("the token reached another host: %q %v", authAtCDN, err)
	}
	if _, err := c.Stat(ctx, Ref{"org/m", "main", "none"}); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing: %v", err)
	}
	if _, err := (&Client{Base: site.URL}).Stat(ctx, Ref{"org/m", "main", "big"}); !errors.Is(err, ErrNotFound) || strings.Contains(err.Error(), "secret") {
		t.Errorf("without token: %v", err)
	}
}
