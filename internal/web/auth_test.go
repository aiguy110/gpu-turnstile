package web

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

type client struct {
	t      *testing.T
	url    string
	cookie *http.Cookie
	header http.Header
}

func (c *client) do(method, path, body string) (int, string) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	for k, v := range c.header {
		req.Header[k] = v
	}
	if c.cookie != nil {
		req.AddCookie(c.cookie)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	for _, ck := range resp.Cookies() {
		c.cookie = ck
	}
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

var adminAPI = [][2]string{
	{"GET", "/api/keys"}, {"POST", "/api/keys"}, {"DELETE", "/api/keys/x"},
	{"GET", "/api/activity"}, {"GET", "/api/activity/x"}, {"GET", "/api/activity/stream"},
}

func TestAdminLoginAndKeys(t *testing.T) {
	ks := newKeys(t)
	srv := httptest.NewServer(New(&fakeScheduler{}, ks, nil))
	defer srv.Close()
	c := &client{t: t, url: srv.URL}

	closed := func(when string) {
		t.Helper()
		for _, e := range adminAPI {
			if code, body := c.do(e[0], e[1], `{"name":"x"}`); code != 401 {
				t.Errorf("%s: %s %s = %d %s", when, e[0], e[1], code, body)
			}
		}
	}
	closed("no password set")
	if code, _ := c.do("POST", "/api/login", `{"password":""}`); code != 409 {
		t.Errorf("login without a password set = %d", code)
	}
	if err := ks.SetAdminPassword("correct horse"); err != nil {
		t.Fatal(err)
	}
	closed("not logged in")
	if code, _ := c.do("GET", "/api/queue", ""); code != 200 {
		t.Errorf("the queue needs a login: %d", code)
	}
	if code, _ := c.do("POST", "/api/login", `{"password":"wrong password"}`); code != 401 || c.cookie != nil {
		t.Errorf("wrong password = %d, cookie %v", code, c.cookie)
	}
	if code, body := c.do("POST", "/api/login", `{"password":"correct horse"}`); code != 204 {
		t.Fatalf("login = %d %s", code, body)
	}
	if !c.cookie.HttpOnly || c.cookie.SameSite != http.SameSiteStrictMode {
		t.Errorf("cookie = %v", c.cookie)
	}
	if _, body := c.do("GET", "/api/session", ""); !strings.Contains(body, `"admin":true`) {
		t.Errorf("session = %s", body)
	}

	code, body := c.do("POST", "/api/keys", `{"name":"tandem","priority":5,"max_wait":600,"upstream":"allow"}`)
	var minted types.KeyInfo
	if err := json.Unmarshal([]byte(body), &minted); err != nil || code != 201 {
		t.Fatalf("mint = %d %s", code, body)
	}
	if k, ok := ks.Lookup(minted.Key); !ok || k.Priority != 5 || k.MaxWaitSeconds != 600 || k.Upstream != "allow" {
		t.Errorf("minted key = %+v, %v", k, ok)
	}
	for _, bad := range []string{`{"name":" "}`, `{"name":"a","upstream":"x"}`, `{"name":"a","prio":1}`, `nope`} {
		if code, _ := c.do("POST", "/api/keys", bad); code != 400 {
			t.Errorf("mint %s = %d", bad, code)
		}
	}
	_, body = c.do("GET", "/api/keys", "")
	if strings.Contains(body, minted.Key) || strings.Contains(body, configKey) || !strings.Contains(body, `"suffix":"`+minted.Suffix+`"`) {
		t.Errorf("list = %s", body)
	}

	// Another port of the same host gets the cookie sent along, but not its way.
	for _, h := range []http.Header{{"Origin": {"http://127.0.0.1:1"}}, {"Sec-Fetch-Site": {"same-site"}}} {
		c.header = h
		if code, _ := c.do("DELETE", "/api/keys/"+minted.ID, ""); code != 403 {
			t.Errorf("cross-origin revoke with %v = %d", h, code)
		}
	}
	c.header = http.Header{"Origin": {srv.URL}}
	if code, _ := c.do("DELETE", "/api/keys/"+minted.ID, ""); code != 204 {
		t.Errorf("revoke = %d", code)
	}
	if code, _ := c.do("DELETE", "/api/keys/"+minted.ID, ""); code != 404 {
		t.Errorf("second revoke = %d", code)
	}
	if _, ok := ks.Lookup(minted.Key); ok {
		t.Error("revoked key works")
	}

	stolen := *c.cookie
	if code, _ := c.do("POST", "/api/logout", ""); code != 204 || c.cookie.MaxAge >= 0 {
		t.Errorf("logout = %d, cookie %v", code, c.cookie)
	}
	c.cookie, c.header = &stolen, nil
	closed("logged out")
}

func TestLoginAttemptsAreLimited(t *testing.T) {
	ks := newKeys(t)
	if err := ks.SetAdminPassword("correct horse"); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(&fakeScheduler{}, ks, nil))
	defer srv.Close()
	c := &client{t: t, url: srv.URL}
	for i := range loginAttempts {
		if code, _ := c.do("POST", "/api/login", `{"password":"guess"}`); code != 401 {
			t.Fatalf("guess %d = %d", i, code)
		}
	}
	if code, _ := c.do("POST", "/api/login", `{"password":"correct horse"}`); code != 429 {
		t.Errorf("after %d guesses = %d", loginAttempts, code)
	}

	a := attempts{by: map[string]attempt{}}
	now := time.Unix(1000, 0)
	for range loginAttempts + 1 {
		a.take("x", now)
	}
	if a.take("x", now.Add(loginWindow-1)) || !a.take("y", now) || !a.take("x", now.Add(loginWindow)) {
		t.Error("the limit is per address and window")
	}
}
