package nodes

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
)

// rentedAPI is a controller's API around h, in which everything but the node
// API and the blobs answers anyone. It returns the digests of two blobs.
func rentedAPI(t *testing.T, h *Handler) (api http.Handler, own, other string) {
	t.Helper()
	store, err := blobs.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	blob := func(s string) string {
		w, err := store.Create()
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		io.WriteString(w, s)
		digest, err := w.Commit("")
		if err != nil {
			t.Fatal(err)
		}
		return digest
	}
	own, other = blob("own"), blob("other")
	mux := http.NewServeMux()
	mux.Handle("/nodes/", h)
	mux.Handle("/blobs/", blobs.NewHandler(store, func(token string) bool { return token == "api-key" }, h.MayRead, quiet))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "open") })
	return h.Guard(mux), own, other
}

func blobPath(digest string) string {
	return "/blobs/sha256/" + strings.TrimPrefix(digest, blobs.Prefix)
}

// rent adds a rented node for job with the input digest.
func rent(t *testing.T, h *Handler, job, digest string) (name, token string) {
	t.Helper()
	name, err := h.reg.AddRented(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetJob(name, DesiredJob{ID: job, Attempt: 1, Inputs: []JobInput{{Digest: digest, Container: "/in"}}}); err != nil {
		t.Fatal(err)
	}
	raw, err := h.tokenOf(name)
	if err != nil {
		t.Fatal(err)
	}
	return name, string(raw)
}

func TestRentedNodeOverHTTP(t *testing.T) {
	h, c := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	c.t = time.Now()
	api, own, other := rentedAPI(t, h)
	name, token := rent(t, h, "job-1", own)
	name2, _ := rent(t, h, "job-2", other)
	h.SetJobFiles(func(node, id string, _ int) (AttemptFiles, bool) {
		return AttemptFiles{Log: filepath.Join(t.TempDir(), "log")}, node == name && id == "job-1"
	})
	status := func(method, path, auth string) int {
		r := httptest.NewRequest(method, path, strings.NewReader(`{"hostname":"x"}`))
		r.Header.Set("Authorization", auth)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w.Code
	}
	expect := func(what, method, path, auth string, want int) {
		t.Helper()
		if got := status(method, path, auth); got != want {
			t.Errorf("%s: %s %s = %d, want %d", what, method, path, got, want)
		}
	}
	mine := "Bearer " + token

	expect("report", "PUT", "/nodes/"+name, mine, 200)
	expect("own log", "GET", "/nodes/"+name+"/jobs/job-1/1/logs", mine, 200)
	expect("own input", "GET", blobPath(own), mine, 200)

	expect("other job's log", "GET", "/nodes/"+name+"/jobs/job-2/1/logs", mine, 410)
	expect("other rented node", "PUT", "/nodes/"+name2, mine, 403)
	expect("configured node", "PUT", "/nodes/desk", mine, 403)
	expect("other blob", "GET", blobPath(other), mine, 401)
	for _, path := range []string{"/", "/v1/models", "/lease", "/jobs", "/jobs/job-1/ports/api", "/api/nodes", "/blobs", "/nodes", "/nodes/"} {
		expect("rest of the API", "POST", path, mine, 403)
		expect("sloppy header", "POST", path, "Bearer  "+token+" ", 403)
	}
	expect("wrong secret", "GET", "/lease", "Bearer "+name+".guess", 401)
	expect("wrong secret", "GET", blobPath(own), "Bearer "+name+".guess", 401)
	if h.IsNodeToken(token) {
		t.Error("the token opens job ports")
	}

	expect("other clients", "POST", "/lease", "Bearer api-key", 200)
	expect("other clients", "POST", "/lease", "", 200)
	expect("configured node", "GET", blobPath(other), "Bearer desk-token", 200)

	if _, err := h.SetJob(name, DesiredJob{ID: "job-2"}); err == nil {
		t.Error("a rented node was given another job")
	}
	if h.Lost(name) {
		t.Error("lost although it just reported")
	}
	if _, ready, _ := h.Workers(); len(ready) != 0 {
		t.Errorf("rented nodes offered to any job: %+v", ready)
	}
	if _, ok := list(t, h)[name]; !ok {
		t.Error("not listed")
	}

	if err := h.RemoveRented("desk"); err == nil {
		t.Error("removed a configured node")
	}
	if err := h.RemoveRented(name); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/nodes/" + name, blobPath(own), "/lease"} {
		expect("removed node", "GET", path, mine, 401)
	}
	if !h.Lost(name) {
		t.Error("not lost after its removal")
	}
}

// Removing a rented node ends the stream it holds.
func TestRemoveRentedEndsStream(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	api, own, _ := rentedAPI(t, h)
	name, token := rent(t, h, "job-1", own)
	srv := httptest.NewServer(api)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/nodes/"+name+"/desired", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
	if err := h.RemoveRented(name); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Errorf("stream: %v", err)
	}
}

// Over iroh the key tells who it is, whatever token a request carries.
func TestRentedNodeOverIroh(t *testing.T) {
	h, c := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	c.t = time.Now()
	api, own, other := rentedAPI(t, h)
	name, token := rent(t, h, "job-1", own)
	invite, err := h.reg.Invite(name, c.t.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}

	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := udp.LocalAddr().(*net.UDPAddr).AddrPort().Port()
	udp.Close()
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port)
	key := func() tunnel.Key {
		k, err := tunnel.LoadKey(filepath.Join(t.TempDir(), "key"))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	serverKey, nodeKey := key(), key()
	srv, err := tunnel.Listen(tunnel.ServerConfig{
		Key: serverKey, Port: port, Advertise: []netip.AddrPort{addr}, Handler: api, Node: h.NodeOfKey, Join: h.Join, Log: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()
	controller := tunnel.Address{ID: serverKey.ID(), IPs: []netip.AddrPort{addr}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	reply, err := tunnel.Join(ctx, nodeKey, tunnel.Invite{Controller: controller, Node: name, Token: invite})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Node != name || reply.Token != token {
		t.Errorf("joined as %q with the wrong node or token", reply.Node)
	}
	client := tunnel.NewClient(tunnel.ClientConfig{Key: nodeKey, Controller: controller, Log: quiet})
	defer client.Close()
	hc := &http.Client{Transport: client.Transport(http.DefaultTransport.(*http.Transport)), Timeout: 20 * time.Second}
	for _, tt := range []struct {
		path, token string
		want        int
	}{
		{blobPath(own), token, 200},
		{blobPath(other), token, 401},
		{"/lease", token, 403},
		{"/lease", "", 401},
		{"/lease", "api-key", 401},
		{blobPath(other), "api-key", 401},
		{blobPath(other), "desk-token", 401},
		{"/nodes/desk/desired", "desk-token", 401},
	} {
		req, _ := http.NewRequestWithContext(ctx, "GET", tunnel.BaseURL+tt.path, nil)
		req.Header.Set("Authorization", "Bearer "+tt.token)
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tt.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != tt.want {
			t.Errorf("GET %s with token %.8q = %d, want %d", tt.path, tt.token, resp.StatusCode, tt.want)
		}
	}
}
