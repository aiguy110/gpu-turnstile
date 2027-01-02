package tunnel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"time"

	"github.com/tmc/go-iroh/iroh"
)

const (
	// BaseURL is the controller for requests through a Client.
	BaseURL = "http://controller.iroh"
	// dialTimeout bounds one attempt to reach the controller.
	dialTimeout = 20 * time.Second
	// helloTimeout is how long the controller has to answer on a new connection.
	helloTimeout = 5 * time.Second
)

// ErrRefused says that the controller does not accept this key or invite.
var ErrRefused = errors.New("refused by the controller")

// ClientConfig configures a Client.
type ClientConfig struct {
	Key        Key
	Controller Address
	// Port is the UDP port to use, 0 for any.
	Port uint16
	// Advertise are the addresses offered for direct connections instead of
	// this machine's own, such as a forwarded port. MaxAdvertised at most.
	Advertise []netip.AddrPort
	Log       *slog.Logger

	options []iroh.Option // for tests
}

// Client is a node's way to the controller. It connects when needed, again
// after the connection was lost.
type Client struct {
	cfg   ClientConfig
	limit limiter

	mu      sync.Mutex
	conn    *iroh.Conn // the last one, maybe dead
	dialing *dialing
	closed  bool
}

// dialing is an attempt to connect, shared by everyone who needs it.
type dialing struct {
	done   chan struct{}
	cancel context.CancelFunc
	conn   *iroh.Conn
	err    error
}

// NewClient prepares a Client; nothing is sent yet.
func NewClient(cfg ClientConfig) *Client {
	return &Client{cfg: cfg, limit: limiter{rate: DefaultRelayLimit}}
}

// Dial opens a connection to the controller.
func (c *Client) Dial(ctx context.Context) (net.Conn, error) {
	conn, err := c.connection(ctx)
	if err != nil {
		return nil, fmt.Errorf("connect to the controller over iroh: %w", err)
	}
	return conn.OpenStreamConn(ctx)
}

func (c *Client) connection(ctx context.Context) (*iroh.Conn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, net.ErrClosed
	}
	if c.conn != nil && c.conn.Context().Err() == nil {
		defer c.mu.Unlock()
		return c.conn, nil
	}
	d := c.dialing
	if d == nil {
		// Not ctx: others may be waiting for it too.
		dctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
		d = &dialing{done: make(chan struct{}), cancel: cancel}
		c.dialing = d
		go func() {
			defer cancel()
			d.conn, d.err = c.dial(dctx)
			c.mu.Lock()
			c.dialing = nil
			if c.closed && d.err == nil {
				d.conn.CloseWithError(0, "node stopped")
				d.err = net.ErrClosed
			}
			if d.err == nil {
				c.conn = d.conn
			}
			c.mu.Unlock()
			close(d.done)
		}()
	}
	c.mu.Unlock()
	select {
	case <-d.done:
		return d.conn, d.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// dial connects and has the controller confirm that it knows this node.
func (c *Client) dial(ctx context.Context) (*iroh.Conn, error) {
	conn, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	var h hello
	if err := request(ctx, conn, http.MethodGet, helloPath, nil, &h); err != nil {
		conn.CloseWithError(0, "no answer")
		return nil, err
	}
	if h.RelayLimit > 0 {
		c.limit.setRate(h.RelayLimit)
	}
	c.cfg.Log.Info("connected to the controller over iroh", "node", h.Node, "relay", relayed(conn))
	return conn, nil
}

// open connects to the controller with an endpoint of its own, which ends with
// the connection. An endpoint would try to resume its last TLS session, which a
// restarted controller refuses, and then every later connection fails:
// https://github.com/tmc/go-iroh/issues/43
func (c *Client) open(ctx context.Context) (*iroh.Conn, error) {
	addr, err := c.cfg.Controller.endpoint()
	if err != nil {
		return nil, err
	}
	opts := c.cfg.options
	// go-iroh binds [::] by default, which a machine without IPv6 cannot.
	if any := anyAddr(c.cfg.Port); c.cfg.Port != 0 || any.Addr().Is4() {
		opts = append([]iroh.Option{iroh.WithBindAddr(any)}, opts...)
	}
	ep, err := bind(ctx, c.cfg.Key, addr.RelayURLs(), opts...)
	if err != nil {
		return nil, err
	}
	go followNetwork(ep, c.cfg.Advertise)
	conn, err := ep.Connect(ctx, addr, alpn)
	if err != nil {
		shutdown(ep)
		return nil, err
	}
	context.AfterFunc(conn.Context(), func() { shutdown(ep) })
	return conn, nil
}

// request makes one request on conn, outside any http.Client.
func request(ctx context.Context, conn *iroh.Conn, method, path string, body, reply any) error {
	ctx, cancel := context.WithTimeout(ctx, helloTimeout)
	defer cancel()
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	s, err := conn.OpenStreamConn(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { s.SetDeadline(time.Now()) })
	defer stop()
	req, err := http.NewRequest(method, BaseURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Close = true
	if err := req.Write(s); err != nil {
		return err
	}
	resp, err := http.ReadResponse(bufio.NewReader(s), req)
	if err != nil {
		return fmt.Errorf("the controller does not answer: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&e)
		if resp.StatusCode == http.StatusUnauthorized {
			return fmt.Errorf("%w: %s", ErrRefused, e.Error)
		}
		return fmt.Errorf("controller replied %s: %s", resp.Status, e.Error)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(reply)
}

// Relayed reports whether traffic to the controller goes through a relay now.
func (c *Client) Relayed() bool {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	return conn != nil && conn.Context().Err() == nil && relayed(conn)
}

// SlowTransfers says why files take long to or from the controller, "" if they
// need not.
func (c *Client) SlowTransfers() string {
	if !c.Relayed() {
		return ""
	}
	c.limit.mu.Lock()
	defer c.limit.mu.Unlock()
	return fmt.Sprintf("no direct connection to the controller: files go through a relay at up to %d KiB/s", c.limit.rate>>10)
}

// Transport returns base with its connections made by c.
func (c *Client) Transport(base *http.Transport) http.RoundTripper {
	t := base.Clone()
	t.Proxy = nil
	t.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) { return c.Dial(ctx) }
	return limitedTransport{c, t}
}

type limitedTransport struct {
	c    *Client
	base *http.Transport
}

func (t limitedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil && req.Body != http.NoBody && bulk(req.URL.Path) {
		body := req.Body
		req = req.Clone(req.Context())
		req.GetBody = nil // would not be limited
		req.Body = &limitedBody{ReadCloser: body, ctx: req.Context(), limit: &t.c.limit, relayed: t.c.Relayed}
	}
	return t.base.RoundTrip(req)
}

// Close tells the controller that this node is gone.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	conn, d := c.conn, c.dialing
	c.mu.Unlock()
	if d != nil {
		d.cancel()
		<-d.done
	}
	if conn != nil {
		conn.CloseWithError(0, "node stopped")
	}
}

// Join exchanges an invite for membership under the key k.
func Join(ctx context.Context, k Key, i Invite) (JoinReply, error) {
	return join(ctx, ClientConfig{Key: k, Controller: i.Controller}, i.Token)
}

func join(ctx context.Context, cfg ClientConfig, token string) (reply JoinReply, err error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	conn, err := NewClient(cfg).open(ctx)
	if err != nil {
		return reply, err
	}
	defer conn.CloseWithError(0, "joined")
	err = request(ctx, conn, http.MethodPost, joinPath, map[string]string{"token": token}, &reply)
	return reply, err
}
