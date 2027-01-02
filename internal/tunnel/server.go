package tunnel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/netaddr"
)

const (
	// checkInterval is how often open connections are checked for revoked keys.
	checkInterval = 5 * time.Second
	// strangerTime is how long a connection may stay open without its key being
	// a node's: enough to join.
	strangerTime = 30 * time.Second
	// probeTimeout bounds the search for the nearest relay, which Listen waits for.
	probeTimeout = 3 * time.Second
)

// ErrBadInvite says that an invite is unknown, used or expired.
var ErrBadInvite = errors.New("the invite is unknown, used or expired; ask for a new one")

// JoinReply is what a node gets for its invite.
type JoinReply struct {
	Node  string `json:"node"`
	Token string `json:"token"` // its node token
}

// ServerConfig configures a Server.
type ServerConfig struct {
	Key        Key
	Relays     []string
	Port       uint16           // UDP; 0 = any
	Advertise  []netip.AddrPort // empty = the machine's private addresses
	RelayLimit int64            // bytes per second for bulk transfers over a relay, per node and direction
	// Handler is the controller's API. Only nodes reach it.
	Handler http.Handler
	// Node returns the name of the node that has the key id.
	Node func(id string) (name string, ok bool, err error)
	// Join exchanges a one-time token for membership under the key id, or
	// returns ErrBadInvite.
	Join func(token, id string) (JoinReply, error)
	Log  *slog.Logger

	options []iroh.Option // for tests
}

// Server is the controller's iroh listener.
type Server struct {
	cfg     ServerConfig
	ep      *iroh.Endpoint
	http    *http.Server
	ctx     context.Context
	cancel  context.CancelFunc
	streams chan net.Conn

	mu    sync.Mutex
	peers map[*peer]struct{}
}

// peer is one connection.
type peer struct {
	conn  *iroh.Conn
	id    string
	since time.Time
	limit limiter

	mu   sync.Mutex
	node string // "" until its key was found to be a node's
}

func (p *peer) name() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.node
}

// Listen starts serving nodes.
func Listen(cfg ServerConfig) (*Server, error) {
	relays, err := parseRelays(cfg.Relays)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	ep, err := bindNearest(ctx, cfg.Key, relays, append([]iroh.Option{
		iroh.WithALPNs(alpn), iroh.WithBindAddr(netip.AddrPortFrom(netip.IPv6Unspecified(), cfg.Port)),
	}, cfg.options...)...)
	if err != nil {
		cancel()
		return nil, err
	}
	s := &Server{cfg: cfg, ep: ep, ctx: ctx, cancel: cancel, streams: make(chan net.Conn), peers: make(map[*peer]struct{})}
	s.http = &http.Server{
		Handler: http.HandlerFunc(s.serve),
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return context.WithValue(ctx, peerKey{}, c.(*stream).peer)
		},
		ErrorLog: slog.NewLogLogger(cfg.Log.Handler(), slog.LevelDebug),
	}
	go s.accept()
	go s.check()
	go followNetwork(ep, cfg.Advertise)
	l := listener{s: s}
	l.closed, l.close = context.WithCancel(ctx)
	go s.http.Serve(l)
	if len(relays) > 0 {
		go func() {
			if ep.Online(ctx) == nil {
				cfg.Log.Info("iroh relay connected")
			}
		}()
	}
	cfg.Log.Info("iroh listening", "id", cfg.Key.ID(), "udp", ep.LocalAddr().String(), "relays", len(relays))
	return s, nil
}

// bindNearest binds an endpoint that is on the nearest relay from the start.
// Given them all, go-iroh begins on the first and moves later, but nodes that
// found the controller on the first one, perhaps a continent away, stay there
// for as long as their connections last.
func bindNearest(ctx context.Context, k Key, relays []netaddr.RelayURL, options ...iroh.Option) (*iroh.Endpoint, error) {
	if len(relays) < 2 {
		return bind(ctx, k, relays, options...)
	}
	probe, cancel := context.WithTimeout(ctx, probeTimeout)
	nearest, err := relayMap(relays).Fastest(probe, nil)
	cancel()
	if err != nil { // no network yet
		return bind(ctx, k, relays, options...)
	}
	ep, err := bind(ctx, k, []netaddr.RelayURL{nearest.URL}, options...)
	if err != nil {
		return nil, err
	}
	// It can still move to the others, should the network change.
	for _, u := range relays {
		if u.Equal(nearest.URL) {
			continue
		}
		c := relayConfig(u)
		if _, err := ep.InsertRelay(u, &c); err != nil {
			shutdown(ep)
			return nil, err
		}
	}
	return ep, nil
}

func (s *Server) accept() {
	for {
		conn, err := s.ep.Accept(s.ctx)
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, iroh.ErrEndpointClosed) {
				return
			}
			s.cfg.Log.Debug("accept iroh connection", "err", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		go s.receive(conn)
	}
}

// receive hands conn's streams to the HTTP server until it ends.
func (s *Server) receive(conn *iroh.Conn) {
	// A key that is no node's yet may join.
	p := &peer{conn: conn, id: conn.RemoteID().String(), since: time.Now(), limit: limiter{rate: s.cfg.RelayLimit}}
	s.mu.Lock()
	s.peers[p] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.peers, p)
		s.mu.Unlock()
		if name := p.name(); name != "" {
			s.cfg.Log.Info("node disconnected from iroh", "node", name)
		}
	}()
	select {
	case <-conn.HandshakeComplete(): // early data could be a replay
	case <-conn.Context().Done():
		return
	}
	for {
		c, err := conn.AcceptStreamConn(s.ctx)
		if err != nil {
			return
		}
		select {
		case s.streams <- &stream{Conn: c, peer: p}:
		case <-s.ctx.Done():
			return
		}
	}
}

// identify looks p's key up, since it can be revoked at any time.
func (s *Server) identify(p *peer) (name string, ok bool, err error) {
	name, ok, err = s.cfg.Node(p.id)
	if !ok || err != nil {
		return "", false, err
	}
	p.mu.Lock()
	joined := p.node != name
	p.node = name
	p.mu.Unlock()
	if joined {
		s.cfg.Log.Info("node connected over iroh", "node", name, "relay", relayed(p.conn))
	}
	return name, true, nil
}

// check closes the connections of revoked keys and lingering strangers.
func (s *Server) check() {
	tick := time.NewTicker(checkInterval)
	defer tick.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-tick.C:
		}
		s.mu.Lock()
		peers := make([]*peer, 0, len(s.peers))
		for p := range s.peers {
			peers = append(peers, p)
		}
		s.mu.Unlock()
		for _, p := range peers {
			known := p.name()
			_, ok, err := s.identify(p)
			if err != nil || ok || known == "" && time.Since(p.since) < strangerTime {
				continue
			}
			if known != "" {
				s.cfg.Log.Info("closing the connection of a revoked node", "node", known)
			}
			p.conn.CloseWithError(1, "unknown key")
		}
	}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	p := r.Context().Value(peerKey{}).(*peer)
	if r.URL.Path == joinPath {
		s.join(w, r, p)
		return
	}
	name, ok, err := s.identify(p)
	switch {
	case err != nil:
		s.cfg.Log.Error("look up node key", "err", err)
		writeError(w, http.StatusInternalServerError, "look up node key")
		return
	case !ok:
		writeError(w, http.StatusUnauthorized, "this key is not, or no longer, a node's")
		return
	}
	if r.URL.Path == helloPath {
		writeJSON(w, http.StatusOK, hello{Node: name, RelayLimit: s.cfg.RelayLimit})
		return
	}
	// The node's own part of the node API; the handler checks its token too.
	if rest, isNode := strings.CutPrefix(r.URL.Path, "/nodes/"); isNode {
		if as, _, _ := strings.Cut(rest, "/"); as != name {
			writeError(w, http.StatusUnauthorized, "this key belongs to another node")
			return
		}
	}
	if bulk(r.URL.Path) {
		w = &limitedResponse{ResponseWriter: w, ctx: r.Context(), limit: &p.limit, relayed: func() bool { return relayed(p.conn) }}
	}
	s.cfg.Handler.ServeHTTP(w, r)
}

func (s *Server) join(w http.ResponseWriter, r *http.Request, p *peer) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "join requires POST")
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "decode join request")
		return
	}
	reply, err := s.cfg.Join(req.Token, p.id)
	switch {
	case errors.Is(err, ErrBadInvite):
		s.cfg.Log.Warn("refused a join over iroh", "id", p.id)
		writeError(w, http.StatusUnauthorized, err.Error())
	case err != nil:
		s.cfg.Log.Error("join node", "err", err)
		writeError(w, http.StatusInternalServerError, "join failed")
	default:
		s.cfg.Log.Info("node joined over iroh", "node", reply.Node, "id", p.id)
		writeJSON(w, http.StatusOK, reply)
	}
}

// Path says how the node called name is connected: "direct", "relay" or, when
// it is not, "".
func (s *Server) Path(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := ""
	for p := range s.peers {
		if p.name() != name {
			continue
		}
		if !relayed(p.conn) {
			return "direct"
		}
		path = "relay"
	}
	return path
}

// Shutdown waits for requests to end, until ctx is done, and tells the nodes
// that the controller is gone. Register what ends endless requests with OnShutdown.
func (s *Server) Shutdown(ctx context.Context) error {
	err := s.http.Shutdown(ctx)
	s.mu.Lock()
	for p := range s.peers {
		p.conn.CloseWithError(0, "controller stopped")
	}
	s.mu.Unlock()
	s.cancel()
	shutdown(s.ep)
	return err
}

// OnShutdown has Shutdown call f first.
func (s *Server) OnShutdown(f func()) { s.http.RegisterOnShutdown(f) }

type peerKey struct{}

// NodeOf returns the name of the node that sent the request with context ctx
// over iroh, "" for a request that came another way.
func NodeOf(ctx context.Context) string {
	if p, ok := ctx.Value(peerKey{}).(*peer); ok {
		return p.name()
	}
	return ""
}

// stream is a node's connection to the HTTP server.
type stream struct {
	net.Conn
	peer *peer
}

func (c *stream) CloseWrite() error { return c.Conn.(interface{ CloseWrite() error }).CloseWrite() }

// RemoteAddr names the peer by its key, because its network address is unknown
// behind a relay.
func (c *stream) RemoteAddr() net.Addr { return peerAddr(c.peer.id) }

type peerAddr string

func (peerAddr) Network() string  { return "iroh" }
func (a peerAddr) String() string { return string(a) + ":0" }

// listener gives the HTTP server the streams.
type listener struct {
	s      *Server
	closed context.Context
	close  context.CancelFunc
}

func (l listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.s.streams:
		return c, nil
	case <-l.closed.Done():
		return nil, net.ErrClosed
	}
}

// Close ends Accept; http.Server.Shutdown waits for that.
func (l listener) Close() error   { l.close(); return nil }
func (l listener) Addr() net.Addr { return peerAddr(l.s.cfg.Key.ID()) }

// hello is the answer to helloPath.
type hello struct {
	Node       string `json:"node"`
	RelayLimit int64  `json:"relay_limit"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
