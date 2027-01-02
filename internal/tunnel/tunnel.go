// Package tunnel carries HTTP between nodes and the controller over iroh: QUIC
// connections addressed by public key, direct where the networks allow it and
// through a relay where they do not (ROADMAP.md §4).
//
// The controller has a permanent key and runs a Server beside its normal
// listener. An Invite carries that key, addresses and a one-time token; a node
// joins with it under a key of its own and then reaches the controller through
// a Client. Every connection from a node is one QUIC stream.
package tunnel

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
	"github.com/tmc/go-iroh/relay"
)

const (
	alpn = "turnstile/1"
	// idleTimeout is how long a connection survives without an answer. Each
	// side sends keepalives, so a silent peer is gone.
	idleTimeout = 10 * time.Second
	// maxStreams bounds a node's concurrent connections to the controller.
	maxStreams = 1024

	joinPath  = "/iroh/join"
	helloPath = "/iroh/hello"

	invitePrefix = "tsinvite1-"
	// MaxAdvertised bounds the addresses offered for direct paths: too many
	// make go-iroh refuse the connection.
	MaxAdvertised   = 3
	networkInterval = 5 * time.Second
	shutdownTimeout = 2 * time.Second
)

// Address is where a controller can be reached.
type Address struct {
	ID     string           `json:"id"` // its public key
	IPs    []netip.AddrPort `json:"ips,omitempty"`
	Relays []string         `json:"relays,omitempty"`
}

func (a Address) endpoint() (netaddr.EndpointAddr, error) {
	id, err := key.ParseEndpointID(a.ID)
	if err != nil {
		return netaddr.EndpointAddr{}, fmt.Errorf("controller key: %w", err)
	}
	urls, err := parseRelays(a.Relays)
	if err != nil {
		return netaddr.EndpointAddr{}, err
	}
	addr := netaddr.NewEndpointAddr(id)
	for _, ip := range a.IPs {
		addr = addr.WithIP(ip)
	}
	for _, u := range urls {
		addr = addr.WithRelayURL(u)
	}
	return addr, nil
}

// Invite lets one node join.
type Invite struct {
	Controller Address `json:"controller"`
	Node       string  `json:"node"`  // the name it joins as
	Token      string  `json:"token"` // one-time
}

func (i Invite) String() string {
	raw, _ := json.Marshal(i) // cannot fail
	return invitePrefix + base64.RawURLEncoding.EncodeToString(raw)
}

// ParseInvite reads what Invite.String wrote.
func ParseInvite(s string) (Invite, error) {
	var i Invite
	enc, ok := strings.CutPrefix(strings.TrimSpace(s), invitePrefix)
	if !ok {
		return i, errors.New("not an invite of this version of turnstile (" + invitePrefix + "…)")
	}
	raw, err := base64.RawURLEncoding.DecodeString(enc)
	if err == nil {
		err = json.Unmarshal(raw, &i)
	}
	if err != nil {
		return i, errors.New("the invite is damaged or incomplete")
	}
	if i.Node == "" || i.Token == "" {
		return i, errors.New("the invite is incomplete")
	}
	_, err = i.Controller.endpoint()
	return i, err
}

// Key is an endpoint's secret key.
type Key struct{ secret key.SecretKey }

// ID is the public key, which addresses the endpoint.
func (k Key) ID() string { return k.secret.Public().EndpointID().String() }

// LoadKey reads the key at path, creating one if there is none.
func LoadKey(path string) (Key, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return createKey(path)
	}
	if err != nil {
		return Key{}, err
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		return Key{}, fmt.Errorf("%s holds no key", path) // err could quote it
	}
	sk, err := key.SecretKeyFromSlice(b)
	if err != nil {
		return Key{}, fmt.Errorf("%s holds no key", path)
	}
	return Key{sk}, nil
}

func createKey(path string) (Key, error) {
	sk, err := key.GenerateSecretKey()
	if err != nil {
		return Key{}, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return Key{}, err
	}
	b := sk.Bytes()
	tmp, err := os.CreateTemp(filepath.Dir(path), ".key-") // mode 0600
	if err != nil {
		return Key{}, err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(hex.EncodeToString(b[:]) + "\n")
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return Key{}, err
	}
	err = os.Link(tmp.Name(), path) // unlike a rename, keeps a key that appeared meanwhile
	if errors.Is(err, fs.ErrExist) {
		return LoadKey(path)
	}
	return Key{sk}, err
}

// DefaultRelays are the public relays of the iroh project.
func DefaultRelays() []string {
	urls := relay.DefaultMap().URLs()
	out := make([]string, len(urls))
	for i, u := range urls {
		out[i] = u.String()
	}
	return out
}

// CheckRelays reports the first invalid relay URL.
func CheckRelays(urls []string) error {
	_, err := parseRelays(urls)
	return err
}

func parseRelays(urls []string) ([]netaddr.RelayURL, error) {
	out := make([]netaddr.RelayURL, len(urls))
	for i, s := range urls {
		u, err := netaddr.ParseRelayURL(s)
		if err != nil {
			return nil, fmt.Errorf("relay %q: %w", s, err)
		}
		out[i] = u
	}
	return out, nil
}

func relayConfig(u netaddr.RelayURL) relay.Config {
	return relay.NewConfig(u, &relay.QUICConfig{Port: relay.DefaultQUICPort})
}

func relayMap(urls []netaddr.RelayURL) *relay.Map {
	configs := make([]relay.Config, len(urls))
	for i, u := range urls {
		configs[i] = relayConfig(u)
	}
	return relay.NewMap(configs...)
}

func bind(ctx context.Context, k Key, relays []netaddr.RelayURL, extra ...iroh.Option) (*iroh.Endpoint, error) {
	return iroh.Bind(ctx, append([]iroh.Option{
		iroh.WithSecretKey(k.secret),
		iroh.WithRelayMode(relay.ModeCustom(relayMap(relays))),
		iroh.WithTransportConfig(&iroh.QUICTransportConfig{
			MaxIdleTimeout: idleTimeout, KeepAlivePeriod: idleTimeout / 4, MaxIncomingStreams: maxStreams,
		}),
	}, extra...)...)
}

// anyAddr is port on every address: [::], which takes IPv4 too, or 0.0.0.0
// where the kernel has no IPv6, as on some rented machines.
func anyAddr(port uint16) netip.AddrPort {
	if c, err := net.ListenPacket("udp6", "[::]:0"); err == nil {
		c.Close()
		return netip.AddrPortFrom(netip.IPv6Unspecified(), port)
	}
	return netip.AddrPortFrom(netip.IPv4Unspecified(), port)
}

// shutdown ends ep after its connections were closed.
func shutdown(ep *iroh.Endpoint) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	ep.Shutdown(ctx)
}

// followNetwork keeps offering ep's addresses for direct paths until it is
// closed. go-iroh offers no local addresses itself while it uses relays. fixed,
// if any, replace the machine's own.
func followNetwork(ep *iroh.Endpoint, fixed []netip.AddrPort) {
	var offered []netip.AddrPort
	for first := true; ; first = false {
		next := fixed
		if len(next) == 0 {
			next = LocalAddrs(ep.LocalAddr().Port())
		}
		if !slices.Equal(offered, next) {
			for _, a := range offered {
				if !slices.Contains(next, a) {
					ep.RemoveExternalAddr(a)
				}
			}
			for _, a := range next {
				ep.AddExternalAddr(a)
			}
			offered = next
			if !first {
				ep.NetworkChange()
			}
		}
		select {
		case <-ep.Closed():
			return
		case <-time.After(networkInterval):
		}
	}
}

// virtualInterfaces are name prefixes of interfaces that lead to VPNs,
// containers and VMs rather than to a LAN.
var virtualInterfaces = []string{"br-", "cali", "cni", "docker", "flannel", "lxc", "podman", "tailscale", "tap", "tun", "utun", "veth", "virbr", "vmnet", "wg", "zt"}

// LocalAddrs returns this machine's private IPv4 addresses with port,
// MaxAdvertised at most.
func LocalAddrs(port uint16) []netip.AddrPort {
	ifaces, err := net.Interfaces()
	if err != nil || port == 0 {
		return nil
	}
	var out []netip.AddrPort
	for _, i := range ifaces {
		if i.Flags&net.FlagUp == 0 || i.Flags&(net.FlagLoopback|net.FlagPointToPoint) != 0 ||
			slices.ContainsFunc(virtualInterfaces, func(p string) bool { return strings.HasPrefix(i.Name, p) }) {
			continue
		}
		addrs, _ := i.Addrs()
		for _, a := range addrs {
			p, err := netip.ParsePrefix(a.String())
			if err == nil && p.Addr().Is4() && p.Addr().IsPrivate() && len(out) < MaxAdvertised {
				out = append(out, netip.AddrPortFrom(p.Addr(), port))
			}
		}
	}
	return out
}

// relayAddrs is where go-iroh puts paths that are not plain UDP, as made-up
// addresses that never leave the process (its internal/socket/mappedaddrs.go).
var relayAddrs = netip.MustParsePrefix("fd15:70a:510b::/48")

// relayed reports whether conn's traffic goes through a relay. It asks for the
// address packets are sent to: the path that conn.Paths calls selected is only
// the preferred one, and go-iroh returns to the relay without changing it when a
// new direct path stays silent.
func relayed(conn *iroh.Conn) bool {
	a, ok := conn.RemoteAddr().(*net.UDPAddr)
	return ok && relayAddrs.Contains(a.AddrPort().Addr())
}
