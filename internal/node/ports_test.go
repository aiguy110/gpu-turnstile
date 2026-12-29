package node

import (
	"net"
	"sync/atomic"
	"testing"
)

func TestTCPCheckNeedsAListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var hold atomic.Bool
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if !hold.Load() {
				c.Close() // what a rootless runtime does with nothing listening inside
				continue
			}
			defer c.Close()
		}
	}()
	if (ReadyCheck{}).probe(t.Context(), ln.Addr().String()) {
		t.Fatal("ready although the connection was closed at once")
	}
	hold.Store(true)
	if !(ReadyCheck{}).probe(t.Context(), ln.Addr().String()) {
		t.Fatal("not ready although the connection stayed open")
	}
}
