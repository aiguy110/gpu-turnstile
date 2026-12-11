package types

import (
	"testing"
	"time"
)

func TestClampMaxWait(t *testing.T) {
	def := 300 * time.Second
	s := time.Second
	cases := []struct {
		name      string
		key       KeyInfo
		requested time.Duration
		want      time.Duration
	}{
		{"unset key, omitted", KeyInfo{}, 0, def},
		{"unset key cannot undercut default", KeyInfo{}, 5 * s, def},
		{"unset key may wait longer", KeyInfo{}, 900 * s, 900 * s},
		{"key default", KeyInfo{MaxWaitSeconds: 600, MinMaxWaitSeconds: 120}, 0, 600 * s},
		{"raised to key minimum", KeyInfo{MaxWaitSeconds: 600, MinMaxWaitSeconds: 120}, 5 * s, 120 * s},
		{"between minimum and default", KeyInfo{MaxWaitSeconds: 600, MinMaxWaitSeconds: 120}, 200 * s, 200 * s},
		{"minimum falls back to key default", KeyInfo{MaxWaitSeconds: 2}, 1 * s, 2 * s},
	}
	for _, c := range cases {
		if got := c.key.ClampMaxWait(c.requested, def); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
