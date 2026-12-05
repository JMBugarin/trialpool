//go:build linux

package serve

import (
	"strings"
	"testing"
)

func TestFinalEnv(t *testing.T) {
	home := "/home/u"
	base := []string{"PATH=/bin", "HOME=/root", "A=1", "A=dup", "AB=2"}
	got := finalEnv(base, &home, [][]byte{[]byte("A=3"), []byte("NEW="), []byte("PATH=/x")})
	var s []string
	for _, kv := range got {
		s = append(s, string(kv))
	}
	if strings.Join(s, " ") != "PATH=/x HOME=/home/u A=3 AB=2 NEW=" {
		t.Fatalf("%v", s)
	}
	// The caller's HOME wins over passwd; absent home keeps the base.
	got = finalEnv([]string{"HOME=/root"}, &home, [][]byte{[]byte("HOME=/c")})
	if len(got) != 1 || string(got[0]) != "HOME=/c" {
		t.Fatalf("%q", got)
	}
	got = finalEnv([]string{"HOME=/root"}, nil, nil)
	if len(got) != 1 || string(got[0]) != "HOME=/root" {
		t.Fatalf("%q", got)
	}
}
