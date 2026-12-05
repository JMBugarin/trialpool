package users

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

const passwd = `root:x:0:0:root:/root:/bin/bash
# comment
+nis
app:x:1000:1000::/home/app:/bin/sh
1001:x:2000:2000::/home/numeric:/bin/sh
broken line
tpuser:x:1001:1001::/home/tpuser:/bin/sh
dup:x:3000:3000::/a:/bin/sh
dup:x:3001:3001::/b:/bin/sh
`

const group = `root:x:0:
app:x:1000:
extra:x:1500:app,tpuser
docker:x:999:tpuser
wheel:x:10:root, app
`

func resolve(t *testing.T, spec string, extra []uint32) Identity {
	t.Helper()
	id, err := Resolve(spec, strings.NewReader(passwd), strings.NewReader(group), extra)
	if err != nil {
		t.Fatalf("%q: %v", spec, err)
	}
	return id
}

func TestResolve(t *testing.T) {
	cases := []struct {
		spec   string
		extra  []uint32
		uid    uint32
		home   string
		groups []uint32
	}{
		{"root", nil, 0, "/root", []uint32{0, 10}},
		{"0", nil, 0, "/root", []uint32{0, 10}},
		{"app", nil, 1000, "/home/app", []uint32{1000, 1500}},
		{"tpuser", nil, 1001, "/home/tpuser", []uint32{999, 1001, 1500}},
		// An exact name wins over a numeric lookup.
		{"1001", nil, 2000, "/home/numeric", []uint32{2000}},
		{"1000", nil, 1000, "/home/app", []uint32{1000, 1500}},
		// R3-1: Pod-level groups join the set, deduplicated.
		{"app", []uint32{1500, 5, 5}, 1000, "/home/app", []uint32{5, 1000, 1500}},
		// The first entry for a duplicated name wins, as NSS files does.
		{"dup", nil, 3000, "/a", []uint32{3000}},
	}
	for _, c := range cases {
		id := resolve(t, c.spec, c.extra)
		if id.UID != c.uid || id.Home != c.home || !slices.Equal(id.Groups, c.groups) {
			t.Errorf("%q: %+v, want uid %d home %s groups %v", c.spec, id, c.uid, c.home, c.groups)
		}
	}
}

func TestResolveUnsupported(t *testing.T) {
	for spec, want := range map[string]error{
		"nobody":     ErrNoSuchUser,
		"4242":       ErrNoUIDEntry,
		"-1":         ErrNoSuchUser,
		"4294967295": ErrNoSuchUser,
		"+nis":       ErrNoSuchUser,
		" root":      ErrNoSuchUser,
	} {
		if _, err := Resolve(spec, strings.NewReader(passwd), strings.NewReader(group), nil); !errors.Is(err, want) {
			t.Errorf("%q: %v, want %v", spec, err, want)
		}
	}
	// Missing files mean no accounts.
	if _, err := Resolve("root", nil, nil, nil); !errors.Is(err, ErrNoSuchUser) {
		t.Errorf("no passwd: %v", err)
	}
	// A missing group file leaves the primary group plus Pod groups.
	id, err := Resolve("app", strings.NewReader(passwd), nil, []uint32{7})
	if err != nil || !slices.Equal(id.Groups, []uint32{7, 1000}) {
		t.Errorf("no group file: %+v %v", id, err)
	}
}

func TestParseID(t *testing.T) {
	for s, want := range map[string]bool{"0": true, "4294967294": true, "4294967295": false, "4294967296": false, "": false, "+1": false, "1a": false, "007": true} {
		if _, ok := ParseID(s); ok != want {
			t.Errorf("%q: %v", s, ok)
		}
	}
}
