package pathsearch

import (
	"slices"
	"testing"
)

func TestCandidates(t *testing.T) {
	cases := []struct {
		cmd, path string
		has       bool
		want      []string
	}{
		{"ls", "/a:/b/", true, []string{"/a/ls", "/b/ls"}},
		{"ls", "", false, []string{"/usr/local/sbin/ls", "/usr/local/bin/ls", "/usr/sbin/ls", "/usr/bin/ls", "/sbin/ls", "/bin/ls"}},
		{"ls", "", true, []string{"ls"}},
		{"ls", "/a::/b", true, []string{"/a/ls", "ls", "/b/ls"}},
		{"ls", "/", true, []string{"/ls"}},
		{"./x", "/a", true, []string{"./x"}},
		{"/bin/sh", "/a", true, []string{"/bin/sh"}},
		{"", "/a", true, nil},
	}
	for _, c := range cases {
		if got := Candidates(c.cmd, c.path, c.has); !slices.Equal(got, c.want) {
			t.Errorf("%q %q %v: %v, want %v", c.cmd, c.path, c.has, got, c.want)
		}
	}
}
