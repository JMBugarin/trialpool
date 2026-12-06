// Package proxyvec checks the shared proxy vectors against Go's own
// net/http.ProxyFromEnvironment, the reference the Python host's proxy
// selection matches (DESIGN.md section 9). It holds tests only.
package proxyvec

import (
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"testing"
)

const vectorsPath = "../../../tests/vectors/proxy_env.json"

type answer struct {
	Proxy *string `json:"proxy"`
	Error bool    `json:"error"`
}

type vector struct {
	URL string            `json:"url"`
	Env map[string]string `json:"env"`
	answer
}

// TestMain answers one case when the test binary runs itself as a helper:
// ProxyFromEnvironment reads the environment once per process.
func TestMain(m *testing.M) {
	if os.Getenv("PROXYVEC_HELPER") == "1" {
		u, err := url.Parse(os.Getenv("PROXYVEC_URL"))
		if err != nil {
			os.Exit(2)
		}
		proxy, err := http.ProxyFromEnvironment(&http.Request{URL: u})
		got := answer{Error: err != nil}
		if proxy != nil {
			s := proxy.String()
			got.Proxy = &s
		}
		if json.NewEncoder(os.Stdout).Encode(got) != nil {
			os.Exit(2)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestProxyFromEnvironmentMatchesTheVectors(t *testing.T) {
	raw, err := os.ReadFile(vectorsPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Cases []vector `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Cases) == 0 {
		t.Fatal("no proxy vectors")
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range doc.Cases {
		cmd := exec.Command(self)
		// Only the case's variables: nothing from this process leaks in.
		// GORACE is no proxy setting; it stops a race build from waiting
		// a second before each helper exits.
		cmd.Env = []string{"PROXYVEC_HELPER=1", "PROXYVEC_URL=" + c.URL, "GORACE=atexit_sleep_ms=0"}
		for name, value := range c.Env {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%s %v: helper failed: %v", c.URL, c.Env, err)
		}
		var got answer
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatalf("%s %v: %v", c.URL, c.Env, err)
		}
		if got.Error != c.Error || !sameProxy(got.Proxy, c.Proxy) {
			t.Errorf("%s %v: Go selects %s (error %v), the vector says %s (error %v)",
				c.URL, c.Env, show(got.Proxy), got.Error, show(c.Proxy), c.Error)
		}
	}
}

func sameProxy(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func show(p *string) string {
	if p == nil {
		return "no proxy"
	}
	return *p
}
