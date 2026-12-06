package sandboxd

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"testing"
)

// vectorsPath is shared with the driver's tests (tests/unit/test_router_auth.py).
// The vectors were computed with the openssl CLI, independently of both.
const vectorsPath = "../../../tests/vectors/sandboxd_token.json"

type vectors struct {
	Context string `json:"context"`
	Tokens  []struct {
		Seed      string `json:"seed"`
		PodUID    string `json:"pod_uid"`
		Container string `json:"container"`
		Token     string `json:"token"`
		Digest    string `json:"digest"`
	} `json:"tokens"`
	Seeds []struct {
		Text  string `json:"text"`
		Valid bool   `json:"valid"`
	} `json:"seeds"`
}

func load(t *testing.T) vectors {
	t.Helper()
	raw, err := os.ReadFile(vectorsPath)
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if v.Context != tokenContext || len(v.Tokens) == 0 || len(v.Seeds) == 0 {
		t.Fatalf("unexpected vector file: context %q, %d tokens, %d seeds", v.Context, len(v.Tokens), len(v.Seeds))
	}
	return v
}

func TestTokenVectors(t *testing.T) {
	for _, c := range load(t).Tokens {
		seed, err := base64.RawURLEncoding.DecodeString(c.Seed)
		if err != nil {
			t.Fatal(err)
		}
		token := Token(seed, c.PodUID, c.Container)
		if token != c.Token {
			t.Errorf("Token(%q, %q) = %q, want %q", c.PodUID, c.Container, token, c.Token)
		}
		if got := Digest(token); got != c.Digest || !ValidDigest(got) {
			t.Errorf("Digest(%q) = %q, want %q", token, got, c.Digest)
		}
	}
}

func TestSeedVectors(t *testing.T) {
	for _, c := range load(t).Seeds {
		seed, err := DecodeSeed(c.Text)
		if c.Valid && (err != nil || len(seed) != SeedLen) {
			t.Errorf("DecodeSeed(%q): %v, %d bytes; want a seed", c.Text, err, len(seed))
		}
		if !c.Valid && err == nil {
			t.Errorf("DecodeSeed(%q) accepted an invalid seed", c.Text)
		}
	}
}

func TestDigestShape(t *testing.T) {
	for s, want := range map[string]bool{
		Digest("x"):             true,
		"":                      false,
		Digest("x")[:63]:        false,
		Digest("x") + "0":       false,
		"A" + Digest("x")[1:]:   false,
		Digest("x")[:63] + "\n": false,
		"g" + Digest("x")[1:]:   false,
	} {
		if ValidDigest(s) != want {
			t.Errorf("ValidDigest(%q) = %v, want %v", s, !want, want)
		}
	}
}
