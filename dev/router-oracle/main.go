// Command router-oracle checks the driver's scoped router tokens against the
// pinned agent-sandbox router's own authorizer (DESIGN.md, 10.2).
//
// It reads tests/vectors/router_scoped_token.json, whose tokens the driver's
// signer (trialpool/transport/router_auth.py) mints for fixed inputs, and
// requires the router's ScopedTokenAuthorizer to accept each token for its
// exact target and to refuse it for any other Sandbox, UID, namespace,
// port, path or method, after expiry, and under another key ID. It also
// requires the payload to be byte for byte what the router's own
// MintScopedTokenV2 writes for the same target, apart from the expiry,
// which that function takes from the wall clock.
//
//	go run . ../../tests/vectors/router_scoped_token.json
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"sigs.k8s.io/agent-sandbox/sandbox-router/authz"
)

type vectors struct {
	Seed      string `json:"seed"`
	KeyID     string `json:"key_id"`
	PublicKey string `json:"public_key"`
	Now       int64  `json:"now"`
	TTL       int64  `json:"ttl_s"`
	Cases     []struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		UID       string `json:"uid"`
		Port      int    `json:"port"`
		Path      string `json:"path"`
		Token     string `json:"token"`
	} `json:"cases"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: router-oracle VECTORS.json")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "router-oracle:", err)
		os.Exit(1)
	}
}

func run(file string) error {
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var v vectors
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	seed, err := base64.RawURLEncoding.DecodeString(v.Seed)
	if err != nil || len(seed) != ed25519.SeedSize {
		return errors.New("bad seed")
	}
	public := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	if got := base64.RawURLEncoding.EncodeToString(public); got != v.PublicKey {
		return fmt.Errorf("public key %s, want %s", got, v.PublicKey)
	}
	keys, err := authz.ParseScopedTokenVerificationKeys([]byte(
		fmt.Sprintf(`{"keys":[{"kid":%q,"publicKey":%q}]}`, v.KeyID, v.PublicKey)))
	if err != nil {
		return err
	}
	at := func(unix int64) *authz.ScopedTokenAuthorizer {
		a, err := authz.NewScopedTokenAuthorizer(authz.ScopedTokenOptions{
			VerificationKeys: keys,
			Clock:            func() time.Time { return time.Unix(unix, 0) },
		})
		if err != nil {
			panic(err)
		}
		return a
	}
	otherKeys, err := authz.ParseScopedTokenVerificationKeys([]byte(
		fmt.Sprintf(`{"keys":[{"kid":"other","publicKey":%q}]}`, v.PublicKey)))
	if err != nil {
		return err
	}
	otherKID, err := authz.NewScopedTokenAuthorizer(authz.ScopedTokenOptions{
		VerificationKeys: otherKeys,
		Clock:            func() time.Time { return time.Unix(v.Now, 0) },
	})
	if err != nil {
		return err
	}
	if len(v.Cases) == 0 {
		return errors.New("no cases")
	}
	checked := 0
	for i, c := range v.Cases {
		target := authz.AuthorizationTarget{
			Namespace: c.Namespace, SandboxName: c.Name, SandboxUID: c.UID,
			Port: c.Port, Method: "POST", Path: c.Path,
		}
		expect := func(what string, a *authz.ScopedTokenAuthorizer, method string, t authz.AuthorizationTarget, want error) error {
			req, err := http.NewRequest(method, "http://router"+c.Path, nil)
			if err != nil {
				return err
			}
			req.Header.Set("Authorization", "Bearer "+c.Token)
			got := a.Authorize(context.Background(), req, t)
			if !errors.Is(got, want) && !(want == nil && got == nil) {
				return fmt.Errorf("case %d (%s): got %v, want %v", i, what, got, want)
			}
			checked++
			return nil
		}
		changed := func(f func(*authz.AuthorizationTarget)) authz.AuthorizationTarget {
			t := target
			f(&t)
			return t
		}
		if err := samePayload(seed, v.KeyID, target, c.Token); err != nil {
			return fmt.Errorf("case %d: %w", i, err)
		}
		checked++
		checks := []error{
			expect("exact target", at(v.Now), "POST", target, nil),
			expect("last valid second", at(v.Now+v.TTL-1), "POST", target, nil),
			expect("at expiry", at(v.Now+v.TTL), "POST", target, authz.ErrUnauthenticated),
			expect("another key ID", otherKID, "POST", target, authz.ErrUnauthenticated),
			expect("another Sandbox", at(v.Now), "POST", changed(func(t *authz.AuthorizationTarget) { t.SandboxName += "x" }), authz.ErrForbidden),
			expect("another UID", at(v.Now), "POST", changed(func(t *authz.AuthorizationTarget) { t.SandboxUID = "11111111-2222-3333-4444-555555555555" }), authz.ErrForbidden),
			expect("another namespace", at(v.Now), "POST", changed(func(t *authz.AuthorizationTarget) { t.Namespace = "other" }), authz.ErrForbidden),
			expect("another port", at(v.Now), "POST", changed(func(t *authz.AuthorizationTarget) { t.Port++ }), authz.ErrForbidden),
			expect("another path", at(v.Now), "POST", changed(func(t *authz.AuthorizationTarget) { t.Path = "/process.v1.ProcessService/SendSignal" }), authz.ErrForbidden),
			expect("another method", at(v.Now), "GET", changed(func(t *authz.AuthorizationTarget) { t.Method = "GET" }), authz.ErrForbidden),
		}
		for _, err := range checks {
			if err != nil {
				return err
			}
		}
	}
	fmt.Printf("router-oracle: %d checks over %d tokens pass\n", checked, len(v.Cases))
	return nil
}

// samePayload compares token's version, key ID and payload with what the
// router's MintScopedTokenV2 writes for target, after setting the router
// token's expiry to the vector's.
func samePayload(seed []byte, keyID string, target authz.AuthorizationTarget, token string) error {
	upstream, err := authz.MintScopedTokenV2(ed25519.NewKeyFromSeed(seed), keyID, target, time.Minute)
	if err != nil {
		return err
	}
	ours, theirs := strings.Split(token, "."), strings.Split(upstream, ".")
	if len(ours) != 4 || len(theirs) != 4 {
		return errors.New("a token does not have four parts")
	}
	if ours[0] != theirs[0] || ours[1] != theirs[1] {
		return fmt.Errorf("prefix %s.%s, router writes %s.%s", ours[0], ours[1], theirs[0], theirs[1])
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(ours[2])
	if err != nil {
		return err
	}
	routers, err := base64.RawURLEncoding.Strict().DecodeString(theirs[2])
	if err != nil {
		return err
	}
	var a, b struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &a); err != nil {
		return err
	}
	if err := json.Unmarshal(routers, &b); err != nil {
		return err
	}
	routers = bytes.Replace(routers, []byte(fmt.Sprintf(`"exp":%d}`, b.Exp)), []byte(fmt.Sprintf(`"exp":%d}`, a.Exp)), 1)
	if !bytes.Equal(payload, routers) {
		return fmt.Errorf("payload %s, router writes %s", payload, routers)
	}
	return nil
}
