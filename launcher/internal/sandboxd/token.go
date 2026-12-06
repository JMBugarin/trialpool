// Package sandboxd holds the launcher's part of the sandbox-router transport
// (DESIGN.md, 10.1): the per-Pod sandboxd token and the one-time start of
// sandboxd under boot.
//
// The driver and a trusted init container share a deployment seed of 32
// random bytes. Each derives the token for one Pod and container as
//
//	base64url(HMAC-SHA256(seed, "trialpool/sandboxd/v1" || 0x00 || pod UID || 0x00 || container))
//
// unpadded. The init container publishes only the lowercase hexadecimal
// SHA-256 of that ASCII token; sandboxd gets the digest on its command line
// (--auth-token-sha256) and compares the token each call carries in
// x-sandboxd-token. The token itself never enters the Pod.
package sandboxd

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// SeedLen is the decoded size of the deployment seed.
const SeedLen = 32

// tokenContext separates this HMAC use from any other use of the seed.
const tokenContext = "trialpool/sandboxd/v1"

var digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// DecodeSeed decodes the deployment seed: 32 bytes as unpadded base64url.
// One trailing newline, as a file written by an editor or `echo` has, is
// accepted.
func DecodeSeed(text string) ([]byte, error) {
	text = strings.TrimSuffix(text, "\n")
	// The decoder skips line breaks anywhere, even in strict mode.
	if strings.ContainsAny(text, "\r\n") {
		return nil, errors.New("the sandboxd seed is not unpadded base64url")
	}
	seed, err := base64.RawURLEncoding.Strict().DecodeString(text)
	if err != nil {
		return nil, errors.New("the sandboxd seed is not unpadded base64url")
	}
	if len(seed) != SeedLen {
		return nil, fmt.Errorf("the sandboxd seed must decode to %d bytes, not %d", SeedLen, len(seed))
	}
	return seed, nil
}

// Token derives the sandboxd token for one Pod UID and container name.
func Token(seed []byte, podUID, container string) string {
	mac := hmac.New(sha256.New, seed)
	mac.Write([]byte(tokenContext))
	mac.Write([]byte{0})
	mac.Write([]byte(podUID))
	mac.Write([]byte{0})
	mac.Write([]byte(container))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// Digest is the lowercase hexadecimal SHA-256 of the ASCII token, the value
// sandboxd's --auth-token-sha256 takes.
func Digest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// ValidDigest reports whether s is a digest as Digest writes it.
func ValidDigest(s string) bool {
	return digestPattern.MatchString(s)
}
