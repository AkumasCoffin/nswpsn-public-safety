package update

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// SigningPublicKey is the publisher's ed25519 public key (standard base64 of
// the raw 32 bytes). deploy.sh sets it at build time:
//
//	-ldflags "-X <module>/internal/update.SigningPublicKey=<base64>"
//
// When it is set, every update must carry a valid signature in the manifest's
// "sig" map, or it is refused. When it is empty (a local dev build) updates are
// checked by sha256 alone, as before. The signer is
// backends/node/scripts/sign-node-artifacts.mjs; the signed text must match
// signedMessage below byte for byte.
var SigningPublicKey string

const sigPrefix = "ausaware-node-update-v1"

// ErrBadSignature means a signing key is built in and the manifest entry has
// no signature, or one that does not verify.
var ErrBadSignature = errors.New("update: signature missing or invalid")

func signedMessage(component, ver, platform, sha string) []byte {
	return []byte(strings.Join([]string{
		sigPrefix, component, strings.TrimSpace(ver), platform, strings.ToLower(strings.TrimSpace(sha)),
	}, "|"))
}

// SigningEnabled reports whether this build checks update signatures.
func SigningEnabled() bool { return strings.TrimSpace(SigningPublicKey) != "" }

// verifySignature checks the manifest signature for this platform's artifact
// of component (the key in node-versions.json, e.g. "agent", "pager-agent").
func verifySignature(component string, s ComponentSpec, sha string) error {
	key := strings.TrimSpace(SigningPublicKey)
	if key == "" {
		return nil
	}
	pub, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: built-in public key is unreadable", ErrBadSignature)
	}
	platform := platformKey()
	raw := strings.TrimSpace(s.Sig[platform])
	if raw == "" {
		return fmt.Errorf("%w: %s %s has no signature for %s", ErrBadSignature, component, s.Version, platform)
	}
	sig, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: %s %s signature is malformed", ErrBadSignature, component, s.Version)
	}
	if !ed25519.Verify(ed25519.PublicKey(pub), signedMessage(component, s.Version, platform, sha), sig) {
		return fmt.Errorf("%w: %s %s signature does not match", ErrBadSignature, component, s.Version)
	}
	return nil
}
