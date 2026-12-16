package update

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func withKey(t *testing.T, pub ed25519.PublicKey) {
	t.Helper()
	old := SigningPublicKey
	SigningPublicKey = base64.StdEncoding.EncodeToString(pub)
	t.Cleanup(func() { SigningPublicKey = old })
}

func signedSpec(priv ed25519.PrivateKey, component, ver, sha string) ComponentSpec {
	sig := ed25519.Sign(priv, signedMessage(component, ver, platformKey(), sha))
	return ComponentSpec{
		Version: ver,
		Sig:     map[string]string{platformKey(): base64.StdEncoding.EncodeToString(sig)},
	}
}

func TestVerifySignature(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("ab", 32)

	t.Run("no key built in: not checked", func(t *testing.T) {
		old := SigningPublicKey
		SigningPublicKey = ""
		t.Cleanup(func() { SigningPublicKey = old })
		if err := verifySignature("agent", ComponentSpec{Version: "1.0.0"}, sha); err != nil {
			t.Fatalf("want nil, got %v", err)
		}
	})

	withKey(t, pub)

	t.Run("valid signature passes", func(t *testing.T) {
		if err := verifySignature("agent", signedSpec(priv, "agent", "1.0.0", sha), sha); err != nil {
			t.Fatalf("want nil, got %v", err)
		}
	})
	t.Run("hash case does not matter", func(t *testing.T) {
		if err := verifySignature("agent", signedSpec(priv, "agent", "1.0.0", sha), strings.ToUpper(sha)); err != nil {
			t.Fatalf("want nil, got %v", err)
		}
	})

	bad := map[string]func() (string, ComponentSpec, string){
		"unsigned": func() (string, ComponentSpec, string) {
			return "agent", ComponentSpec{Version: "1.0.0"}, sha
		},
		"other sha": func() (string, ComponentSpec, string) {
			return "agent", signedSpec(priv, "agent", "1.0.0", sha), strings.Repeat("cd", 32)
		},
		"other version": func() (string, ComponentSpec, string) {
			s := signedSpec(priv, "agent", "1.0.0", sha)
			s.Version = "1.0.1"
			return "agent", s, sha
		},
		"other component": func() (string, ComponentSpec, string) {
			return "pager-agent", signedSpec(priv, "agent", "1.0.0", sha), sha
		},
		"other key": func() (string, ComponentSpec, string) {
			_, other, _ := ed25519.GenerateKey(rand.Reader)
			return "agent", signedSpec(other, "agent", "1.0.0", sha), sha
		},
		"garbage": func() (string, ComponentSpec, string) {
			return "agent", ComponentSpec{Version: "1.0.0", Sig: map[string]string{platformKey(): "!!"}}, sha
		},
	}
	for name, mk := range bad {
		t.Run(name, func(t *testing.T) {
			comp, spec, s := mk()
			if err := verifySignature(comp, spec, s); !errors.Is(err, ErrBadSignature) {
				t.Fatalf("want ErrBadSignature, got %v", err)
			}
		})
	}
}

// The signer (backends/node/scripts/sign-node-artifacts.mjs) builds the same
// text; this pins the format so a change on one side shows up here.
func TestSignedMessageFormat(t *testing.T) {
	got := string(signedMessage("rdio", " 6.14.1-beta.7 ", "linux-amd64", "ABCD"))
	want := "ausaware-node-update-v1|rdio|6.14.1-beta.7|linux-amd64|abcd"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
