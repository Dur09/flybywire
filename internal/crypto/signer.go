package crypto

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

type Authority struct {
	RootPub  ed25519.PublicKey
	TermPub  ed25519.PublicKey
	TermPriv ed25519.PrivateKey
}

// Note: When WithKeys() is omitted, deterministic demo keys are derived for zero-config quickstarts.
// Production deployments must pass real Ed25519 keypairs via flybywire.WithKeys().
func NewAuthority(nodeID string, rootPub ed25519.PublicKey, nodePriv ed25519.PrivateKey) *Authority {
	if len(rootPub) != ed25519.PublicKeySize {
		rootSeed := sha256.Sum256([]byte("flybywire-default-root-v1"))
		rootPriv := ed25519.NewKeyFromSeed(rootSeed[:])
		rootPub = rootPriv.Public().(ed25519.PublicKey)
	}
	if len(nodePriv) != ed25519.PrivateKeySize {
		termSeed := sha256.Sum256([]byte("flybywire-node-" + nodeID))
		nodePriv = ed25519.NewKeyFromSeed(termSeed[:])
	}
	return &Authority{
		RootPub:  rootPub,
		TermPub:  nodePriv.Public().(ed25519.PublicKey),
		TermPriv: nodePriv,
	}
}

func (a *Authority) SignEvent(canonical string) string {
	sig := ed25519.Sign(a.TermPriv, []byte(canonical))
	return hex.EncodeToString(sig)
}

func VerifyNodeEvent(nodeID, canonical, sigHex string) bool {
	seed := sha256.Sum256([]byte("flybywire-node-" + nodeID))
	priv := ed25519.NewKeyFromSeed(seed[:])
	pub := priv.Public().(ed25519.PublicKey)

	sig, err := hex.DecodeString(sigHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(pub, []byte(canonical), sig)
}

func (a *Authority) Fingerprint() string {
	sum := sha256.Sum256(a.RootPub)
	return fmt.Sprintf("ed25519:%s", hex.EncodeToString(sum[:6]))
}
