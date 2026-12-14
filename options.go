package flybywire

import (
	"crypto/ed25519"
	"time"
)

type Config struct {
	NodeID          string
	DBPath          string
	SyncInterval    time.Duration
	MeshPort        int
	EnableMDNS      bool
	StaticPeers     []string
	RootPublicKey   ed25519.PublicKey
	NodePrivateKey  ed25519.PrivateKey
	OnModeChange    func(oldMode, newMode Mode, reason string)
	OnSlotCollision func(winnerEventID, loserRecordID, slot string)
}

type Option func(*Config)

func WithSyncInterval(d time.Duration) Option {
	return func(c *Config) {
		if d > 0 {
			c.SyncInterval = d
		}
	}
}

func WithMDNS(port int) Option {
	return func(c *Config) {
		c.EnableMDNS = true
		c.MeshPort = port
	}
}

func WithStaticPeers(peers ...string) Option {
	return func(c *Config) {
		c.StaticPeers = append(c.StaticPeers, peers...)
	}
}

func WithKeys(rootPub ed25519.PublicKey, nodePriv ed25519.PrivateKey) Option {
	return func(c *Config) {
		c.RootPublicKey = rootPub
		c.NodePrivateKey = nodePriv
	}
}

func WithModeHook(fn func(oldMode, newMode Mode, reason string)) Option {
	return func(c *Config) { c.OnModeChange = fn }
}

func WithCollisionHook(fn func(winnerEventID, loserRecordID, slot string)) Option {
	return func(c *Config) { c.OnSlotCollision = fn }
}
