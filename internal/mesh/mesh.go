package mesh

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Dur09/flybywire/internal/crypto"
	"github.com/Dur09/flybywire/internal/store"
	"github.com/grandcat/zeroconf"
)

const ServiceType = "_flybywire._tcp"

type HLC struct {
	mu      sync.Mutex
	nodeID  string
	lastMs  int64
	logical int
}

func NewHLC(nodeID string) *HLC {
	return &HLC{nodeID: nodeID}
}

func (h *HLC) Next() string {
	h.mu.Lock()
	defer h.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	if nowMs > h.lastMs {
		h.lastMs = nowMs
		h.logical = 0
	} else {
		h.logical++
	}
	return fmt.Sprintf("%016d:%04d:%s", h.lastMs, h.logical, h.nodeID)
}

func (h *HLC) Observe(remoteTS string) {
	var remMs int64
	var remLog int
	if _, err := fmt.Sscanf(remoteTS, "%016d:%04d:", &remMs, &remLog); err != nil {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	maxMs := max(nowMs, max(h.lastMs, remMs))
	switch {
	case maxMs == h.lastMs && maxMs == remMs:
		h.logical = max(h.logical, remLog) + 1
	case maxMs == h.lastMs:
		h.logical++
	case maxMs == remMs:
		h.logical = remLog + 1
	default:
		h.logical = 0
	}
	h.lastMs = maxMs
}

type Peer struct {
	NodeID   string    `json:"node_id"`
	URL      string    `json:"url"`
	LastSeen time.Time `json:"last_seen"`
	Source   string    `json:"source"`
}

type Manager struct {
	nodeID string
	port   int
	auth   *crypto.Authority
	st     *store.Store
	hlc    *HLC
	client *http.Client

	mu    sync.RWMutex
	peers map[string]Peer
}

func NewManager(nodeID string, port int, auth *crypto.Authority, st *store.Store, staticPeers []string) *Manager {
	m := &Manager{
		nodeID: nodeID,
		port:   port,
		auth:   auth,
		st:     st,
		hlc:    NewHLC(nodeID),
		client: &http.Client{Timeout: 400 * time.Millisecond},
		peers:  make(map[string]Peer),
	}
	for _, raw := range staticPeers {
		u := strings.TrimRight(strings.TrimSpace(raw), "/")
		if u == "" || strings.HasSuffix(u, fmt.Sprintf(":%d", port)) {
			continue
		}
		m.peers[u] = Peer{NodeID: u, URL: u, LastSeen: time.Now(), Source: "static"}
	}
	return m
}

func (m *Manager) AddPeer(rawURL string) {
	u := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if u == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.peers[u] = Peer{NodeID: u, URL: u, LastSeen: time.Now(), Source: "static"}
}

func (m *Manager) NextHLC() string { return m.hlc.Next() }

func (m *Manager) Start(ctx context.Context, enableMDNS bool) {
	if enableMDNS {
		srv, err := zeroconf.Register(
			m.nodeID,
			ServiceType,
			"local.",
			m.port,
			[]string{"node_id=" + m.nodeID, "fp=" + m.auth.Fingerprint()},
			nil,
		)
		if err == nil {
			go func() {
				<-ctx.Done()
				srv.Shutdown()
			}()
			go m.browseMDNS(ctx)
		}
	}
	go m.antiEntropyLoop(ctx)
}

func (m *Manager) browseMDNS(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		resolver, err := zeroconf.NewResolver(nil)
		if err != nil {
			time.Sleep(5 * time.Second)
			continue
		}
		entries := make(chan *zeroconf.ServiceEntry, 16)
		bCtx, cancel := context.WithTimeout(ctx, 15*time.Second)

		go func() {
			for entry := range entries {
				var peerID, fp string
				for _, txt := range entry.Text {
					if strings.HasPrefix(txt, "node_id=") {
						peerID = strings.TrimPrefix(txt, "node_id=")
					} else if strings.HasPrefix(txt, "fp=") {
						fp = strings.TrimPrefix(txt, "fp=")
					}
				}
				if peerID == "" || peerID == m.nodeID || fp != m.auth.Fingerprint() {
					continue
				}
				host := "127.0.0.1"
				if len(entry.AddrIPv4) > 0 {
					host = entry.AddrIPv4[0].String()
				}
				m.mu.Lock()
				m.peers[peerID] = Peer{
					NodeID:   peerID,
					URL:      fmt.Sprintf("http://%s:%d", host, entry.Port),
					LastSeen: time.Now(),
					Source:   "mdns",
				}
				m.mu.Unlock()
			}
		}()

		_ = resolver.Browse(bCtx, ServiceType, "local.", entries)
		<-bCtx.Done()
		cancel()
	}
}

func (m *Manager) ActivePeers() []Peer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Peer
	for _, p := range m.peers {
		if p.Source == "static" || time.Since(p.LastSeen) < 45*time.Second {
			out = append(out, p)
		}
	}
	return out
}

func (m *Manager) Broadcast(mut store.RawMutation) {
	peers := m.ActivePeers()
	if len(peers) == 0 {
		return
	}
	body, _ := json.Marshal(mut)
	for _, p := range peers {
		go func(peer Peer) {
			req, err := http.NewRequest(http.MethodPost, peer.URL+"/mesh/v1/gossip/push", bytes.NewReader(body))
			if err != nil {
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := m.client.Do(req)
			if err == nil {
				resp.Body.Close()
			}
		}(p)
	}
}

func (m *Manager) Ingest(mut store.RawMutation) error {
	if mut.OriginTerminalID == "" || mut.OriginTerminalID == m.nodeID {
		return nil
	}
	if !crypto.VerifyNodeEvent(mut.OriginTerminalID, Canonical(mut), mut.Signature) {
		return fmt.Errorf("invalid Ed25519 signature from %s", mut.OriginTerminalID)
	}
	m.hlc.Observe(mut.HLCTS)
	_, err := m.st.ApplyPeer(mut)
	return err
}

func (m *Manager) antiEntropyLoop(ctx context.Context) {
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, p := range m.ActivePeers() {
				resp, err := m.client.Get(p.URL + "/mesh/v1/gossip/dump")
				if err != nil {
					continue
				}
				var list []store.RawMutation
				if json.NewDecoder(resp.Body).Decode(&list) == nil {
					for _, mut := range list {
						_ = m.Ingest(mut)
					}
				}
				resp.Body.Close()
			}
		}
	}
}

func Canonical(m store.RawMutation) string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%s", m.EventID, m.OriginTerminalID, m.HLCTS, m.RecordID, m.NewStatus, m.ExclusiveSlot)
}
