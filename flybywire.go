package flybywire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/Dur09/flybywire/internal/crypto"
	"github.com/Dur09/flybywire/internal/mesh"
	"github.com/Dur09/flybywire/internal/store"
)

type Node[T any] struct {
	cfg      Config
	upstream Upstream[T]
	auth     *crypto.Authority
	st       *store.Store
	meshMgr  *mesh.Manager
	syncMu   sync.Mutex

	mu      sync.RWMutex
	mode    Mode
	lastErr string
	cancel  context.CancelFunc
}

func New[T any](nodeID, dbPath string, upstream Upstream[T], opts ...Option) (*Node[T], error) {
	if nodeID == "" || upstream == nil {
		return nil, errors.New("flybywire: nodeID and upstream are required")
	}
	cfg := Config{
		NodeID:       nodeID,
		DBPath:       dbPath,
		SyncInterval: 3 * time.Second,
		MeshPort:     9090,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	auth := crypto.NewAuthority(nodeID, cfg.RootPublicKey, cfg.NodePrivateKey)
	st, err := store.Open(cfg.DBPath, cfg.OnSlotCollision)
	if err != nil {
		return nil, err
	}
	meshMgr := mesh.NewManager(nodeID, cfg.MeshPort, auth, st, cfg.StaticPeers)

	return &Node[T]{
		cfg:      cfg,
		upstream: upstream,
		auth:     auth,
		st:       st,
		meshMgr:  meshMgr,
		mode:     ModeOnline,
	}, nil
}

func (n *Node[T]) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	n.cancel = cancel

	n.meshMgr.Start(runCtx, n.cfg.EnableMDNS)
	n.syncTick(runCtx)
	go n.syncLoop(runCtx)
	return nil
}

func (n *Node[T]) Close() error {
	if n.cancel != nil {
		n.cancel()
	}
	return n.st.Close()
}

func (n *Node[T]) Mode() (Mode, string) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.mode, n.lastErr
}

func (n *Node[T]) Peers() []mesh.Peer {
	return n.meshMgr.ActivePeers()
}

func (n *Node[T]) AddPeer(peerURL string) {
	n.meshMgr.AddPeer(peerURL)
}

func (n *Node[T]) Get(ctx context.Context, id string) (Record[T], error) {
	raw, err := n.st.Get(id)
	if errors.Is(err, store.ErrNotFound) {
		return Record[T]{}, ErrNotFound
	}
	if err != nil {
		return Record[T]{}, err
	}
	return toTypedRecord[T](raw)
}

func (n *Node[T]) Query(ctx context.Context, partition, text string) ([]Record[T], error) {
	raws, err := n.st.Query(partition, text)
	if err != nil {
		return nil, err
	}
	out := make([]Record[T], 0, len(raws))
	for _, raw := range raws {
		rec, err := toTypedRecord[T](raw)
		if err == nil {
			out = append(out, rec)
		}
	}
	return out, nil
}

func (n *Node[T]) Mutate(ctx context.Context, req MutateRequest[T]) (Record[T], Mutation[T], error) {
	cur, err := n.Get(ctx, req.RecordID)
	if err != nil {
		return Record[T]{}, Mutation[T]{}, err
	}

	nextData := cur.Data
	if req.Patch != nil {
		nextData = req.Patch(cur.Data)
	}
	dataBytes, err := json.Marshal(nextData)
	if err != nil {
		return Record[T]{}, Mutation[T]{}, err
	}

	slot := ""
	if req.HoldSlot {
		slot = req.ExclusiveSlot
	}
	action := req.Action
	if action == "" {
		action = "TRANSITION_" + req.NewStatus
	}

	rawMut := store.RawMutation{
		EventID:          fmt.Sprintf("%s-%d", n.cfg.NodeID, time.Now().UnixNano()),
		OriginTerminalID: n.cfg.NodeID,
		HLCTS:            n.meshMgr.NextHLC(),
		RecordID:         req.RecordID,
		Partition:        cur.Partition,
		Action:           action,
		NewStatus:        req.NewStatus,
		ExclusiveSlot:    slot,
		DataJSON:         dataBytes,
		CreatedAt:        time.Now().Unix(),
	}
	rawMut.Signature = n.auth.SignEvent(mesh.Canonical(rawMut))

	updatedRaw, committedRaw, err := n.st.CommitLocal(rawMut)
	if errors.Is(err, store.ErrSlotConflict) {
		return Record[T]{}, Mutation[T]{}, fmt.Errorf("%w: %v", ErrSlotConflict, err)
	}
	if err != nil {
		return Record[T]{}, Mutation[T]{}, err
	}

	n.meshMgr.Broadcast(committedRaw)

	rec, _ := toTypedRecord[T](updatedRaw)
	mut, _ := toTypedMutation[T](committedRaw)
	return rec, mut, nil
}

// MeshHandler exposes /mesh/v1/gossip/push and /mesh/v1/gossip/dump for LAN peer sync.
func (n *Node[T]) MeshHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /mesh/v1/gossip/push", func(w http.ResponseWriter, r *http.Request) {
		var mut store.RawMutation
		if err := json.NewDecoder(r.Body).Decode(&mut); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := n.meshMgr.Ingest(mut); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /mesh/v1/gossip/dump", func(w http.ResponseWriter, r *http.Request) {
		list, err := n.st.RecentEvents(200)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(list)
	})
	return mux
}

func (n *Node[T]) syncLoop(ctx context.Context) {
	ticker := time.NewTicker(n.cfg.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.syncTick(ctx)
		}
	}
}

func (n *Node[T]) syncTick(ctx context.Context) {
	if !n.syncMu.TryLock() {
		return
	}
	defer n.syncMu.Unlock()
	if err := n.upstream.HealthCheck(ctx); err != nil {
		n.setMode(ModeSurvivalOffline, err.Error())
		return
	}

	pending, err := n.st.PendingLocal()
	if err == nil && len(pending) > 0 {
		n.setMode(ModeRecovering, "")
		for _, raw := range pending {
			typedMut, err := toTypedMutation[T](raw)
			if err != nil {
				continue
			}
			err = n.upstream.ReplayMutation(ctx, typedMut)
			switch {
			case err == nil:
				_ = n.st.MarkStatus(raw.EventID, "SYNCED", "")
			case errors.Is(err, ErrConflict):
				_ = n.st.MarkStatus(raw.EventID, "CONFLICT", err.Error())
			default:
				n.setMode(ModeSurvivalOffline, err.Error())
				return
			}
		}
	}

	snapID, recs, err := n.upstream.PullSnapshot(ctx)
	if err == nil && len(recs) > 0 {
		raws := make([]store.RawRecord, 0, len(recs))
		for _, r := range recs {
			b, _ := json.Marshal(r.Data)
			raws = append(raws, store.RawRecord{
				ID:            r.ID,
				Partition:     r.Partition,
				ExclusiveSlot: r.ExclusiveSlot,
				Status:        r.Status,
				DataJSON:      b,
				HLCTS:         r.HLCTS,
				UpdatedAt:     r.UpdatedAt,
			})
		}
		_ = n.st.ApplySnapshot(snapID, raws)
	}

	n.setMode(ModeOnline, "")
}

func (n *Node[T]) setMode(next Mode, reason string) {
	n.mu.Lock()
	prev := n.mode
	n.mode = next
	n.lastErr = reason
	n.mu.Unlock()

	if prev != next && n.cfg.OnModeChange != nil {
		n.cfg.OnModeChange(prev, next, reason)
	}
}

func toTypedRecord[T any](r store.RawRecord) (Record[T], error) {
	var data T
	if len(r.DataJSON) > 0 {
		_ = json.Unmarshal(r.DataJSON, &data)
	}
	return Record[T]{
		ID:            r.ID,
		Partition:     r.Partition,
		ExclusiveSlot: r.ExclusiveSlot,
		Status:        r.Status,
		Data:          data,
		HLCTS:         r.HLCTS,
		UpdatedAt:     r.UpdatedAt,
	}, nil
}

func toTypedMutation[T any](m store.RawMutation) (Mutation[T], error) {
	var data T
	if len(m.DataJSON) > 0 {
		_ = json.Unmarshal(m.DataJSON, &data)
	}
	return Mutation[T]{
		SeqID:            m.SeqID,
		EventID:          m.EventID,
		OriginTerminalID: m.OriginTerminalID,
		HLCTS:            m.HLCTS,
		RecordID:         m.RecordID,
		Partition:        m.Partition,
		Action:           m.Action,
		NewStatus:        m.NewStatus,
		ExclusiveSlot:    m.ExclusiveSlot,
		Data:             data,
		Signature:        m.Signature,
		CreatedAt:        m.CreatedAt,
		IsLocal:          m.IsLocal,
		SyncStatus:       m.SyncStatus,
		ConflictReason:   m.ConflictReason,
	}, nil
}
