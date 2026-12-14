package flybywire_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Dur09/flybywire"
)

type Passenger struct {
	Name string `json:"name"`
	Bags int    `json:"bags"`
}

type mockCloud struct {
	mu       sync.Mutex
	down     bool
	replayed []flybywire.Mutation[Passenger]
}

func (m *mockCloud) HealthCheck(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errors.New("503 Azure Storage unreachable")
	}
	return nil
}

func (m *mockCloud) PullSnapshot(ctx context.Context) (string, []flybywire.Record[Passenger], error) {
	return "SNAP-1", []flybywire.Record[Passenger]{
		{ID: "PNR-101", Partition: "6E-204", Status: "BOOKED", Data: Passenger{Name: "Aarav"}, UpdatedAt: time.Now().Unix()},
		{ID: "PNR-102", Partition: "6E-204", Status: "BOOKED", Data: Passenger{Name: "Meera"}, UpdatedAt: time.Now().Unix()},
	}, nil
}

func (m *mockCloud) ReplayMutation(ctx context.Context, mut flybywire.Mutation[Passenger]) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errors.New("503 still down")
	}
	m.replayed = append(m.replayed, mut)
	return nil
}

func TestOfflineSurvivalAndLANMeshGossip(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cloud := &mockCloud{}
	tmp := t.TempDir()

	var srvA, srvB *httptest.Server

	nodeA, err := flybywire.New[Passenger]("GATE-A1", filepath.Join(tmp, "a.db"), cloud,
		flybywire.WithSyncInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer nodeA.Close()
	srvA = httptest.NewServer(nodeA.MeshHandler())
	defer srvA.Close()

	nodeB, err := flybywire.New[Passenger]("GATE-A2", filepath.Join(tmp, "b.db"), cloud,
		flybywire.WithSyncInterval(50*time.Millisecond),
		flybywire.WithStaticPeers(srvA.URL),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer nodeB.Close()
	srvB = httptest.NewServer(nodeB.MeshHandler())
	nodeA.AddPeer(srvB.URL)
	defer srvB.Close()

	_ = nodeA.Start(ctx)
	_ = nodeB.Start(ctx)

	// 1. Trigger simulated cloud outage
	cloud.mu.Lock()
	cloud.down = true
	cloud.mu.Unlock()

	time.Sleep(120 * time.Millisecond)
	if mode, _ := nodeA.Mode(); mode != flybywire.ModeSurvivalOffline {
		t.Fatalf("expected SURVIVAL_OFFLINE, got %s", mode)
	}

	// 2. Check in PNR-101 on Gate A1 with seat 14A while offline
	_, _, err = nodeA.Mutate(ctx, flybywire.MutateRequest[Passenger]{
		RecordID:      "PNR-101",
		NewStatus:     "CHECKED_IN",
		ExclusiveSlot: "14A",
		HoldSlot:      true,
		Patch:         func(p Passenger) Passenger { p.Bags = 2; return p },
	})
	if err != nil {
		t.Fatalf("offline mutate failed: %v", err)
	}

	// 3. Wait for LAN gossip push to Gate A2, then verify Gate A2 rejects duplicate seat 14A
	time.Sleep(150 * time.Millisecond)
	_, _, err = nodeB.Mutate(ctx, flybywire.MutateRequest[Passenger]{
		RecordID:      "PNR-102",
		NewStatus:     "CHECKED_IN",
		ExclusiveSlot: "14A",
		HoldSlot:      true,
	})
	if !errors.Is(err, flybywire.ErrSlotConflict) {
		t.Fatalf("expected ErrSlotConflict on Gate A2 for seat 14A, got %v", err)
	}

	// 4. Restore cloud and verify outbox replay
	cloud.mu.Lock()
	cloud.down = false
	cloud.mu.Unlock()

	time.Sleep(150 * time.Millisecond)
	cloud.mu.Lock()
	replayedCount := len(cloud.replayed)
	cloud.mu.Unlock()
	if replayedCount != 1 {
		t.Fatalf("expected 1 replayed mutation, got %d", replayedCount)
	}
}
