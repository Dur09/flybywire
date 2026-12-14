package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Dur09/flybywire"
)

// Passenger is the domain payload stored inside flybywire.Record[Passenger].
type Passenger struct {
	Name  string `json:"name"`
	Route string `json:"route"`
	Gate  string `json:"gate"`
	Tier  string `json:"tier"`
	Bags  int    `json:"bags"`
}

// MockAirlineCloud simulates an Azure-hosted Departure Control System with a chaos toggle.
type MockAirlineCloud struct {
	mu       sync.RWMutex
	down     bool
	snapSeq  int
	records  map[string]flybywire.Record[Passenger]
	replayed []flybywire.Mutation[Passenger]
}

func NewMockAirlineCloud() *MockAirlineCloud {
	now := time.Now().Unix()
	return &MockAirlineCloud{
		snapSeq: 1040,
		records: map[string]flybywire.Record[Passenger]{
			"PNR-881": {ID: "PNR-881", Partition: "6E-204", Status: "BOOKED", Data: Passenger{Name: "Aarav Kulkarni", Route: "PNQ -> DEL", Gate: "A1", Tier: "FLEXI", Bags: 1}, UpdatedAt: now},
			"PNR-882": {ID: "PNR-882", Partition: "6E-204", Status: "BOOKED", Data: Passenger{Name: "Meera Deshmukh", Route: "PNQ -> DEL", Gate: "A1", Tier: "PRIORITY", Bags: 2}, UpdatedAt: now},
			"PNR-883": {ID: "PNR-883", Partition: "6E-204", Status: "BOOKED", Data: Passenger{Name: "Rohan Joshi", Route: "PNQ -> DEL", Gate: "A2", Tier: "SAVER", Bags: 0}, UpdatedAt: now},
			"PNR-884": {ID: "PNR-884", Partition: "6E-204", ExclusiveSlot: "12C", Status: "CHECKED_IN", Data: Passenger{Name: "Priya Nair", Route: "PNQ -> DEL", Gate: "A1", Tier: "FLEXI", Bags: 1}, UpdatedAt: now},
			"PNR-885": {ID: "PNR-885", Partition: "AI-852", Status: "BOOKED", Data: Passenger{Name: "Vikram Patwardhan", Route: "PNQ -> BLR", Gate: "A2", Tier: "PRIORITY", Bags: 1}, UpdatedAt: now},
			"PNR-886": {ID: "PNR-886", Partition: "AI-852", Status: "BOOKED", Data: Passenger{Name: "Ananya Iyer", Route: "PNQ -> BLR", Gate: "A2", Tier: "SAVER", Bags: 1}, UpdatedAt: now},
		},
	}
}

func (c *MockAirlineCloud) SetOutage(down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down = down
}

func (c *MockAirlineCloud) IsDown() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.down
}

func (c *MockAirlineCloud) ReplayedCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.replayed)
}

func (c *MockAirlineCloud) HealthCheck(ctx context.Context) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.down {
		return errors.New("HTTP 503: Azure Storage Host Agent cluster unreachable")
	}
	return nil
}

func (c *MockAirlineCloud) PullSnapshot(ctx context.Context) (string, []flybywire.Record[Passenger], error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return "", nil, errors.New("HTTP 503: snapshot pull failed")
	}
	c.snapSeq++
	out := make([]flybywire.Record[Passenger], 0, len(c.records))
	for _, r := range c.records {
		out = append(out, r)
	}
	return fmt.Sprintf("SNAP-%d", c.snapSeq), out, nil
}

func (c *MockAirlineCloud) ReplayMutation(ctx context.Context, mut flybywire.Mutation[Passenger]) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return errors.New("HTTP 503: replay endpoint unavailable")
	}
	if cur, ok := c.records[mut.RecordID]; ok {
		cur.Status = mut.NewStatus
		cur.ExclusiveSlot = mut.ExclusiveSlot
		cur.Data = mut.Data
		cur.HLCTS = mut.HLCTS
		cur.UpdatedAt = mut.CreatedAt
		c.records[mut.RecordID] = cur
	}
	c.replayed = append(c.replayed, mut)
	return nil
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "flybywire-airport-demo-*")
	if err != nil {
		slog.Error("failed to create temp dir", "err", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	cloud := NewMockAirlineCloud()

	// Spin up two independent airport gate terminals on localhost:8081 and localhost:8082
	gateA1 := startGateTerminal(ctx, "GATE-A1", 8081, filepath.Join(tmpDir, "gate-a1.db"), "http://127.0.0.1:8082", cloud)
	gateA2 := startGateTerminal(ctx, "GATE-A2", 8082, filepath.Join(tmpDir, "gate-a2.db"), "http://127.0.0.1:8081", cloud)
	defer gateA1.Close()
	defer gateA2.Close()

	fmt.Println("==================================================================")
	fmt.Println("  flybywire — Two-Gate Airport Outage & LAN Gossip Live Demo")
	fmt.Println("==================================================================")
	fmt.Println("  Gate A1 Console : http://localhost:8081")
	fmt.Println("  Gate A2 Console : http://localhost:8082")
	fmt.Println("------------------------------------------------------------------")
	fmt.Println("  Demo Steps:")
	fmt.Println("  1. Open both URLs side-by-side in your browser.")
	fmt.Println("  2. Click 'Simulate Azure Outage' on either gate.")
	fmt.Println("  3. Check in PNR-881 at Gate A1 with Seat 14A -> watch Gate A2")
	fmt.Println("     receive the update over LAN gossip and block duplicate 14A.")
	fmt.Println("  4. Click 'Restore Cloud' -> watch queued mutations replay.")
	fmt.Println("==================================================================")

	<-ctx.Done()
	fmt.Println("\nShutting down demo terminals...")
}

func startGateTerminal(ctx context.Context, gateID string, port int, dbPath, peerURL string, cloud *MockAirlineCloud) *flybywire.Node[Passenger] {
	node, err := flybywire.New[Passenger](
		gateID,
		dbPath,
		cloud,
		flybywire.WithSyncInterval(1500*time.Millisecond),
		flybywire.WithMDNS(port),
		flybywire.WithStaticPeers(peerURL),
		flybywire.WithModeHook(func(oldM, newM flybywire.Mode, reason string) {
			slog.Info("mode transition", "gate", gateID, "from", oldM, "to", newM)
		}),
	)
	if err != nil {
		slog.Error("failed to init gate node", "gate", gateID, "err", err)
		os.Exit(1)
	}
	if err := node.Start(ctx); err != nil {
		slog.Error("failed to start gate node", "gate", gateID, "err", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	// Mount LAN gossip mesh endpoints (/mesh/v1/gossip/push & /mesh/v1/gossip/dump)
	mux.Handle("/mesh/v1/", node.MeshHandler())

	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		mode, reason := node.Mode()
		recs, _ := node.Query(r.Context(), "", "")
		writeJSON(w, http.StatusOK, map[string]any{
			"gate_id":        gateID,
			"mode":           mode,
			"cloud_error":    reason,
			"cloud_down":     cloud.IsDown(),
			"replayed_count": cloud.ReplayedCount(),
			"peers":          node.Peers(),
			"records":        recs,
		})
	})

	mux.HandleFunc("POST /api/chaos", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Down bool `json:"down"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		cloud.SetOutage(req.Down)
		writeJSON(w, http.StatusOK, map[string]any{"down": req.Down})
	})

	mux.HandleFunc("POST /api/checkin", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			PNR  string `json:"pnr"`
			Seat string `json:"seat"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		rec, mut, err := node.Mutate(r.Context(), flybywire.MutateRequest[Passenger]{
			RecordID:      req.PNR,
			Action:        "CHECK_IN",
			NewStatus:     "CHECKED_IN",
			ExclusiveSlot: req.Seat,
			HoldSlot:      true,
			Patch: func(p Passenger) Passenger {
				p.Gate = gateID
				return p
			},
		})
		if errors.Is(err, flybywire.ErrSlotConflict) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"record": rec, "mutation": mut})
	})

	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(demoHTML))
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("demo http error", "gate", gateID, "err", err)
		}
	}()
	go func() {
		<-ctx.Done()
		sCtx, c := context.WithTimeout(context.Background(), 2*time.Second)
		defer c()
		_ = srv.Shutdown(sCtx)
	}()

	return node
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

const demoHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>flybywire Gate Terminal Demo</title>
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 0; background: #f8fafc; color: #0f172a; }
  header { display: flex; justify-content: space-between; align-items: center; padding: 14px 24px; background: #fff; border-bottom: 2px solid #cbd5e1; }
  header.SURVIVAL_OFFLINE { background: #fff7ed; border-bottom-color: #ea580c; }
  header.RECOVERING { background: #eff6ff; border-bottom-color: #2563eb; }
  .pill { padding: 6px 12px; border-radius: 999px; font-weight: 700; font-size: 13px; border: 1px solid currentColor; }
  .ONLINE .pill { color: #065f46; background: #ecfdf5; }
  .SURVIVAL_OFFLINE .pill { color: #9a3412; background: #ffedd5; }
  .RECOVERING .pill { color: #1e40af; background: #dbeafe; }
  main { max-width: 920px; margin: 24px auto; padding: 0 20px; }
  table { width: 100%; border-collapse: collapse; background: #fff; border: 1px solid #cbd5e1; }
  th, td { padding: 10px 12px; border-bottom: 1px solid #e2e8f0; text-align: left; font-size: 14px; }
  th { background: #f1f5f9; font-size: 12px; text-transform: uppercase; color: #475569; }
  input { width: 64px; padding: 5px 8px; border: 1px solid #cbd5e1; border-radius: 4px; text-transform: uppercase; }
  button { padding: 6px 12px; border-radius: 5px; border: 1px solid #0f172a; background: #0f172a; color: #fff; font-weight: 600; cursor: pointer; }
  button.danger { background: #b91c1c; border-color: #b91c1c; }
  button.ok { background: #065f46; border-color: #065f46; }
  .err { background: #fef2f2; border: 1px solid #fecaca; color: #991b1b; padding: 10px 14px; border-radius: 6px; margin-bottom: 14px; display: none; font-weight: 600; }
  .meta { font-size: 13px; color: #475569; margin-bottom: 12px; }
</style>
</head>
<body>
<header id="hdr" class="ONLINE">
  <div><strong id="gate-title">GATE</strong> <span id="peers" style="margin-left:10px;font-size:12px;color:#475569;"></span></div>
  <div id="mode-pill" class="pill">ONLINE</div>
  <button id="chaos-btn" class="danger" onclick="toggleOutage()">Simulate Azure Outage</button>
</header>
<main>
  <div id="err-box" class="err"></div>
  <div class="meta" id="replay-meta">Cloud Replayed Mutations: 0</div>
  <table>
    <thead><tr><th>PNR</th><th>Flight</th><th>Passenger</th><th>Route</th><th>Seat</th><th>Status</th><th>Check-In Action</th></tr></thead>
    <tbody id="rows"></tbody>
  </table>
</main>
<script>
let cloudDown = false;
async function refresh() {
  const res = await fetch('/api/state');
  const st = await res.json();
  cloudDown = st.cloud_down;
  document.getElementById('gate-title').textContent = st.gate_id;
  document.getElementById('peers').textContent = 'LAN Peers: ' + (st.peers ? st.peers.length : 0);
  document.getElementById('hdr').className = st.mode;
  document.getElementById('mode-pill').textContent = st.mode === 'ONLINE' ? 'ONLINE — CLOUD SYNCED' :
    (st.mode === 'SURVIVAL_OFFLINE' ? 'SURVIVAL MODE — LOCAL BUNKER + LAN MESH' : 'RECOVERING — REPLAYING OUTBOX');
  const btn = document.getElementById('chaos-btn');
  btn.textContent = cloudDown ? 'Restore Cloud Connectivity' : 'Simulate Azure Outage';
  btn.className = cloudDown ? 'ok' : 'danger';
  document.getElementById('replay-meta').textContent = 'Total Mutations Replayed to Cloud: ' + st.replayed_count;

  const tbody = document.getElementById('rows');
  const activeId = document.activeElement && document.activeElement.id;
  const activeVal = activeId ? document.activeElement.value : '';
  tbody.innerHTML = st.records.map(r => '<tr>' +
    '<td><strong>' + r.id + '</strong></td>' +
    '<td>' + r.partition + '</td>' +
    '<td>' + r.data.name + '</td>' +
    '<td>' + r.data.route + '</td>' +
    '<td><strong>' + (r.exclusive_slot || '—') + '</strong></td>' +
    '<td>' + r.status + '</td>' +
    '<td><input id="seat-' + r.id + '" placeholder="14A" value="' + (r.exclusive_slot || '') + '"/> ' +
    '<button onclick="checkin(\'' + r.id + '\')">Check In</button></td>' +
  '</tr>').join('');
  if (activeId && document.getElementById(activeId)) {
    const el = document.getElementById(activeId);
    el.focus();
    el.value = activeVal;
  }
}
async function toggleOutage() {
  await fetch('/api/chaos', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ down: !cloudDown }) });
  setTimeout(refresh, 150);
}
async function checkin(pnr) {
  const errBox = document.getElementById('err-box');
  errBox.style.display = 'none';
  const seat = document.getElementById('seat-' + pnr).value.trim().toUpperCase();
  const res = await fetch('/api/checkin', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ pnr, seat }) });
  const data = await res.json();
  if (!res.ok) {
    errBox.textContent = 'Blocked by flybywire: ' + data.error;
    errBox.style.display = 'block';
    return;
  }
  refresh();
}
refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>`
