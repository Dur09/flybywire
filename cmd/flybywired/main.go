package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Dur09/flybywire"
)

var (
	version = "dev"
	commit  = "none"
)

func main() {
	var (
		nodeID      = flag.String("node-id", envOrDefault("FBW_NODE_ID", "TERM-01"), "Unique terminal/node identifier")
		port        = flag.Int("port", 9090, "HTTP port for local REST API and LAN mesh gossip")
		dbPath      = flag.String("db", envOrDefault("FBW_DB_PATH", "./flybywire.db"), "Path to local SQLite WAL file")
		syncEvery   = flag.Duration("sync-interval", 3*time.Second, "Upstream health probe & snapshot sync interval")
		enableMDNS  = flag.Bool("mdns", true, "Enable zero-config LAN peer discovery via mDNS")
		peersCSV    = flag.String("peers", envOrDefault("FBW_PEERS", ""), "Comma-separated static peer URLs")
		healthURL   = flag.String("health-url", envOrDefault("FBW_HEALTH_URL", "http://localhost:8081/health"), "Upstream health endpoint")
		snapshotURL = flag.String("snapshot-url", envOrDefault("FBW_SNAPSHOT_URL", "http://localhost:8081/snapshot"), "Upstream JSON snapshot endpoint")
		replayURL   = flag.String("replay-url", envOrDefault("FBW_REPLAY_URL", "http://localhost:8081/replay"), "Upstream mutation replay webhook")
		authToken   = flag.String("auth-token", envOrDefault("FBW_AUTH_TOKEN", ""), "Optional Bearer token for upstream webhooks")
		showVer     = flag.Bool("version", false, "Print version and exit")
	)
	flag.Parse()

	if *showVer {
		fmt.Printf("flybywired %s (%s)\n", version, commit)
		return
	}

	upstream := &WebhookUpstream{
		healthURL:   *healthURL,
		snapshotURL: *snapshotURL,
		replayURL:   *replayURL,
		authToken:   *authToken,
		client:      &http.Client{Timeout: 3 * time.Second},
	}

	opts := []flybywire.Option{
		flybywire.WithSyncInterval(*syncEvery),
		flybywire.WithModeHook(func(oldMode, newMode flybywire.Mode, reason string) {
			slog.Warn("flybywire mode changed", "from", oldMode, "to", newMode, "reason", reason)
		}),
	}
	if *enableMDNS {
		opts = append(opts, flybywire.WithMDNS(*port))
	}
	for _, p := range strings.Split(*peersCSV, ",") {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			opts = append(opts, flybywire.WithStaticPeers(trimmed))
		}
	}

	node, err := flybywire.New[map[string]any](*nodeID, *dbPath, upstream, opts...)
	if err != nil {
		slog.Error("init failed", "err", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := node.Start(ctx); err != nil {
		slog.Error("start failed", "err", err)
		os.Exit(1)
	}
	defer node.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		mode, reason := node.Mode()
		writeJSON(w, http.StatusOK, map[string]any{
			"node_id":     *nodeID,
			"mode":        mode,
			"cloud_error": reason,
			"peers":       node.Peers(),
		})
	})
	mux.HandleFunc("GET /api/v1/records", func(w http.ResponseWriter, r *http.Request) {
		recs, err := node.Query(r.Context(), r.URL.Query().Get("partition"), r.URL.Query().Get("q"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"records": recs})
	})
	mux.HandleFunc("POST /api/v1/records/{id}/mutate", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var req struct {
			Action        string         `json:"action"`
			NewStatus     string         `json:"new_status"`
			ExclusiveSlot string         `json:"exclusive_slot"`
			HoldSlot      bool           `json:"hold_slot"`
			Patch         map[string]any `json:"patch"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.NewStatus == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid payload or missing new_status"})
			return
		}
		rec, mut, err := node.Mutate(r.Context(), flybywire.MutateRequest[map[string]any]{
			RecordID:      id,
			Action:        req.Action,
			NewStatus:     req.NewStatus,
			ExclusiveSlot: req.ExclusiveSlot,
			HoldSlot:      req.HoldSlot,
			Patch: func(cur map[string]any) map[string]any {
				next := make(map[string]any, len(cur)+len(req.Patch))
				for k, v := range cur {
					next[k] = v
				}
				for k, v := range req.Patch {
					next[k] = v
				}
				return next
			},
		})
		if errors.Is(err, flybywire.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		if errors.Is(err, flybywire.ErrSlotConflict) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"record": rec, "mutation": mut})
	})
	mux.Handle("/mesh/v1/", node.MeshHandler())

	srv := &http.Server{Addr: fmt.Sprintf(":%d", *port), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		slog.Info("flybywired listening", "node_id", *nodeID, "port", *port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("server error", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	_ = srv.Shutdown(shutdownCtx)
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

type WebhookUpstream struct {
	healthURL, snapshotURL, replayURL, authToken string
	client                                       *http.Client
}

func (w *WebhookUpstream) HealthCheck(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.healthURL, nil)
	if err != nil {
		return err
	}
	if w.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.authToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("upstream status %d", resp.StatusCode)
	}
	return nil
}

func (w *WebhookUpstream) PullSnapshot(ctx context.Context) (string, []flybywire.Record[map[string]any], error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.snapshotURL, nil)
	if err != nil {
		return "", nil, err
	}
	if w.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.authToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return "", nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", nil, fmt.Errorf("snapshot status %d", resp.StatusCode)
	}
	var env struct {
		SnapshotID string                             `json:"snapshot_id"`
		Records    []flybywire.Record[map[string]any] `json:"records"`
	}
	err = json.NewDecoder(resp.Body).Decode(&env)
	return env.SnapshotID, env.Records, err
}

func (w *WebhookUpstream) ReplayMutation(ctx context.Context, mut flybywire.Mutation[map[string]any]) error {
	body, _ := json.Marshal(mut)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.replayURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.authToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode == http.StatusConflict {
		return flybywire.ErrConflict
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("replay status %d", resp.StatusCode)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
