package flybywire

import (
	"context"
	"errors"
)

type Mode string

const (
	ModeOnline          Mode = "ONLINE"
	ModeSurvivalOffline Mode = "SURVIVAL_OFFLINE"
	ModeRecovering      Mode = "RECOVERING"
)

var (
	ErrNotFound     = errors.New("flybywire: record not found")
	ErrSlotConflict = errors.New("flybywire: exclusive slot already claimed")
	ErrConflict     = errors.New("flybywire: upstream reported state conflict")
)

type Record[T any] struct {
	ID            string `json:"id"`
	Partition     string `json:"partition"`
	ExclusiveSlot string `json:"exclusive_slot"`
	Status        string `json:"status"`
	Data          T      `json:"data"`
	HLCTS         string `json:"hlc_ts"`
	UpdatedAt     int64  `json:"updated_at"`
}

type Mutation[T any] struct {
	SeqID            int64  `json:"seq_id"`
	EventID          string `json:"event_id"`
	OriginTerminalID string `json:"origin_terminal_id"`
	HLCTS            string `json:"hlc_ts"`
	RecordID         string `json:"record_id"`
	Partition        string `json:"partition"`
	Action           string `json:"action"`
	NewStatus        string `json:"new_status"`
	ExclusiveSlot    string `json:"exclusive_slot"`
	Data             T      `json:"data"`
	Signature        string `json:"signature"`
	CreatedAt        int64  `json:"created_at"`
	IsLocal          bool   `json:"is_local"`
	SyncStatus       string `json:"sync_status"`
	ConflictReason   string `json:"conflict_reason,omitempty"`
}

type MutateRequest[T any] struct {
	RecordID      string
	Action        string
	NewStatus     string
	ExclusiveSlot string
	HoldSlot      bool
	Patch         func(current T) T
}

type Upstream[T any] interface {
	HealthCheck(ctx context.Context) error
	PullSnapshot(ctx context.Context) (snapshotID string, records []Record[T], err error)
	ReplayMutation(ctx context.Context, mut Mutation[T]) error
}
