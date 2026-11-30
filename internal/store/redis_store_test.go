package store

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/autostream/autostream/internal/model"
	"github.com/redis/go-redis/v9"
)

func newTestStore(t *testing.T) (*RedisStore, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewRedisStore(rdb), mr
}

func TestShadowStateBatchAndRead(t *testing.T) {
	st, _ := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)

	err := st.UpsertShadowStateBatch(ctx, []*model.VehicleShadowState{
		{
			VIN:              "1ATSM2026EV000001",
			Timestamp:        now,
			UpdatedAt:        now,
			SpeedKmh:         72.5,
			BatterySoC:       81.25,
			Latitude:         -23.5505,
			Longitude:        -46.6333,
			DriverDoorLocked: true,
			DTCList:          []string{"P0300"},
			IngestLatencyMs:  14.2,
		},
	})
	if err != nil {
		t.Fatalf("UpsertShadowStateBatch: %v", err)
	}

	got, err := st.GetShadowState(ctx, "1ATSM2026EV000001")
	if err != nil {
		t.Fatalf("GetShadowState: %v", err)
	}
	if got.SpeedKmh != 72.5 || !got.DriverDoorLocked || len(got.DTCList) != 1 || got.DTCList[0] != "P0300" {
		t.Fatalf("unexpected shadow state: %+v", got)
	}

	vins, err := st.ListVehicles(ctx, 10)
	if err != nil || len(vins) != 1 || vins[0] != "1ATSM2026EV000001" {
		t.Fatalf("unexpected vehicle index: %v (err=%v)", vins, err)
	}
}

func TestCommandIdempotencyAndMonotonicTransitions(t *testing.T) {
	st, _ := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	cmd := &model.CommandRecord{
		CommandID: "cmd-idem-1",
		VIN:       "1ATSM2026EV000001",
		Action:    "LOCK_DOORS",
		Status:    model.CommandStatusPending,
		CreatedAt: now,
		ExpiresAt: now.Add(30 * time.Second),
	}

	rec1, created1, err := st.CreateCommandIfAbsent(ctx, cmd)
	if err != nil || !created1 || rec1.Status != model.CommandStatusPending {
		t.Fatalf("expected new PENDING command, got rec=%+v created=%v err=%v", rec1, created1, err)
	}

	// Duplicate submission must NOT create a new command
	rec2, created2, err := st.CreateCommandIfAbsent(ctx, cmd)
	if err != nil || created2 || rec2.CommandID != cmd.CommandID {
		t.Fatalf("expected idempotent replay, got rec=%+v created=%v err=%v", rec2, created2, err)
	}

	// Transition PENDING -> DELIVERED -> EXECUTED
	deliv, err := st.TransitionCommand(ctx, cmd.VIN, cmd.CommandID, model.CommandStatusDelivered, "delivered", now.Add(100*time.Millisecond))
	if err != nil || deliv.Status != model.CommandStatusDelivered || deliv.DeliveredAt == nil {
		t.Fatalf("expected DELIVERED, got %+v err=%v", deliv, err)
	}

	execRec, err := st.TransitionCommand(ctx, cmd.VIN, cmd.CommandID, model.CommandStatusExecuted, "locked", now.Add(200*time.Millisecond))
	if err != nil || execRec.Status != model.CommandStatusExecuted || execRec.ExecutedAt == nil {
		t.Fatalf("expected EXECUTED, got %+v err=%v", execRec, err)
	}

	// Late out-of-order DELIVERED event MUST NOT regress EXECUTED
	afterLate, err := st.TransitionCommand(ctx, cmd.VIN, cmd.CommandID, model.CommandStatusDelivered, "late", now.Add(300*time.Millisecond))
	if err != nil || afterLate.Status != model.CommandStatusExecuted {
		t.Fatalf("expected status to remain EXECUTED, got %+v err=%v", afterLate, err)
	}
}

func TestCommandLazyExpiration(t *testing.T) {
	st, _ := newTestStore(t)
	ctx := context.Background()
	past := time.Now().UTC().Add(-45 * time.Second)

	cmd := &model.CommandRecord{
		CommandID: "cmd-exp-1",
		VIN:       "1ATSM2026EV000002",
		Action:    "UNLOCK_DOORS",
		Status:    model.CommandStatusPending,
		CreatedAt: past,
		ExpiresAt: past.Add(30 * time.Second), // Already expired 15s ago
	}
	if _, _, err := st.CreateCommandIfAbsent(ctx, cmd); err != nil {
		t.Fatalf("CreateCommandIfAbsent: %v", err)
	}

	got, err := st.GetCommand(ctx, cmd.VIN, cmd.CommandID)
	if err != nil {
		t.Fatalf("GetCommand: %v", err)
	}
	if got.Status != model.CommandStatusExpired {
		t.Fatalf("expected EXPIRED command status, got %s", got.Status)
	}
}
