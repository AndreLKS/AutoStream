package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/autostream/autostream/internal/model"
	"github.com/redis/go-redis/v9"
)

var (
	ErrNotFound = errors.New("not found")
)

// RedisStore persists Digital Twin Shadow States (Hash) and Remote Command Lifecycles in Redis.
type RedisStore struct {
	client           redis.UniversalClient
	commandRetention time.Duration
}

// NewRedisStore creates a Redis-backed store for shadow state and commands.
func NewRedisStore(client redis.UniversalClient) *RedisStore {
	return &RedisStore{
		client:           client,
		commandRetention: 24 * time.Hour,
	}
}

// Ping verifies Redis connectivity for readiness probes.
func (s *RedisStore) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

// UpsertShadowState stores the latest vehicle Shadow State as a Redis Hash indexed by VIN (RF-08).
func (s *RedisStore) UpsertShadowState(ctx context.Context, state *model.VehicleShadowState) error {
	dtcList := state.DTCList
	if dtcList == nil {
		dtcList = []string{}
	}
	dtcJSON, err := json.Marshal(dtcList)
	if err != nil {
		return fmt.Errorf("marshal dtc_list: %w", err)
	}

	key := model.StateKey(state.VIN)
	fields := map[string]any{
		"vin":                 state.VIN,
		"timestamp":           state.Timestamp.UTC().Format(time.RFC3339Nano),
		"updated_at":          state.UpdatedAt.UTC().Format(time.RFC3339Nano),
		"speed_kmh":           strconv.FormatFloat(float64(state.SpeedKmh), 'f', 2, 32),
		"battery_soc_percent": strconv.FormatFloat(float64(state.BatterySoC), 'f', 2, 32),
		"latitude":            strconv.FormatFloat(state.Latitude, 'f', 6, 64),
		"longitude":           strconv.FormatFloat(state.Longitude, 'f', 6, 64),
		"driver_door_locked":  strconv.FormatBool(state.DriverDoorLocked),
		"dtc_list":            string(dtcJSON),
		"ingest_latency_ms":   strconv.FormatFloat(state.IngestLatencyMs, 'f', 3, 64),
	}

	pipe := s.client.Pipeline()
	pipe.HSet(ctx, key, fields)
	pipe.SAdd(ctx, model.VehiclesIndexKey, state.VIN)
	_, err = pipe.Exec(ctx)
	return err
}

// UpsertShadowStateBatch pipelines multiple Shadow State updates in a single Redis round-trip (RNF-03/04).
func (s *RedisStore) UpsertShadowStateBatch(ctx context.Context, states []*model.VehicleShadowState) error {
	if len(states) == 0 {
		return nil
	}
	pipe := s.client.Pipeline()
	for _, state := range states {
		dtcList := state.DTCList
		if dtcList == nil {
			dtcList = []string{}
		}
		dtcJSON, err := json.Marshal(dtcList)
		if err != nil {
			return fmt.Errorf("marshal dtc_list for %s: %w", state.VIN, err)
		}
		key := model.StateKey(state.VIN)
		pipe.HSet(ctx, key, map[string]any{
			"vin":                 state.VIN,
			"timestamp":           state.Timestamp.UTC().Format(time.RFC3339Nano),
			"updated_at":          state.UpdatedAt.UTC().Format(time.RFC3339Nano),
			"speed_kmh":           strconv.FormatFloat(float64(state.SpeedKmh), 'f', 2, 32),
			"battery_soc_percent": strconv.FormatFloat(float64(state.BatterySoC), 'f', 2, 32),
			"latitude":            strconv.FormatFloat(state.Latitude, 'f', 6, 64),
			"longitude":           strconv.FormatFloat(state.Longitude, 'f', 6, 64),
			"driver_door_locked":  strconv.FormatBool(state.DriverDoorLocked),
			"dtc_list":            string(dtcJSON),
			"ingest_latency_ms":   strconv.FormatFloat(state.IngestLatencyMs, 'f', 3, 64),
		})
		pipe.SAdd(ctx, model.VehiclesIndexKey, state.VIN)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// UpdateDoorLockIfPresent immediately reflects a confirmed door-lock command ACK in Redis Shadow State.
func (s *RedisStore) UpdateDoorLockIfPresent(ctx context.Context, vin string, locked bool, at time.Time) error {
	key := model.StateKey(vin)
	exists, err := s.client.Exists(ctx, key).Result()
	if err != nil || exists == 0 {
		return err
	}
	return s.client.HSet(ctx, key, map[string]any{
		"driver_door_locked": strconv.FormatBool(locked),
		"updated_at":         at.UTC().Format(time.RFC3339Nano),
	}).Err()
}

// GetShadowState fetches the latest vehicle Shadow State directly from Redis (RF-11).
func (s *RedisStore) GetShadowState(ctx context.Context, vin string) (*model.VehicleShadowState, error) {
	vals, err := s.client.HGetAll(ctx, model.StateKey(vin)).Result()
	if err != nil {
		return nil, err
	}
	if len(vals) == 0 {
		return nil, ErrNotFound
	}

	ts, _ := time.Parse(time.RFC3339Nano, vals["timestamp"])
	updatedAt, _ := time.Parse(time.RFC3339Nano, vals["updated_at"])
	speed, _ := strconv.ParseFloat(vals["speed_kmh"], 32)
	soc, _ := strconv.ParseFloat(vals["battery_soc_percent"], 32)
	lat, _ := strconv.ParseFloat(vals["latitude"], 64)
	lon, _ := strconv.ParseFloat(vals["longitude"], 64)
	locked, _ := strconv.ParseBool(vals["driver_door_locked"])
	latency, _ := strconv.ParseFloat(vals["ingest_latency_ms"], 64)

	var dtcList []string
	if rawDTC := vals["dtc_list"]; rawDTC != "" {
		_ = json.Unmarshal([]byte(rawDTC), &dtcList)
	}
	if dtcList == nil {
		dtcList = []string{}
	}

	return &model.VehicleShadowState{
		VIN:              vals["vin"],
		Timestamp:        ts,
		UpdatedAt:        updatedAt,
		SpeedKmh:         float32(speed),
		BatterySoC:       float32(soc),
		Latitude:         lat,
		Longitude:        lon,
		DriverDoorLocked: locked,
		DTCList:          dtcList,
		IngestLatencyMs:  latency,
	}, nil
}

// ListVehicles returns sorted known VINs up to limit.
func (s *RedisStore) ListVehicles(ctx context.Context, limit int) ([]string, error) {
	vins, err := s.client.SMembers(ctx, model.VehiclesIndexKey).Result()
	if err != nil {
		return nil, err
	}
	sort.Strings(vins)
	if limit > 0 && len(vins) > limit {
		vins = vins[:limit]
	}
	return vins, nil
}

// CreateCommandIfAbsent atomically registers a new remote command for idempotency (RF-12).
// If command_id already exists for the VIN, returns (existingRecord, false, nil).
func (s *RedisStore) CreateCommandIfAbsent(ctx context.Context, cmd *model.CommandRecord) (*model.CommandRecord, bool, error) {
	key := model.CommandKey(cmd.VIN, cmd.CommandID)
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, false, err
	}

	ok, err := s.client.SetNX(ctx, key, raw, s.commandRetention).Result()
	if err != nil {
		return nil, false, err
	}
	if ok {
		return cmd, true, nil
	}

	existing, err := s.GetCommand(ctx, cmd.VIN, cmd.CommandID)
	if err != nil {
		return nil, false, err
	}
	return existing, false, nil
}

// GetCommand retrieves command lifecycle status from Redis, resolving TTL expiration lazily (RF-13).
func (s *RedisStore) GetCommand(ctx context.Context, vin, commandID string) (*model.CommandRecord, error) {
	raw, err := s.client.Get(ctx, model.CommandKey(vin, commandID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	var rec model.CommandRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("unmarshal command record: %w", err)
	}

	effective := rec.EffectiveStatus(time.Now().UTC())
	if effective != rec.Status {
		rec.Status = effective
		if updatedBytes, mErr := json.Marshal(&rec); mErr == nil {
			_ = s.client.Set(ctx, model.CommandKey(vin, commandID), updatedBytes, s.commandRetention).Err()
		}
	}
	return &rec, nil
}

// TransitionCommand safely advances a command's status using optimistic locking and monotonic rules.
func (s *RedisStore) TransitionCommand(ctx context.Context, vin, commandID string, target model.CommandStatus, msg string, at time.Time) (*model.CommandRecord, error) {
	key := model.CommandKey(vin, commandID)
	if at.IsZero() {
		at = time.Now().UTC()
	}

	var result *model.CommandRecord
	const maxRetries = 5

	for attempt := 0; attempt < maxRetries; attempt++ {
		err := s.client.Watch(ctx, func(tx *redis.Tx) error {
			raw, err := tx.Get(ctx, key).Bytes()
			if errors.Is(err, redis.Nil) {
				return ErrNotFound
			}
			if err != nil {
				return err
			}

			var rec model.CommandRecord
			if err := json.Unmarshal(raw, &rec); err != nil {
				return err
			}

			if !model.CanTransition(rec.Status, target) {
				result = &rec
				return nil
			}

			rec.Status = target
			if msg != "" {
				rec.Message = msg
			}
			ts := at.UTC()
			switch target {
			case model.CommandStatusDelivered:
				if rec.DeliveredAt == nil {
					rec.DeliveredAt = &ts
				}
			case model.CommandStatusExecuted, model.CommandStatusFailed:
				if rec.DeliveredAt == nil {
					rec.DeliveredAt = &ts
				}
				rec.ExecutedAt = &ts
			}

			encoded, err := json.Marshal(&rec)
			if err != nil {
				return err
			}

			_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.Set(ctx, key, encoded, s.commandRetention)
				return nil
			})
			if err == nil {
				result = &rec
			}
			return err
		}, key)

		if err == nil {
			return result, nil
		}
		if errors.Is(err, redis.TxFailedErr) {
			continue
		}
		return nil, err
	}
	return nil, fmt.Errorf("command transition exceeded optimistic lock retries for %s/%s", vin, commandID)
}
