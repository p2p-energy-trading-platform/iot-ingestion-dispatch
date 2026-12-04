package ingestion

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/p2p-energy-trading-platform/iot-ingestion-dispatch/internal/admission"
	"github.com/p2p-energy-trading-platform/iot-ingestion-dispatch/internal/domain"
	redisstore "github.com/p2p-energy-trading-platform/iot-ingestion-dispatch/internal/store/redis"
)

// GridAdmitter is satisfied by *admission.Registry.
type GridAdmitter interface {
	Lookup(gridID string) (admission.Grid, bool)
}

// MeterWriter is satisfied by *postgres.Store. inserted is false for an
// identical replay.
type MeterWriter interface {
	InsertMeterReading(ctx context.Context, r domain.MeterReading) (inserted bool, err error)
}

// LatestWriter is satisfied by *redis.Store.
type LatestWriter interface {
	SetLatestIfNewer(ctx context.Context, p redisstore.MeterProjection) (applied bool, err error)
}

// LivePublisher announces live events to StreamHouseLive callers. It is
// satisfied by *live.Publisher and never fails: publishing is best effort.
type LivePublisher interface {
	PublishReading(ctx context.Context, r redisstore.MeterProjection)
	PublishOnline(ctx context.Context, houseID string, lastHeartbeatAt time.Time)
}

// MeterHandler runs the meter-reading workflow. It returns nil only when
// every required step succeeded, which is the signal for the partition
// worker to commit the Kafka offset.
type MeterHandler struct {
	admission GridAdmitter
	writer    MeterWriter
	latest    LatestWriter
	live      LivePublisher
	logger    *slog.Logger

	topic   string
	limits  InputLimits
	policy  CachePolicy
	metrics Metrics
}

var _ RecordHandler = (*MeterHandler)(nil)

func NewMeterHandler(admission GridAdmitter, writer MeterWriter, latest LatestWriter, logger *slog.Logger) *MeterHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &MeterHandler{admission: admission, writer: writer, latest: latest, logger: logger, metrics: NopMetrics{}}
}

// WithInputLimits sets the record size and key checks. topic labels metrics.
func (h *MeterHandler) WithInputLimits(l InputLimits) *MeterHandler { h.limits = l; return h }

// WithLivePublisher announces each reading that becomes the house's latest.
func (h *MeterHandler) WithLivePublisher(p LivePublisher) *MeterHandler { h.live = p; return h }

// WithCachePolicy sets the acknowledgement policy for Redis failures.
func (h *MeterHandler) WithCachePolicy(p CachePolicy, topic string, m Metrics) *MeterHandler {
	h.policy, h.topic = p, topic
	if m != nil {
		h.metrics = m
	}
	return h
}

func (h *MeterHandler) HandleRecord(ctx context.Context, key, value []byte) error {
	// 1. Decode and validate.
	if err := h.limits.checkSize(value); err != nil {
		return fmt.Errorf("decode meter reading: %w", err)
	}
	reading, err := DecodeMeterReading(value)
	if err != nil {
		return fmt.Errorf("decode meter reading: %w", err)
	}
	if err := h.limits.checkKey(key, reading.GridID, reading.HouseID); err != nil {
		return fmt.Errorf("decode meter reading: %w", err)
	}

	// 2. Admission: the grid must be provisioned.
	if _, ok := h.admission.Lookup(reading.GridID); !ok {
		return fmt.Errorf("%w: %q", admission.ErrUnknownGrid, reading.GridID)
	}

	// 3-6. Transactional, immutable insert (parent + storage assets).
	started := time.Now()
	inserted, err := h.writer.InsertMeterReading(ctx, reading)
	observeStore(h.metrics, storePostgres, "insert_meter_reading", started, err)
	if err != nil {
		return fmt.Errorf("persist meter reading %s seq %d: %w", reading.MeterID, reading.Seq, err)
	}
	if !inserted {
		h.logger.Debug("meter reading replay; history unchanged",
			"meter_id", reading.MeterID, "seq", reading.Seq)
	}

	// 7. Latest state, only if newer. Runs on replays as well, in case a
	// previous attempt committed to Postgres but failed here.
	projection := toMeterProjection(reading)
	started = time.Now()
	applied, err := h.latest.SetLatestIfNewer(ctx, projection)
	observeStore(h.metrics, storeRedis, "set_latest_if_newer", started, err)
	if err != nil {
		err = fmt.Errorf("update latest state for %s: %w", reading.MeterID, err)
		return absorbCacheError(h.policy, h.metrics, h.logger, h.topic, err)
	}

	// Only a reading that became the latest is live news; replays and
	// out-of-order readings are not.
	if applied && h.live != nil {
		h.live.PublishReading(ctx, projection)
	}

	// 8. The caller commits the Kafka offset on nil.
	return nil
}

func toMeterProjection(r domain.MeterReading) redisstore.MeterProjection {
	return redisstore.ProjectionOf(r)
}
