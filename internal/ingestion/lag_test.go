package ingestion

import (
	"context"
	"maps"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

type lagMetrics struct {
	NopMetrics
	mu  sync.Mutex
	lag map[topicPartition]int64
}

func (m *lagMetrics) ObserveConsumerLag(topic string, partition int32, lag int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lag[topicPartition{topic: topic, partition: partition}] = lag
}

func (m *lagMetrics) ForgetPartition(topic string, partition int32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.lag, topicPartition{topic: topic, partition: partition})
}

func TestComputeLag(t *testing.T) {
	tp := topicPartition{topic: workerTestTopic}
	for name, tc := range map[string]struct {
		start, end int64
		committed  map[string]map[int32]kgo.EpochOffset
		want       int64
	}{
		"fetched but uncommitted records count": {0, 2100, committedAt(0), 2100},
		"caught up":                             {0, 50, committedAt(50), 0},
		"never committed":                       {10, 50, nil, 40},
		"no commit reported as -1":              {10, 50, committedAt(-1), 40},
		"committed records expired":             {30, 50, committedAt(5), 20},
		"commit newer than the end offset":      {0, 50, committedAt(60), 0},
	} {
		t.Run(name, func(t *testing.T) {
			got := computeLag(map[topicPartition]int64{tp: tc.start}, map[topicPartition]int64{tp: tc.end}, tc.committed)
			if got[tp] != tc.want {
				t.Fatalf("lag = %d, want %d", got[tp], tc.want)
			}
		})
	}
}

func committedAt(offset int64) map[string]map[int32]kgo.EpochOffset {
	return map[string]map[int32]kgo.EpochOffset{workerTestTopic: {0: {Offset: offset}}}
}

func TestPublishLagCoversOnlyOwnedMeasuredPartitions(t *testing.T) {
	m := &lagMetrics{lag: map[topicPartition]int64{}}
	c, _ := newTestConsumer(t, func(context.Context, int64) error { return nil })
	c.config.Metrics = m
	c.onAssigned(context.Background(), nil, map[string][]int32{workerTestTopic: {0, 1}})

	p0 := topicPartition{topic: workerTestTopic, partition: 0}
	p1 := topicPartition{topic: workerTestTopic, partition: 1}
	assertLag := func(step string, want map[topicPartition]int64) {
		t.Helper()
		if !maps.Equal(m.lag, want) {
			t.Fatalf("%s: lag = %v, want %v", step, m.lag, want)
		}
	}

	measured := map[topicPartition]int64{p0: 5, p1: 7}
	c.publishLag(measured)
	assertLag("both owned", measured)

	c.onRevoked(context.Background(), nil, map[string][]int32{workerTestTopic: {0}})
	c.publishLag(measured)
	assertLag("after revoke", map[topicPartition]int64{p1: 7})

	c.publishLag(nil)
	assertLag("measurement failed", map[topicPartition]int64{})
}
