package ingestion

import (
	"context"
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	lagInterval = 15 * time.Second
	lagTimeout  = 10 * time.Second

	// Special ListOffsets timestamps defined by the Kafka protocol.
	latestOffset   int64 = -1
	earliestOffset int64 = -2
)


func (c *Consumer) reportLag(ctx context.Context) {
	ticker := time.NewTicker(lagInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			lags, err := c.measureLag(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				c.logger.Warn("consumer lag measurement incomplete", "error", err)
			}
			c.publishLag(lags)
		}
	}
}

// measureLag returns the lag of every owned partition the broker answered for.
func (c *Consumer) measureLag(ctx context.Context) (map[topicPartition]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, lagTimeout)
	defer cancel()

	c.mu.Lock()
	owned := make(map[string][]int32)
	for tp := range c.workers {
		owned[tp.topic] = append(owned[tp.topic], tp.partition)
	}
	c.mu.Unlock()
	if len(owned) == 0 {
		return nil, nil
	}

	starts, startErr := listOffsets(ctx, c.client, owned, earliestOffset)
	ends, endErr := listOffsets(ctx, c.client, owned, latestOffset)
	return computeLag(starts, ends, c.client.CommittedOffsets()), errors.Join(startErr, endErr)
}

// max returns the larger of two int64s.
func computeLag(starts, ends map[topicPartition]int64, committed map[string]map[int32]kgo.EpochOffset) map[topicPartition]int64 {
	lags := make(map[topicPartition]int64, len(ends))
	for tp, end := range ends {
		start, ok := starts[tp]
		if !ok {
			continue
		}
		next := max(start, committed[tp.topic][tp.partition].Offset)
		lags[tp] = max(0, end-next)
	}
	return lags
}

func (c *Consumer) publishLag(lags map[topicPartition]int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for tp := range c.workers {
		if lag, ok := lags[tp]; ok {
			c.config.Metrics.ObserveConsumerLag(tp.topic, tp.partition, lag)
		} else {
			c.config.Metrics.ForgetPartition(tp.topic, tp.partition)
		}
	}
}

func listOffsets(ctx context.Context, client *kgo.Client, partitions map[string][]int32, timestamp int64) (map[topicPartition]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1 // a consumer, not a broker
	for topic, ps := range partitions {
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic
		for _, p := range ps {
			rp := kmsg.NewListOffsetsRequestTopicPartition()
			rp.Partition, rp.Timestamp = p, timestamp
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
	}

	// Each partition leader answers separately; keep the answers that arrive.
	offsets := make(map[topicPartition]int64)
	var errs []error
	for _, shard := range client.RequestSharded(ctx, req) {
		if shard.Err != nil {
			errs = append(errs, shard.Err)
			continue
		}
		for _, t := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, p := range t.Partitions {
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					errs = append(errs, err)
					continue
				}
				offsets[topicPartition{topic: t.Topic, partition: p.Partition}] = p.Offset
			}
		}
	}
	return offsets, errors.Join(errs...)
}
