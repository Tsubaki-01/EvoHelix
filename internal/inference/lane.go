package inference

import (
	"container/list"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/bus"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/twmb/franz-go/pkg/kgo"
)

const lanePrefetch = 100

// ackTracker tracks out-of-order completions within one partition and returns
// the highest contiguous committable offset whenever the head completes.
type ackTracker struct {
	pending list.List
}

func (a *ackTracker) track(rec *kgo.Record) *list.Element {
	return a.pending.PushBack(&kgo.Record{
		Topic:       rec.Topic,
		Partition:   rec.Partition,
		Offset:      rec.Offset,
		LeaderEpoch: rec.LeaderEpoch,
	})
}

func (a *ackTracker) complete(elem *list.Element) *kgo.Record {
	tail := elem.Value.(*kgo.Record)
	prev := elem.Prev()
	a.pending.Remove(elem)
	if prev != nil {
		prev.Value = tail
		return nil
	}
	return tail
}

type partitionState struct {
	ctx     context.Context
	cancel  context.CancelFunc
	permits chan struct{}
	acks    ackTracker
}

type laneReader struct {
	client     *kgo.Client
	bus        *Bus
	group      string
	topic      string
	modelID    string
	filterByID bool
	mu         sync.Mutex
	partitions map[int32]*partitionState
}

func openLane(ctx context.Context, b *Bus, modelID string, lane int) (*laneReader, error) {
	topic := evalTopicPrefix + modelID
	filterByID := false
	if lane == onlineLane {
		topic = onlineTopic
		filterByID = true
	}

	r := &laneReader{
		bus:        b,
		group:      "model-" + modelID + "-" + laneNames[lane],
		topic:      topic,
		modelID:    modelID,
		filterByID: filterByID,
		partitions: make(map[int32]*partitionState),
	}

	revoke := func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, part := range assigned[topic] {
			if p := r.partitions[part]; p != nil {
				p.cancel()
				delete(r.partitions, part)
			}
		}
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(b.brokers...),
		kgo.ConsumerGroup(r.group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(25*time.Millisecond),
		kgo.FetchMaxBytes(2<<20),
		kgo.BlockRebalanceOnPoll(),
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(200*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, part := range assigned[topic] {
				pCtx, cancel := context.WithCancel(ctx)
				r.partitions[part] = &partitionState{
					ctx:     pCtx,
					cancel:  cancel,
					permits: make(chan struct{}, 2*lanePrefetch),
				}
			}
		}),
		kgo.OnPartitionsRevoked(func(revokeCtx context.Context, cl *kgo.Client, assigned map[string][]int32) {
			revoke(revokeCtx, cl, assigned)
			if err := cl.CommitMarkedOffsets(revokeCtx); err != nil && revokeCtx.Err() == nil {
				slog.Warn("inference.commit_revoked", "topic", topic, "error", err)
			}
		}),
		kgo.OnPartitionsLost(revoke),
	)
	if err != nil {
		return nil, err
	}
	r.client = client
	return r, nil
}

func (r *laneReader) run(ctx context.Context, out chan<- *workItem) error {
	pollCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	for pollCtx.Err() == nil {
		fetches := r.client.PollRecords(pollCtx, lanePrefetch)
		if pollCtx.Err() != nil {
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return errs[0].Err
		}

		type partBatch struct {
			state   *partitionState
			records []*kgo.Record
		}
		var batches []partBatch
		r.mu.Lock()
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if st := r.partitions[p.Partition]; st != nil && len(p.Records) > 0 {
				batches = append(batches, partBatch{state: st, records: p.Records})
			}
		})
		r.mu.Unlock()
		r.client.AllowRebalance()

		for _, b := range batches {
			for _, rec := range b.records {
				if err := r.enqueue(pollCtx, stop, b.state, rec, out); err != nil {
					return err
				}
			}
		}
	}
	return context.Cause(pollCtx)
}

func (r *laneReader) enqueue(ctx context.Context, stop context.CancelCauseFunc, p *partitionState, rec *kgo.Record, out chan<- *workItem) error {
	if p.ctx.Err() != nil {
		return nil
	}
	var req protocol.InferenceRequest
	decodeErr := json.Unmarshal(rec.Value, &req)
	if decodeErr != nil {
		if err := r.bus.PublishDLQ(ctx, r.group, rec, decodeErr.Error()); err != nil {
			return err
		}
	}

	// DLQ and other-model records still wait behind unfinished partition offsets.
	if decodeErr != nil || (r.filterByID && req.ModelID != r.modelID) {
		r.mu.Lock()
		if p.ctx.Err() == nil {
			elem := p.acks.track(rec)
			if mark := p.acks.complete(elem); mark != nil {
				r.client.MarkCommitRecords(mark)
			}
		}
		r.mu.Unlock()
		return nil
	}

	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-p.ctx.Done():
		return nil
	case p.permits <- struct{}{}:
	}

	r.mu.Lock()
	elem := p.acks.track(rec)
	r.mu.Unlock()

	ack := func(err error) {
		<-p.permits
		r.mu.Lock()
		defer r.mu.Unlock()
		if p.ctx.Err() != nil {
			return
		}
		if err != nil {
			stop(err)
			return
		}
		if mark := p.acks.complete(elem); mark != nil {
			r.client.MarkCommitRecords(mark)
		}
	}

	item := &workItem{
		request: req,
		queued:  rec.Timestamp,
		ctx:     bus.Extract(p.ctx, rec),
		ack:     ack,
	}
	select {
	case out <- item:
	case <-p.ctx.Done():
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	return nil
}
