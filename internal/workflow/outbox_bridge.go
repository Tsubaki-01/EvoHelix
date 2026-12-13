package workflow

import (
	"context"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"golang.org/x/sync/errgroup"
)

type InferencePublisher interface {
	PublishEval(context.Context, protocol.InferenceRequest) error
}

type OutboxBridge struct {
	Store     Store
	Publisher InferencePublisher
}

func (b OutboxBridge) PublishPending(ctx context.Context) error {
	batch, err := b.Store.PendingOutbox(ctx, 100)
	if err != nil || len(batch) == 0 {
		return err
	}

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(20)
	for _, req := range batch {
		g.Go(func() error {
			if err := b.Publisher.PublishEval(ctx, req); err != nil {
				return err
			}
			return b.Store.MarkPublished(ctx, req)
		})
	}
	return g.Wait()
}
