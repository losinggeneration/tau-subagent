package subagent

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ReportStatus publishes host-local running/queued totals until cancellation.
// The sender must honor its context. Delivery happens outside registry locks,
// with a one-second deadline. Snapshots are coalesced rather than queued.
func (r *Runs) ReportStatus(ctx context.Context, send func(context.Context, string) error) (err error) {
	defer func() {
		clearCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if clearErr := send(clearCtx, ""); clearErr != nil {
			err = errors.Join(err, fmt.Errorf("clear subagent status: %w", clearErr))
		}
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	previous := ""
	sent := false
	for {
		if ctx.Err() != nil {
			return err
		}
		r.mu.Lock()
		running, queued := 0, 0
		for _, entry := range r.entries {
			switch entry.State {
			case "running":
				running++
			case "queued":
				queued++
			}
		}
		r.mu.Unlock()
		message := ""
		if running+queued > 0 {
			message = fmt.Sprintf("Subagents: %d running · %d queued", running, queued)
		}
		if !sent || message != previous {
			delivery, cancel := context.WithTimeout(ctx, time.Second)
			deliveryErr := send(delivery, message)
			cancel()
			if deliveryErr == nil {
				previous = message
				sent = true
			} else if ctx.Err() == nil {
				err = fmt.Errorf("publish subagent status: %w", deliveryErr)
			}
		}
		select {
		case <-ctx.Done():
			return err
		case <-ticker.C:
		}
	}
}
