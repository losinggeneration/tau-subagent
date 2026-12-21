package subagent

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// report is one published value. Session is empty for host-wide text.
type report struct {
	session, message string
}

// ReportStatus publishes host-local running/queued totals until cancellation.
// The sender must honor its context.
func (r *Runs) ReportStatus(ctx context.Context, send func(context.Context, string) error) error {
	return publish(ctx, "subagent status", r.status, func(ctx context.Context, value report) error {
		return send(ctx, value.message)
	})
}

// ReportPendingTurn publishes, per parent session, whether a completion message
// will still start a turn there. An empty reason clears the session. The sender
// must honor its context.
func (r *Runs) ReportPendingTurn(ctx context.Context, send func(ctx context.Context, session, reason string) error) error {
	return publish(ctx, "pending turn", r.pendingTurn, func(ctx context.Context, value report) error {
		if value.session == "" {
			return nil
		}
		return send(ctx, value.session, value.message)
	})
}

func (r *Runs) status() report {
	r.mu.Lock()
	defer r.mu.Unlock()
	running, queued := 0, 0
	for _, entry := range r.entries {
		switch entry.State {
		case "running":
			running++
		case "queued":
			queued++
		}
	}
	if running+queued == 0 {
		return report{}
	}
	return report{message: fmt.Sprintf("Subagents: %d running · %d queued", running, queued)}
}

// pendingTurn counts runs until their completion is delivered, not until they
// finish, so the parent never looks idle in between.
func (r *Runs) pendingTurn() report {
	r.mu.Lock()
	defer r.mu.Unlock()
	owed := 0
	for _, entry := range r.entries {
		if entry.settled || entry.Parent != r.activeParent {
			continue
		}
		if entry.Delivery == "sending" || entry.req.Notify && entry.ctx.Err() == nil {
			owed++
		}
	}
	switch owed {
	case 0:
		return report{session: r.activeParent}
	case 1:
		return report{session: r.activeParent, message: "1 subagent"}
	}
	return report{session: r.activeParent, message: fmt.Sprintf("%d subagents", owed)}
}

// publish sends each change to current until cancellation, then clears it.
// Delivery happens outside registry locks, with a one-second deadline.
// Snapshots are coalesced rather than queued.
func publish(ctx context.Context, name string, current func() report, send func(context.Context, report) error) (err error) {
	var previous report
	defer func() {
		clearCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if clearErr := send(clearCtx, report{session: previous.session}); clearErr != nil {
			err = errors.Join(err, fmt.Errorf("clear %s: %w", name, clearErr))
		}
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	sent := false
	for {
		if ctx.Err() != nil {
			return err
		}
		next := current()
		if previous.message != "" && next.session != previous.session {
			// Clear the old session first. The next tick publishes the new one.
			next = report{session: previous.session}
		}
		if !sent || next != previous {
			delivery, cancel := context.WithTimeout(ctx, time.Second)
			deliveryErr := send(delivery, next)
			cancel()
			if deliveryErr == nil {
				previous = next
				sent = true
			} else if ctx.Err() == nil {
				err = fmt.Errorf("publish %s: %w", name, deliveryErr)
			}
		}
		select {
		case <-ctx.Done():
			return err
		case <-ticker.C:
		}
	}
}
