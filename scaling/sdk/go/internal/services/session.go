package services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/clients"
)

type reservation struct {
	clients.Recovery
	offered time.Time // zero while executing
}

type completion struct {
	sequence int64
	err      error
}

// Only the control loop mutates reservations. A single credit keeps every task
// independently recoverable, even when several grants target the same route.
type capacity struct {
	pending  map[int64]*reservation
	sequence int64
	next     [2]int
}

func (c *capacity) fill(reg clients.Registration, routes []clients.Route, now time.Time) []clients.Recovery {
	free := [2]int{reg.ActivitySlots, reg.WorkflowSlots}
	for _, r := range c.pending {
		free[r.Grant.Kind]--
	}
	var batch []clients.Recovery
	for _, lane := range reg.Capabilities {
		kind := lane.Kind
		for skipped := 0; free[kind] > 0 && skipped < len(routes); {
			route := routes[c.next[kind]%len(routes)]
			c.next[kind] = (c.next[kind] + 1) % len(routes)
			if route.HubID != lane.HubID || !route.LeaseUntil.After(now) {
				skipped++
				continue
			}
			skipped = 0
			c.sequence++
			grant := clients.Recovery{Session: route.Session, Grant: clients.Grant{
				Sequence: c.sequence, HubID: route.HubID, Partition: route.Partition,
				OwnerEpoch: route.OwnerEpoch, Kind: kind, Credits: 1,
			}}
			c.pending[c.sequence] = &reservation{Recovery: grant, offered: now}
			batch = append(batch, grant)
			free[kind]--
		}
	}
	return batch
}

func (w *Worker) session(ctx context.Context, conn *clients.GRPC) (unresolved []clients.Recovery, err error) {
	reg := w.registry.registration
	session, err := conn.Attach(ctx, reg)
	if err != nil {
		return nil, err
	}
	w.log.Print("Go worker attached")

	c := capacity{pending: make(map[int64]*reservation)}
	done := make(chan completion, reg.WorkflowSlots+reg.ActivitySlots)
	running := 0
	finish := func(result completion) error {
		running--
		if result.err == nil {
			delete(c.pending, result.sequence)
		}
		return result.err
	}
	defer func() {
		session.Close()
		// Keep lease renewal and frozen REST replay alive across stream loss.
		// Join all handlers before retirement and before advertising new slots.
		for running > 0 {
			finish(<-done)
		}
		for _, r := range c.pending {
			unresolved = append(unresolved, r.Recovery)
		}
	}()

	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	var routes []clients.Route
	for {
		select {
		case <-session.Done():
			return nil, session.Err()
		case result := <-done:
			if err := finish(result); err != nil {
				return nil, err
			}
		case <-ticker.C:
			now := time.Now()
			for _, r := range c.pending {
				if !r.offered.IsZero() && now.Sub(r.offered) > 10*time.Second {
					return nil, fmt.Errorf("grant %d response timed out", r.Grant.Sequence)
				}
			}
			if batch := c.fill(reg, routes, now); len(batch) > 0 {
				if err := session.Offer(batch); err != nil {
					return nil, err
				}
			}
		case frame := <-session.Frames:
			switch frame.Kind {
			case "pulse":
			case "topology":
				if err := json.Unmarshal(frame.Payload, &routes); err != nil {
					return nil, err
				}
			case "assignment":
				var a clients.Assignment
				if err := json.Unmarshal(frame.Payload, &a); err != nil {
					return nil, err
				}
				seq := a.Grant.Sequence
				r := c.pending[seq]
				if r == nil || r.offered.IsZero() || a.SessionID != r.Session.SessionID || a.Grant != r.Grant || len(a.Tasks) > 1 || a.Uncertain {
					return nil, fmt.Errorf("unexpected or uncertain grant %d", seq)
				}
				if len(a.Tasks) == 0 {
					delete(c.pending, seq)
					continue
				}
				t := a.Tasks[0]
				if t.HubID != w.hubID || t.PartitionID != r.Grant.Partition || t.ID == "" || t.Epoch < 1 || !t.LeaseUntil.After(time.Now()) {
					return nil, fmt.Errorf("invalid task assignment")
				}
				r.offered = time.Time{}
				running++
				go func() {
					done <- completion{seq, w.process(ctx, t, r.Recovery, session.Execute)}
				}()
			default:
				return nil, fmt.Errorf("unexpected control frame %q", frame.Kind)
			}
		}
	}
}
