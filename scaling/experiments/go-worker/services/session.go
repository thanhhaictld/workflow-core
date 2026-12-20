package services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
)

func (w *Worker) session(ctx context.Context, conn *clients.GRPC) (*clients.Recovery, error) {
	registration := w.registry.registration
	session, err := conn.Attach(ctx, registration)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	w.log.Print("Go worker attached")

	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	var routes []clients.Route
	var seq int64
	var offered time.Time
	var pending *clients.Recovery
	next := 0
	for {
		select {
		case <-session.Done():
			return pending, session.Err()
		case <-ticker.C:
			if pending != nil {
				if time.Since(offered) > 10*time.Second {
					return pending, fmt.Errorf("grant response timed out")
				}
				continue
			}
			if len(routes) == 0 {
				continue
			}
			route := routes[next%len(routes)]
			lane := registration.Capabilities[(next/len(routes))%len(registration.Capabilities)]
			next++
			if route.HubID != w.hubID || !route.LeaseUntil.After(time.Now()) {
				continue
			}
			seq++
			pending = &clients.Recovery{
				Session: route.Session,
				Grant: clients.Grant{
					Sequence: seq, HubID: route.HubID, Partition: route.Partition,
					OwnerEpoch: route.OwnerEpoch, Kind: lane.Kind, Credits: 1,
				},
			}
			offered = time.Now()
			if err := session.Offer(*pending); err != nil {
				return pending, err
			}
		case frame := <-session.Frames:
			switch frame.Kind {
			case "pulse":
			case "topology":
				if err := json.Unmarshal(frame.Payload, &routes); err != nil {
					return pending, err
				}
			case "assignment":
				var assignment clients.Assignment
				if err := json.Unmarshal(frame.Payload, &assignment); err != nil {
					return pending, err
				}
				if err := w.acceptAssignment(ctx, assignment, pending, session.Execute); err != nil {
					return pending, err
				}
				pending = nil
			default:
				return pending, fmt.Errorf("unexpected control frame %q", frame.Kind)
			}
		}
	}
}

func (w *Worker) acceptAssignment(ctx context.Context, a clients.Assignment, pending *clients.Recovery, send operation) error {
	if pending == nil || a.SessionID != pending.Session.SessionID || a.Grant != pending.Grant ||
		len(a.Tasks) > 1 || a.Uncertain {
		return fmt.Errorf("unexpected or uncertain grant")
	}
	if len(a.Tasks) == 0 {
		return nil
	}
	t := a.Tasks[0]
	if t.HubID != w.hubID || t.PartitionID != pending.Grant.Partition ||
		t.ID == "" || t.Epoch < 1 || !t.LeaseUntil.After(time.Now()) {
		return fmt.Errorf("invalid task assignment")
	}
	return w.process(ctx, t, *pending, send)
}
