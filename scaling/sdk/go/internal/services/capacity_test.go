package services

import (
	"testing"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/clients"
)

func TestPartitionOffersReserveUntilCompletion(t *testing.T) {
	now := time.Now()
	reg := clients.Registration{WorkflowSlots: 8, ActivitySlots: 1, Capabilities: []clients.Lane{
		{HubID: "test", Kind: clients.WorkflowTask}, {HubID: "test", Kind: clients.ActivityTask},
	}}
	routes := []clients.Route{{HubID: "test", Partition: 5, LeaseUntil: now}}
	for i := range 4 {
		routes = append(routes, clients.Route{HubID: "test", Partition: i, LeaseUntil: now.Add(time.Minute)})
	}
	c := capacity{pending: make(map[int64]*reservation)}
	batch := c.fill(reg, routes, now)
	if len(batch) != 9 {
		t.Fatalf("batch: %+v", batch)
	}
	for i, r := range batch[:8] {
		if r.Grant.Partition != i%4 || r.Grant.Sequence != int64(i+1) || r.Grant.Kind != clients.WorkflowTask {
			t.Fatalf("unexpected grant %+v", r)
		}
	}
	c.pending[2].offered = time.Time{}
	if extra := c.fill(reg, routes, now); len(extra) != 0 {
		t.Fatalf("overbooked: %+v", extra)
	}
	delete(c.pending, 2)
	refill := c.fill(reg, routes, now)
	if len(refill) != 1 || refill[0].Grant.Sequence != 10 || refill[0].Grant.Kind != clients.WorkflowTask {
		t.Fatalf("wrong refill: %+v", refill)
	}
	if extra := c.fill(reg, routes, now.Add(time.Minute)); len(extra) != 0 {
		t.Fatal(extra)
	}
}
