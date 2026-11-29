package main

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/event"
)

// The archive client carries two watches under cline run, the router's and
// the feeder's, and a client takes one monitor, so passed as they are the
// second would replace the first.
func TestEveryTopologyMonitorHearsTheChange(t *testing.T) {
	var a, b int
	m := topologyMonitors([]*event.ServerMonitor{
		{TopologyDescriptionChanged: func(*event.TopologyDescriptionChangedEvent) { a++ }},
		{},
		{TopologyDescriptionChanged: func(*event.TopologyDescriptionChangedEvent) { b++ }},
	})
	m.TopologyDescriptionChanged(&event.TopologyDescriptionChangedEvent{})
	if a != 1 || b != 1 {
		t.Fatalf("each monitor should hear the change once: got %d and %d", a, b)
	}
}
