// Package metrics holds lock-free counters exposed in Prometheus text format.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
)

// Registry is the set of server counters and gauges.
type Registry struct {
	ConnsOpen      atomic.Int64
	ConnsTotal     atomic.Int64
	MsgsPublished  atomic.Int64
	MsgsDelivered  atomic.Int64
	MsgsDropped    atomic.Int64
	SlowConsumers  atomic.Int64
	ProtocolErrors atomic.Int64
	Topics         atomic.Int64
	PresenceAlive  atomic.Int64
	HeartbeatsRecv atomic.Int64
}

// WriteText writes all metrics in Prometheus exposition format.
func (r *Registry) WriteText(w io.Writer) {
	gauge := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	counter := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	gauge("relaykit_connections_open", "Currently open TCP connections.", r.ConnsOpen.Load())
	counter("relaykit_connections_total", "TCP connections accepted.", r.ConnsTotal.Load())
	counter("relaykit_messages_published_total", "PUB frames accepted.", r.MsgsPublished.Load())
	counter("relaykit_messages_delivered_total", "MSG frames queued to subscribers.", r.MsgsDelivered.Load())
	counter("relaykit_messages_dropped_total", "Messages dropped for slow consumers.", r.MsgsDropped.Load())
	counter("relaykit_slow_consumers_total", "Clients disconnected for falling behind.", r.SlowConsumers.Load())
	counter("relaykit_protocol_errors_total", "Malformed frames received.", r.ProtocolErrors.Load())
	gauge("relaykit_topics", "Topics with at least one subscriber.", r.Topics.Load())
	gauge("relaykit_presence_alive", "Clients with a recent UDP heartbeat.", r.PresenceAlive.Load())
	counter("relaykit_heartbeats_received_total", "UDP heartbeats received.", r.HeartbeatsRecv.Load())
}

// Handler serves /metrics.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		r.WriteText(w)
	})
}
