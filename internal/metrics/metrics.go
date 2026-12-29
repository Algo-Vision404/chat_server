// Package metrics defines the server's Prometheus metrics. Each App owns a
// separate registry so several servers can run in one test process.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry *prometheus.Registry

	Connections      prometheus.Gauge
	ConnectionsTotal prometheus.Counter
	SendLatency      prometheus.Histogram
	SyncEvents       prometheus.Histogram
	PublishErrors    prometheus.Counter
	DroppedFrames    prometheus.Counter
	SlowConsumers    prometheus.Counter
	QueueDepth       prometheus.Histogram
	RateLimited      *prometheus.CounterVec
	FramesIn         *prometheus.CounterVec
	HeartbeatQueries prometheus.Counter
	HeartbeatTick    prometheus.Histogram
}

func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		Connections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "chat_ws_connections", Help: "Open WebSocket connections."}),
		ConnectionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_ws_connections_total", Help: "WebSocket connections accepted."}),
		SendLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_send_latency_seconds", Help: "Time from receiving a send frame to enqueueing its ACK.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5}}),
		SyncEvents: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_sync_events", Help: "Events returned per sync page.",
			Buckets: []float64{0, 1, 5, 10, 50, 100, 200, 500}}),
		PublishErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_publish_errors_total", Help: "Live publishes that failed after commit (recovered via sync)."}),
		DroppedFrames: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_dropped_frames_total", Help: "Outbound frames dropped because a connection was closing or full."}),
		SlowConsumers: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_slow_consumer_disconnects_total", Help: "Connections closed because their outbound queue was full."}),
		QueueDepth: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_outbound_queue_depth", Help: "Outbound queue depth observed at enqueue.",
			Buckets: []float64{0, 1, 2, 5, 10, 25, 50, 100, 250}}),
		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_rate_limited_total", Help: "Requests rejected by rate limiting."}, []string{"scope"}),
		FramesIn: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_ws_frames_in_total", Help: "Client frames received, by type."}, []string{"type"}),
		HeartbeatQueries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_heartbeat_db_queries_total", Help: "Database queries issued by the node-wide heartbeat (batched across connections)."}),
		HeartbeatTick: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_heartbeat_tick_seconds", Help: "Time to read watermarks and queue frames for all connections.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5}}),
	}
	m.Registry.MustRegister(
		m.Connections, m.ConnectionsTotal, m.SendLatency, m.SyncEvents, m.PublishErrors,
		m.DroppedFrames, m.SlowConsumers, m.QueueDepth, m.RateLimited, m.FramesIn,
		m.HeartbeatQueries, m.HeartbeatTick,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{Registry: m.Registry})
}
