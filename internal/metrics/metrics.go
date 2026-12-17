package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	EventsIngested     *prometheus.CounterVec
	DeliveriesTotal    *prometheus.CounterVec
	AttemptsTotal      *prometheus.CounterVec
	DeliveryDuration   *prometheus.HistogramVec
	RetriesScheduled   *prometheus.CounterVec
	CrashRecoveries    *prometheus.CounterVec
	ReplaysTotal       prometheus.Counter
	InFlightDeliveries prometheus.Gauge

	// Queue depth gauges refreshed periodically from Postgres
	QueueDepth *prometheus.GaugeVec
}

func New(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	f := promauto.With(reg)
	return &Metrics{
		EventsIngested: f.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_events_ingested_total",
			Help: "Total webhook events accepted by the ingestion API.",
		}, []string{"event_type", "deduplicated"}),
		DeliveriesTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_deliveries_total",
			Help: "Total terminal or state-transition delivery outcomes.",
		}, []string{"status"}),
		AttemptsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_delivery_attempts_total",
			Help: "Total individual HTTP delivery attempts executed by workers.",
		}, []string{"outcome", "status_class"}),
		DeliveryDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "webhook_delivery_duration_seconds",
			Help:    "Histogram of HTTP webhook delivery attempt latencies in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"outcome"}),
		RetriesScheduled: f.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_delivery_retries_scheduled_total",
			Help: "Total delivery retries scheduled.",
		}, []string{"reason"}),
		CrashRecoveries: f.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_worker_crash_recoveries_total",
			Help: "Total deliveries or stream messages recovered after worker crash/lease expiry.",
		}, []string{"source"}),
		ReplaysTotal: f.NewCounter(prometheus.CounterOpts{
			Name: "webhook_replays_total",
			Help: "Total manual delivery/event replays requested.",
		}),
		InFlightDeliveries: f.NewGauge(prometheus.GaugeOpts{
			Name: "webhook_in_flight_deliveries",
			Help: "Current number of deliveries actively executing on this instance.",
		}),
		QueueDepth: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "webhook_queue_depth",
			Help: "Current number of deliveries by status in PostgreSQL.",
		}, []string{"status"}),
	}
}
