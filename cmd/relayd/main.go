// Command relayd runs the relaykit broker: TCP pub/sub, UDP presence and
// an HTTP endpoint for /metrics and /healthz.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/asheth2310/relaykit/broker"
	"github.com/asheth2310/relaykit/metrics"
	"github.com/asheth2310/relaykit/presence"
	"github.com/asheth2310/relaykit/server"
)

func main() {
	tcpAddr := flag.String("tcp", ":7400", "TCP pub/sub listen address")
	udpAddr := flag.String("udp", ":7401", "UDP heartbeat listen address")
	httpAddr := flag.String("http", ":7402", "HTTP metrics/health listen address")
	queue := flag.Int("queue", 1024, "per-client outbound queue depth (frames)")
	idle := flag.Duration("idle", 90*time.Second, "close idle TCP connections after")
	ttl := flag.Duration("presence-ttl", 15*time.Second, "heartbeat expiry")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	m := &metrics.Registry{}
	srv := server.New(server.Config{Addr: *tcpAddr, QueueDepth: *queue, IdleTimeout: *idle}, broker.New(m), m, log)
	if err := srv.Listen(); err != nil {
		log.Error("tcp listen", "err", err)
		os.Exit(1)
	}

	pc, err := net.ListenPacket("udp", *udpAddr)
	if err != nil {
		log.Error("udp listen", "err", err)
		os.Exit(1)
	}
	go presence.NewTracker(*ttl, m).Serve(ctx, pc)

	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	hs := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http", "err", err)
		}
	}()

	log.Info("relayd started", "tcp", srv.Addr().String(), "udp", pc.LocalAddr().String(), "http", *httpAddr)
	if err := srv.Serve(ctx); err != nil {
		log.Error("serve", "err", err)
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hs.Shutdown(shutdown)
	log.Info("relayd stopped")
}
