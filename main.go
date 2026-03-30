package main

import (
	"context"
	"embed"
	"errors"
	"log"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/db"
	"github.com/shoelfikar/payment-shared/kit/rpc"
	"github.com/shoelfikar/payment-shared/kit/telemetry"
)

// callers must name every method. One that is missing refuses everyone.
var callers = rpc.Callers{
	paymentv1.PaymentService_CreatePayment_FullMethodName: {"gateway-service"},
	paymentv1.PaymentService_GetPayment_FullMethodName:    {"gateway-service"},
}

//go:embed migrations
var migrations embed.FS

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	flush, err := telemetry.Start(ctx, "payment-service")
	if err != nil {
		log.Fatal(err)
	}
	defer flush()
	pool, err := db.Open(ctx, migrations)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	srv, err := newServer()
	if err != nil {
		log.Fatal(err)
	}
	web, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal(err)
	}
	calls, err := net.Listen("tcp", ":9090")
	if err != nil {
		log.Fatal(err)
	}
	stopped := make(chan error, 2)
	go func() { stopped <- serve(ctx, web) }()
	go func() { stopped <- rpc.Serve(ctx, srv, calls) }()
	for range cap(stopped) {
		if err := <-stopped; err != nil {
			log.Fatal(err)
		}
	}
}

// newServer returns the gRPC server. Its methods are not written yet and answer
// Unimplemented.
func newServer() (*grpc.Server, error) {
	srv, err := rpc.NewServer(callers)
	if err != nil {
		return nil, err
	}
	paymentv1.RegisterPaymentServiceServer(srv, paymentv1.UnimplementedPaymentServiceServer{})
	return srv, nil
}

// serve runs until ctx ends, then lets open requests finish.
func serve(ctx context.Context, l net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(l) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	// Docker kills the container ten seconds after it asks it to stop.
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		return err
	}
	if err := <-failed; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
