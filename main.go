package main

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/db"
	"github.com/shoelfikar/payment-shared/kit/events"
	"github.com/shoelfikar/payment-shared/kit/rpc"
	"github.com/shoelfikar/payment-shared/kit/telemetry"

	"github.com/shoelfikar/payment-service/internal/payment"
)

// callers must name every method. One that is missing refuses everyone.
var callers = rpc.Callers{
	paymentv1.PaymentService_CreatePayment_FullMethodName:     {"gateway-service"},
	paymentv1.PaymentService_CreateRefund_FullMethodName:      {"gateway-service"},
	paymentv1.PaymentService_GetPayment_FullMethodName:        {"gateway-service"},
	paymentv1.PaymentService_GetCheckout_FullMethodName:       {"gateway-service"},
	paymentv1.PaymentService_AdminListPayments_FullMethodName: {"gateway-service"},
	paymentv1.PaymentService_AdminGetPayment_FullMethodName:   {"gateway-service"},
	paymentv1.PaymentService_AdminCreateRefund_FullMethodName: {"gateway-service"},
	paymentv1.PaymentService_AdminDecideRefund_FullMethodName: {"gateway-service"},
	paymentv1.PaymentService_AdminListReviews_FullMethodName:  {"gateway-service"},
	paymentv1.PaymentService_AdminCloseReview_FullMethodName:  {"gateway-service"},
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
	rules, err := rulesFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	checkout := os.Getenv("CHECKOUT_URL")
	if checkout == "" {
		log.Fatal("CHECKOUT_URL is empty")
	}
	conn, err := rpc.Dial("provider-service:9090")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	s := &service{db: pool, rules: rules, provider: providerv1.NewProviderServiceClient(conn), checkoutURL: checkout}
	srv, err := newServer(s)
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
	go forgetKeys(ctx, pool)
	go s.expirePayments(ctx)
	stopped := make(chan error, 5)
	go func() { stopped <- serve(ctx, web) }()
	go func() { stopped <- rpc.Serve(ctx, srv, calls) }()
	go func() {
		stopped <- events.Consume(ctx, pool, "payment-service", events.ProviderEvents, s.providerEvent)
	}()
	go func() { stopped <- events.Relay(ctx, pool) }()
	go func() { stopped <- s.lookups(ctx) }()
	for range cap(stopped) {
		if err := <-stopped; err != nil {
			log.Fatal(err)
		}
	}
}

// rulesFromEnv replaces the default limits with the ones that are set.
func rulesFromEnv() (payment.Rules, error) {
	r := payment.DefaultRules
	for name, d := range map[string]*time.Duration{"PAYMENT_TTL": &r.PaymentTTL, "OVO_LOCK": &r.OVOLock, "REPLACE_AFTER": &r.ReplaceAfter} {
		v := os.Getenv(name)
		if v == "" {
			continue
		}
		var err error
		if *d, err = time.ParseDuration(v); err != nil || *d <= 0 {
			return r, fmt.Errorf("%s must be a duration such as 24h, not %q", name, v)
		}
	}
	if v := os.Getenv("MAX_ATTEMPTS"); v != "" {
		var err error
		if r.MaxAttempts, err = strconv.Atoi(v); err != nil || r.MaxAttempts <= 0 {
			return r, fmt.Errorf("MAX_ATTEMPTS must be a positive number, not %q", v)
		}
	}
	return r, nil
}

// forgetKeys deletes old idempotency keys until ctx ends.
func forgetKeys(ctx context.Context, db *pgxpool.Pool) {
	for {
		if err := payment.ForgetKeys(ctx, db, 30*24*time.Hour); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "cannot delete old idempotency keys", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Hour):
		}
	}
}

func newServer(s *service) (*grpc.Server, error) {
	srv, err := rpc.NewServer(callers)
	if err != nil {
		return nil, err
	}
	paymentv1.RegisterPaymentServiceServer(srv, s)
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
