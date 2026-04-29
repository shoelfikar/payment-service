package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/db"
	"github.com/shoelfikar/payment-shared/kit/devcert"
	"github.com/shoelfikar/payment-shared/kit/rpc"

	"github.com/shoelfikar/payment-service/internal/payment"
)

// TestMain also runs the process that TestKilled kills.
func TestMain(m *testing.M) {
	if os.Getenv("PAYMENT_CHILD") == "" {
		os.Exit(m.Run())
	}
	if err := child(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func child() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	pool, err := db.Open(ctx, migrations)
	if err != nil {
		return err
	}
	conn, err := dial("provider-service", os.Getenv("PROVIDER"))
	if err != nil {
		return err
	}
	rules := payment.DefaultRules
	rules.SendTimeout = 3 * time.Second
	srv, err := newServer(&service{db: pool, rules: rules, provider: providerv1.NewProviderServiceClient(conn), checkoutURL: checkoutURL})
	if err != nil {
		return err
	}
	l, err := net.FileListener(os.NewFile(3, "socket"))
	if err != nil {
		return err
	}
	return rpc.Serve(ctx, srv, l)
}

func dial(service, address string) (*grpc.ClientConn, error) {
	return rpc.Dial("passthrough:///"+service+":9090", grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "tcp", address)
	}))
}

// unreachable is a database that refuses connections.
func unreachable(t *testing.T) *pgxpool.Pool {
	pool, err := pgxpool.New(t.Context(), "postgres://u:p@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

const checkoutURL = "https://pay.example.com/pay/"

// provider answers as create says and counts the calls. It is both the client
// and the server of provider-service.
type provider struct {
	providerv1.UnimplementedProviderServiceServer
	method  commonv1.Method // the only one it accepts, QRIS by default
	create  func(context.Context) (*providerv1.CreateTransactionResponse, error)
	creates atomic.Int32
	returns atomic.Value // the return address of the last create
	phone   atomic.Value // the phone of the last create
	sent    atomic.Pointer[providerv1.CreateTransactionRequest]
	find    func() ([]*providerv1.Transaction, error)
	known   map[string][]*providerv1.Transaction // by reference, replaces find
	finds   atomic.Int32
	gone    atomic.Bool  // SelectProvider finds nothing
	first   atomic.Int32 // the provider that SelectProvider picks, Xendit by default
	second  atomic.Int32 // the one after it, none by default
	asked   atomic.Int32 // the provider of the last search
	wanted  atomic.Value // the transaction ID of the last search
	bank    *bank        // answers about refunds
}

func (p *provider) SelectProvider(_ context.Context, r *providerv1.SelectProviderRequest) (*providerv1.SelectProviderResponse, error) {
	first := cmp.Or(commonv1.Provider(p.first.Load()), commonv1.Provider_PROVIDER_XENDIT)
	if second := commonv1.Provider(p.second.Load()); second != 0 && slices.Contains(r.GetExclude(), first) {
		first = second
	}
	if p.gone.Load() || slices.Contains(r.GetExclude(), first) {
		return nil, status.Error(codes.Unavailable, "none")
	}
	return &providerv1.SelectProviderResponse{Provider: first}, nil
}

func (p *provider) CreateTransaction(ctx context.Context, r *providerv1.CreateTransactionRequest) (*providerv1.CreateTransactionResponse, error) {
	p.creates.Add(1)
	p.returns.Store(r.GetReturnUrl())
	p.phone.Store(r.GetCustomerPhone())
	p.sent.Store(r)
	if r.GetReferenceId() == "" || r.GetProviderKey() == "" || r.GetAmountIdr() != 10_000 || r.GetMethod() != cmp.Or(p.method, commonv1.Method_METHOD_QRIS) || time.Until(r.GetExpiresAt().AsTime()) < 23*time.Hour {
		return nil, status.Errorf(codes.InvalidArgument, "bad request: %v", r)
	}
	return p.create(ctx)
}

func (p *provider) FindTransactions(_ context.Context, r *providerv1.FindTransactionsRequest) (*providerv1.FindTransactionsResponse, error) {
	p.finds.Add(1)
	p.asked.Store(int32(r.GetProvider()))
	p.wanted.Store(r.GetProviderTransactionId())
	if r.GetMethod() != cmp.Or(p.method, commonv1.Method_METHOD_QRIS) {
		return nil, status.Errorf(codes.InvalidArgument, "bad request: %v", r)
	}
	if p.known != nil {
		return &providerv1.FindTransactionsResponse{Transactions: p.known[r.GetReferenceId()]}, nil
	}
	found, err := p.find()
	return &providerv1.FindTransactionsResponse{Transactions: found}, err
}

type client struct{ *provider }

// payment-service never makes these two calls.
func (client) ListRoutes(context.Context, *providerv1.ListRoutesRequest, ...grpc.CallOption) (*providerv1.ListRoutesResponse, error) {
	panic("not for payment-service")
}

func (client) UpdateRoutes(context.Context, *providerv1.UpdateRoutesRequest, ...grpc.CallOption) (*providerv1.UpdateRoutesResponse, error) {
	panic("not for payment-service")
}

// limited fails a call that could wait forever.
func limited(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("this call has no deadline")
	}
	return nil
}

func (c client) SelectProvider(ctx context.Context, r *providerv1.SelectProviderRequest, _ ...grpc.CallOption) (*providerv1.SelectProviderResponse, error) {
	if err := limited(ctx); err != nil {
		return nil, err
	}
	return c.provider.SelectProvider(ctx, r)
}

func (c client) CreateTransaction(ctx context.Context, r *providerv1.CreateTransactionRequest, _ ...grpc.CallOption) (*providerv1.CreateTransactionResponse, error) {
	if err := limited(ctx); err != nil {
		return nil, err
	}
	return c.provider.CreateTransaction(ctx, r)
}

func (c client) FindTransactions(ctx context.Context, r *providerv1.FindTransactionsRequest, _ ...grpc.CallOption) (*providerv1.FindTransactionsResponse, error) {
	if err := limited(ctx); err != nil {
		return nil, err
	}
	return c.provider.FindTransactions(ctx, r)
}

func (c client) FindRefunds(ctx context.Context, r *providerv1.FindRefundsRequest, _ ...grpc.CallOption) (*providerv1.FindRefundsResponse, error) {
	if err := limited(ctx); err != nil {
		return nil, err
	}
	return c.bank.find(r)
}

func (c client) CreateRefund(ctx context.Context, r *providerv1.CreateRefundRequest, _ ...grpc.CallOption) (*providerv1.CreateRefundResponse, error) {
	if err := limited(ctx); err != nil {
		return nil, err
	}
	return c.bank.create(r)
}

func outcome(o providerv1.Outcome) func(context.Context) (*providerv1.CreateTransactionResponse, error) {
	return func(context.Context) (*providerv1.CreateTransactionResponse, error) {
		return &providerv1.CreateTransactionResponse{Outcome: o}, nil
	}
}

func confirmed(context.Context) (*providerv1.CreateTransactionResponse, error) {
	return &providerv1.CreateTransactionResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED, Transaction: &providerv1.Transaction{
		ProviderTransactionId: "pr-1", AmountIdr: 10_000, Status: providerv1.TransactionStatus_TRANSACTION_STATUS_PENDING,
		Instruction: &commonv1.Instruction{Kind: &commonv1.Instruction_QrString{QrString: "qr"}},
	}}, nil
}

// request is the create of an order. Its key and hash follow from the order.
func request(order string) *paymentv1.CreatePaymentRequest {
	return &paymentv1.CreatePaymentRequest{MerchantId: "m1", IdempotencyKey: "key-" + order, RequestHash: []byte("hash-" + order),
		OrderReference: order, AmountIdr: 10_000, Method: commonv1.Method_METHOD_QRIS}
}

func reason(err error) (codes.Code, string, string) {
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return status.Code(err), info.GetReason(), info.GetMetadata()["payment_id"]
		}
	}
	return status.Code(err), "", ""
}

func wantRefused(t *testing.T, err error, code codes.Code, want paymentv1.ErrorReason) {
	t.Helper()
	if got, why, _ := reason(err); got != code || why != want.String() {
		t.Fatalf("got %v, want %v with %v", err, code, want)
	}
}

// testDB needs Docker. It skips the test only if there is none and DOCKER_HOST
// does not ask for one.
func testDB(t *testing.T) *pgxpool.Pool {
	if os.Getenv("DOCKER_HOST") == "" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	c, err := postgres.Run(t.Context(), "postgres:17.5-alpine", postgres.BasicWaitStrategies(), testcontainers.WithCmdArgs("-c", "fsync=off"))
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	url, err := c.ConnectionString(t.Context(), "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATABASE_URL", url)
	pool, err := db.Open(t.Context(), migrations)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestService(t *testing.T) {
	pool := testDB(t)
	start := func(create func(context.Context) (*providerv1.CreateTransactionResponse, error)) (*service, *provider) {
		p := &provider{create: create}
		return &service{db: pool, rules: payment.DefaultRules, provider: client{p}, checkoutURL: checkoutURL}, p
	}
	must := func(t *testing.T, s *service, r *paymentv1.CreatePaymentRequest) *paymentv1.CreatePaymentResponse {
		t.Helper()
		res, err := s.CreatePayment(t.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	calls := func(t *testing.T, p *provider, want int32) {
		t.Helper()
		if n := p.creates.Load(); n != want {
			t.Errorf("the provider got %d creates, want %d", n, want)
		}
	}

	t.Run("a finished request is replayed", func(t *testing.T) {
		s, p := start(confirmed)
		first := must(t, s, request("replay"))
		a := first.GetPayment().GetAttempts()[0]
		if first.GetReplayed() || first.GetPayment().GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_OPEN || a.GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_PENDING ||
			a.GetProvider() != commonv1.Provider_PROVIDER_XENDIT || a.GetInstruction().GetQrString() != "qr" || first.GetPayment().GetCheckoutToken() == "" {
			t.Errorf("got %v", first)
		}
		p.gone.Store(true) // a replay needs no provider
		if _, err := pool.Exec(t.Context(), "UPDATE attempts SET status = 'EXPIRED', next_lookup_at = NULL WHERE id = $1", a.GetId()); err != nil {
			t.Fatal(err)
		}
		// A later attempt, for example from the payment page, changes nothing.
		if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
			_, err := s.rules.AddAttempt(t.Context(), tx, first.GetPayment().GetId(), payment.NewAttempt{Method: "QRIS", Provider: "XENDIT", TTL: time.Hour})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		again := must(t, s, request("replay"))
		if !again.GetReplayed() || !proto.Equal(first.GetPayment(), again.GetPayment()) {
			t.Errorf("got %v, want %v", again, first)
		}
		calls(t, p, 1)

		got, err := s.GetPayment(t.Context(), &paymentv1.GetPaymentRequest{MerchantId: "m1", PaymentId: first.GetPayment().GetId()})
		if err != nil || got.GetPayment().GetAttempts()[0].GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_EXPIRED {
			t.Errorf("the payment itself must be current: %v, %v", got, err)
		}
		page, err := s.GetCheckout(t.Context(), &paymentv1.GetCheckoutRequest{CheckoutToken: first.GetPayment().GetCheckoutToken()})
		if err != nil || !proto.Equal(page.GetPayment(), got.GetPayment()) {
			t.Errorf("payment page: got %v, %v", page, err)
		}
		for _, token := range []string{"", "NOSUCHTOKEN", first.GetPayment().GetId()} {
			if page, err := s.GetCheckout(t.Context(), &paymentv1.GetCheckoutRequest{CheckoutToken: token}); status.Code(err) != codes.NotFound {
				t.Errorf("token %q: got %v, %v", token, page, err)
			}
		}
		for _, r := range []*paymentv1.GetPaymentRequest{
			{MerchantId: "m2", PaymentId: first.GetPayment().GetId()},
			{MerchantId: "m1", PaymentId: "00000000-0000-0000-0000-000000000000"},
			{MerchantId: "m1", PaymentId: "not an ID"},
		} {
			if got, err := s.GetPayment(t.Context(), r); status.Code(err) != codes.NotFound {
				t.Errorf("%v: got %v, %v", r, got, err)
			}
		}
	})

	t.Run("a request in progress is refused", func(t *testing.T) {
		called, release := make(chan bool, 1), make(chan bool)
		s, p := start(func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			called <- true
			<-release
			return confirmed(ctx)
		})
		done := make(chan *paymentv1.CreatePaymentResponse, 1)
		go func() {
			res, _ := s.CreatePayment(context.Background(), request("progress"))
			done <- res
		}()
		<-called
		_, err := s.CreatePayment(t.Context(), request("progress"))
		wantRefused(t, err, codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REQUEST_IN_PROGRESS)
		other := request("progress")
		other.RequestHash = []byte("other")
		_, err = s.CreatePayment(t.Context(), other)
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_REUSED)
		close(release)
		if first, again := <-done, must(t, s, request("progress")); !again.GetReplayed() || !proto.Equal(first.GetPayment(), again.GetPayment()) {
			t.Errorf("got %v, want %v", again, first)
		}
		calls(t, p, 1)
	})

	t.Run("a key belongs to one request of one merchant", func(t *testing.T) {
		s, p := start(confirmed)
		first := must(t, s, request("reuse"))
		other := request("reuse")
		other.RequestHash = []byte("other")
		_, err := s.CreatePayment(t.Context(), other)
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_REUSED)

		stranger := request("reuse")
		stranger.MerchantId = "m2"
		if res := must(t, s, stranger); res.GetReplayed() || res.GetPayment().GetId() == first.GetPayment().GetId() {
			t.Errorf("another merchant got %v", res)
		}
		calls(t, p, 2)
	})

	t.Run("an order has one payment", func(t *testing.T) {
		s, p := start(confirmed)
		first := must(t, s, request("order"))
		other := request("order")
		other.IdempotencyKey = "key-order-2"
		_, err := s.CreatePayment(t.Context(), other)
		wantRefused(t, err, codes.AlreadyExists, paymentv1.ErrorReason_ERROR_REASON_ORDER_REFERENCE_USED)
		if _, _, id := reason(err); id != first.GetPayment().GetId() {
			t.Errorf("got payment %q", id)
		}
		// The same holds when the key has been forgotten.
		if _, err := pool.Exec(t.Context(), "UPDATE idempotency_keys SET created_at = now() - interval '29 days' WHERE key = 'key-reuse'"); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), "UPDATE idempotency_keys SET created_at = now() - interval '31 days' WHERE key = 'key-order'"); err != nil {
			t.Fatal(err)
		}
		if err := payment.ForgetKeys(t.Context(), pool, 30*24*time.Hour); err != nil {
			t.Fatal(err)
		}
		_, err = s.CreatePayment(t.Context(), request("order"))
		wantRefused(t, err, codes.AlreadyExists, paymentv1.ErrorReason_ERROR_REASON_ORDER_REFERENCE_USED)
		if res := must(t, s, request("reuse")); !res.GetReplayed() {
			t.Errorf("a key of 29 days is gone: %v", res)
		}
		calls(t, p, 1)
	})

	for name, tt := range map[string]struct {
		create func(context.Context) (*providerv1.CreateTransactionResponse, error)
		status paymentv1.AttemptStatus
		reason paymentv1.NotCreatedReason
	}{
		"ambiguous":        {outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), paymentv1.AttemptStatus_ATTEMPT_STATUS_UNKNOWN, 0},
		"unspecified":      {outcome(0), paymentv1.AttemptStatus_ATTEMPT_STATUS_UNKNOWN, 0},
		"confirmed, empty": {outcome(providerv1.Outcome_OUTCOME_CONFIRMED), paymentv1.AttemptStatus_ATTEMPT_STATUS_UNKNOWN, 0},
		"gRPC error": {func(context.Context) (*providerv1.CreateTransactionResponse, error) {
			return nil, status.Error(codes.Unavailable, "")
		}, paymentv1.AttemptStatus_ATTEMPT_STATUS_UNKNOWN, 0},
		"rejected": {outcome(providerv1.Outcome_OUTCOME_REJECTED), paymentv1.AttemptStatus_ATTEMPT_STATUS_NOT_CREATED, paymentv1.NotCreatedReason_NOT_CREATED_REASON_REJECTED},
	} {
		t.Run("result "+name, func(t *testing.T) {
			s, p := start(tt.create)
			first := must(t, s, request("result "+name))
			if a := first.GetPayment().GetAttempts()[0]; a.GetStatus() != tt.status || a.GetNotCreatedReason() != tt.reason {
				t.Errorf("got %v", a)
			}
			if again := must(t, s, request("result "+name)); !again.GetReplayed() || !proto.Equal(first.GetPayment(), again.GetPayment()) {
				t.Errorf("got %v, want %v", again, first)
			}
			calls(t, p, 1)
		})
	}

	t.Run("503 keeps the order usable", func(t *testing.T) {
		s, p := start(outcome(providerv1.Outcome_OUTCOME_NOT_SENT))
		const tries = 8 // more than Rules.MaxAttempts
		for range tries {
			_, err := s.CreatePayment(t.Context(), request("down"))
			wantRefused(t, err, codes.Unavailable, paymentv1.ErrorReason_ERROR_REASON_PROVIDERS_UNAVAILABLE)
		}
		p.gone.Store(true)
		_, err := s.CreatePayment(t.Context(), request("down"))
		wantRefused(t, err, codes.Unavailable, paymentv1.ErrorReason_ERROR_REASON_PROVIDERS_UNAVAILABLE)
		calls(t, p, tries)

		// Many retries arrive when the provider is back.
		s, p = start(slow)
		answers, refused := together(t, s, request("down"), 20)
		if len(answers)+refused != 20 || len(answers) == 0 {
			t.Fatalf("%d answers, %d refused", len(answers), refused)
		}
		for _, a := range answers[0].GetPayment().GetAttempts()[:tries] {
			if a.GetNotCreatedReason() != paymentv1.NotCreatedReason_NOT_CREATED_REASON_NOT_SENT {
				t.Errorf("got %v", a)
			}
		}
		if n := len(answers[0].GetPayment().GetAttempts()); n != tries+1 {
			t.Errorf("%d attempts", n)
		}
		calls(t, p, 1)
	})

	t.Run("nothing is stored without a provider", func(t *testing.T) {
		s, p := start(confirmed)
		p.gone.Store(true)
		_, err := s.CreatePayment(t.Context(), request("none"))
		wantRefused(t, err, codes.Unavailable, paymentv1.ErrorReason_ERROR_REASON_PROVIDERS_UNAVAILABLE)
		var n int
		if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM payments WHERE order_reference = 'none'").Scan(&n); err != nil || n != 0 {
			t.Errorf("%d payments, %v", n, err)
		}
		p.gone.Store(false)
		must(t, s, request("none"))
	})

	t.Run("50 equal requests at the same time", func(t *testing.T) {
		s, p := start(slow)
		answers, refused := together(t, s, request("many"), 50)
		if len(answers)+refused != 50 || len(answers) == 0 {
			t.Errorf("%d answers, %d refused", len(answers), refused)
		}
		var payments, attempts int
		if err := pool.QueryRow(t.Context(), "SELECT count(DISTINCT p.id), count(*) FROM payments p JOIN attempts a ON a.payment_id = p.id WHERE order_reference = 'many'").Scan(&payments, &attempts); err != nil || payments != 1 || attempts != 1 {
			t.Errorf("%d payments and %d attempts, %v", payments, attempts, err)
		}
		calls(t, p, 1)
	})

	t.Run("the merchant hangs up", func(t *testing.T) {
		ctx, hangUp := context.WithCancel(t.Context())
		s, p := start(func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			hangUp()
			time.Sleep(50 * time.Millisecond)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return confirmed(ctx)
		})
		_, _ = s.CreatePayment(ctx, request("hang up"))
		res := must(t, s, request("hang up"))
		if a := res.GetPayment().GetAttempts()[0]; !res.GetReplayed() || a.GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_PENDING {
			t.Errorf("got %v", res)
		}
		calls(t, p, 1)
	})

	t.Run("E08 no database", func(t *testing.T) {
		s, p := start(confirmed)
		s.db = unreachable(t)
		if _, err := s.CreatePayment(t.Context(), request("no database")); status.Code(err) != codes.Unavailable {
			t.Errorf("got %v", err)
		}
		calls(t, p, 0)
	})

	t.Run("killed before the provider answers", func(t *testing.T) { killed(t, os.Getenv("DATABASE_URL")) })
}

func slow(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
	time.Sleep(300 * time.Millisecond)
	return confirmed(ctx)
}

// together sends r n times at once. It returns the answers, which must be the
// same, and how many requests were refused because the first was in progress.
func together(t *testing.T, s *service, r *paymentv1.CreatePaymentRequest, n int) (answers []*paymentv1.CreatePaymentResponse, refused int) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			res, err := s.CreatePayment(t.Context(), r)
			mu.Lock()
			defer mu.Unlock()
			if _, why, _ := reason(err); why == paymentv1.ErrorReason_ERROR_REASON_REQUEST_IN_PROGRESS.String() {
				refused++
			} else if err != nil {
				t.Error(err)
			} else if answers = append(answers, res); !proto.Equal(res.GetPayment(), answers[0].GetPayment()) {
				t.Errorf("got %v and %v", res, answers[0])
			}
		})
	}
	wg.Wait()
	return answers, refused
}

// killed is E05: the process dies while the provider works on the create.
func killed(t *testing.T, database string) {
	certs := t.TempDir()
	if err := devcert.Write(certs, "gateway-service", "payment-service", "provider-service"); err != nil {
		t.Fatal(err)
	}
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	called := make(chan bool, 10)
	p := &provider{create: func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
		called <- true
		<-ctx.Done() // the caller died
		return nil, errors.New("too late")
	}}
	t.Setenv("TLS_DIR", filepath.Join(certs, "provider-service"))
	providers, err := rpc.NewServer(rpc.Callers{
		providerv1.ProviderService_SelectProvider_FullMethodName:    {"payment-service"},
		providerv1.ProviderService_CreateTransaction_FullMethodName: {"payment-service"},
	})
	if err != nil {
		t.Fatal(err)
	}
	providerv1.RegisterProviderServiceServer(providers, p)
	pl := listen()
	go providers.Serve(pl)
	defer providers.Stop()

	l := listen()
	defer l.Close()
	socket, err := l.(*net.TCPListener).File()
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	run := func() *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), os.Args[0])
		cmd.Env = append(os.Environ(), "PAYMENT_CHILD=1", "DATABASE_URL="+database, "PROVIDER="+pl.Addr().String(), "TLS_DIR="+filepath.Join(certs, "payment-service"))
		cmd.ExtraFiles, cmd.Stderr = []*os.File{socket}, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	t.Setenv("TLS_DIR", filepath.Join(certs, "gateway-service"))
	conn, err := dial("payment-service", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	payments := paymentv1.NewPaymentServiceClient(conn)
	create := func() (*paymentv1.CreatePaymentResponse, error) {
		return payments.CreatePayment(t.Context(), request("killed"), grpc.WaitForReady(true))
	}

	first := run()
	lost := make(chan error, 1)
	go func() {
		_, err := create()
		lost <- err
	}()
	<-called
	sent := time.Now()
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	if err := <-lost; err == nil {
		t.Fatal("the killed process answered")
	}

	second := run()
	defer func() { _ = second.Process.Kill(); _ = second.Wait() }()
	_, err = create()
	if time.Since(sent) < 2*time.Second {
		wantRefused(t, err, codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REQUEST_IN_PROGRESS)
	}
	time.Sleep(time.Until(sent.Add(4 * time.Second))) // Rules.SendTimeout is 3 seconds in child
	res, err := create()
	if err != nil {
		t.Fatal(err)
	}
	if a := res.GetPayment().GetAttempts(); len(a) != 1 || a[0].GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_UNKNOWN {
		t.Errorf("got %v", res)
	}
	if n := p.creates.Load(); n != 1 {
		t.Errorf("the provider got %d creates", n)
	}
}

func TestRulesFromEnv(t *testing.T) {
	if r, err := rulesFromEnv(); err != nil || r != payment.DefaultRules {
		t.Errorf("got %v, %v", r, err)
	}
	t.Setenv("PAYMENT_TTL", "12h")
	t.Setenv("OVO_LOCK", "20m")
	t.Setenv("MAX_ATTEMPTS", "3")
	t.Setenv("REPLACE_AFTER", "15s")
	want := payment.DefaultRules
	want.PaymentTTL, want.OVOLock, want.MaxAttempts, want.ReplaceAfter = 12*time.Hour, 20*time.Minute, 3, 15*time.Second
	if r, err := rulesFromEnv(); err != nil || r != want {
		t.Errorf("got %v, %v", r, err)
	}
	for name, v := range map[string]string{"PAYMENT_TTL": "24", "OVO_LOCK": "-1m", "MAX_ATTEMPTS": "0", "REPLACE_AFTER": "10"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, v)
			if r, err := rulesFromEnv(); err == nil {
				t.Errorf("%s=%s gave %v", name, v, r)
			}
		})
	}
}
