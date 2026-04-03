package main

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"

	"github.com/shoelfikar/payment-service/internal/payment"
)

func TestAdmin(t *testing.T) {
	pool := testDB(t)
	s := &service{db: pool, rules: payment.DefaultRules, provider: client{&provider{create: confirmed}}}
	list := func(r *paymentv1.AdminListPaymentsRequest) (orders []string, res *paymentv1.AdminListPaymentsResponse) {
		t.Helper()
		res, err := s.AdminListPayments(t.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range res.GetPayments() {
			orders = append(orders, p.GetOrderReference())
		}
		return orders, res
	}
	if orders, res := list(&paymentv1.AdminListPaymentsRequest{}); len(orders) != 0 || res.GetMore() {
		t.Errorf("empty: got %v", res)
	}

	var want []string // newest first
	for i := range pageSize + 2 {
		r := request(fmt.Sprintf("order-%d", i))
		r.MerchantId = fmt.Sprintf("m%d", i%2)
		if _, err := s.CreatePayment(t.Context(), r); err != nil {
			t.Fatal(err)
		}
		want = append([]string{r.GetOrderReference()}, want...)
	}
	first, res := list(&paymentv1.AdminListPaymentsRequest{})
	if fmt.Sprint(first) != fmt.Sprint(want[:pageSize]) || !res.GetMore() {
		t.Errorf("first page: got %v, more %v", first, res.GetMore())
	}
	last := res.GetPayments()[pageSize-1].GetId()
	rest, res := list(&paymentv1.AdminListPaymentsRequest{AfterId: last})
	if fmt.Sprint(rest) != fmt.Sprint(want[pageSize:]) || res.GetMore() {
		t.Errorf("last page: got %v, more %v", rest, res.GetMore())
	}

	// order-1 was lost at Xendit and paid at Midtrans.
	id := res.GetPayments()[0].GetId()
	for _, q := range []string{
		`UPDATE payments SET status = 'PAID' WHERE id = $1`,
		`UPDATE attempts SET status = 'UNKNOWN', unknown_at = created_at WHERE payment_id = $1`,
		`INSERT INTO attempts (id, payment_id, number, method, provider, reference_id, provider_key, status, not_created_reason, provider_transaction_id, created_at, expires_at)
			VALUES (gen_random_uuid(), $1, 2, 'VA', 'MIDTRANS', 'ref-2', 'key-2', 'PAID', '', 'tx-2', now(), now())`,
	} {
		if _, err := pool.Exec(t.Context(), q, id); err != nil {
			t.Fatal(err)
		}
	}
	const (
		paid     = paymentv1.PaymentStatus_PAYMENT_STATUS_PAID
		expired  = paymentv1.PaymentStatus_PAYMENT_STATUS_EXPIRED
		qris     = commonv1.Method_METHOD_QRIS
		va       = commonv1.Method_METHOD_VA
		xendit   = commonv1.Provider_PROVIDER_XENDIT
		midtrans = commonv1.Provider_PROVIDER_MIDTRANS
	)
	for _, c := range []struct {
		r    *paymentv1.AdminListPaymentsRequest
		want string
	}{
		{&paymentv1.AdminListPaymentsRequest{Status: paid}, "[order-1]"},
		{&paymentv1.AdminListPaymentsRequest{Status: expired}, "[]"},
		{&paymentv1.AdminListPaymentsRequest{Method: va}, "[order-1]"},
		{&paymentv1.AdminListPaymentsRequest{Provider: midtrans}, "[order-1]"},
		{&paymentv1.AdminListPaymentsRequest{Method: qris, Provider: midtrans}, "[]"}, // two different attempts
		{&paymentv1.AdminListPaymentsRequest{Status: paid, Method: qris, Provider: xendit}, "[order-1]"},
		{&paymentv1.AdminListPaymentsRequest{Method: qris, AfterId: last}, "[order-1 order-0]"},
	} {
		if orders, _ := list(c.r); fmt.Sprint(orders) != c.want {
			t.Errorf("%v: got %v, want %s", c.r, orders, c.want)
		}
	}

	got, err := s.AdminGetPayment(t.Context(), &paymentv1.AdminGetPaymentRequest{PaymentId: id})
	if err != nil {
		t.Fatal(err)
	}
	a := got.GetPayment().GetAttempts()
	if len(a) != 2 || a[0].GetUnknownAt() == nil || a[1].GetUnknownAt() != nil || a[1].GetProviderTransactionId() != "tx-2" {
		t.Errorf("got %v", got)
	}
	if _, res := list(&paymentv1.AdminListPaymentsRequest{Status: paid}); !proto.Equal(res.GetPayments()[0], got.GetPayment()) {
		t.Errorf("the list has %v, the detail %v", res.GetPayments()[0], got.GetPayment())
	}
	for _, id := range []string{"", "x", "00000000-0000-0000-0000-000000000000"} {
		if got, err := s.AdminGetPayment(t.Context(), &paymentv1.AdminGetPaymentRequest{PaymentId: id}); status.Code(err) != codes.NotFound {
			t.Errorf("%q: got %v, %v", id, got, err)
		}
	}
	if res, err := s.AdminListPayments(t.Context(), &paymentv1.AdminListPaymentsRequest{AfterId: "x"}); status.Code(err) != codes.NotFound {
		t.Errorf("got %v, %v", res, err)
	}
}
