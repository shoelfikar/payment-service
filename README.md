# payment-service

Stores the payments, attempts, refunds, and reviews of the Payment Orchestration Gateway, and decides how each of them changes. To run the whole system, start at [payment-platform](https://github.com/shoelfikar/payment-platform).

- A **payment** belongs to one order of one merchant.
- An **attempt** is one request to one provider to get that payment paid. A payment can have several attempts.
- A **refund** gives back money of one paid attempt.
- A **review** is money that arrived but did not settle a payment. An admin handles it.

## Interfaces

| Interface | Direction | Use |
|---|---|---|
| gRPC on port 9090 | In | The methods of `PaymentService`. Only `gateway-service` may call them, with mTLS |
| gRPC to `provider-service` | Out | Creates and finds transactions and refunds |
| Kafka topic `provider.events.v1` | In | Tells which attempt or refund got a webhook |
| Kafka topic `payment.events.v1` | Out | Tells that a payment is paid |

## Statuses

| Payment | Meaning |
|---|---|
| `OPEN` | Nobody paid yet |
| `PAID` | An attempt brought the exact amount |
| `EXPIRED` | The time is over, and no attempt can be expected to bring money. Late money still makes the payment `PAID` |

| Attempt | Meaning |
|---|---|
| `SENDING` | The create request is on its way |
| `UNKNOWN` | The answer got lost or is not clear. The provider may have the payment |
| `PENDING` | The provider has the payment, and the customer can pay it |
| `PAID` | The money arrived |
| `FAILED` | The provider reports a failure |
| `EXPIRED` | The time to pay is over |
| `NOT_CREATED` | The provider does not have the payment |

| Refund | Meaning |
|---|---|
| `SENDING` | The refund request is on its way |
| `UNKNOWN` | The answer got lost or is not clear. The money may have moved |
| `PENDING` | The provider is working on the refund |
| `NEEDS_REVIEW` | The provider does not list the refund after 24 hours. An admin decides |
| `SUCCEEDED` | The money went back |
| `FAILED` | The money did not go back |

## How a payment gets paid

The service stores an attempt with a unique `reference_id` before it calls a provider. A webhook only names an attempt. The service then reads the status and the amount from the API of the provider, and only that answer settles the payment.

Lookups find a payment without a webhook too. The service asks about an open attempt every minute until it expires, every hour for the next 24 hours, and then once a day.

If a provider cannot be reached, nothing was created there. The service then makes a new attempt at the next provider of that method.

An attempt ends when the provider says so, if that is earlier than the requested time.

## When the answer to a create request gets lost

A timeout is not a failure, because the provider may have the payment.

1. The attempt becomes `UNKNOWN`, and the service searches for its `reference_id` after 1, 2, 4, 8, and 10 seconds.
2. If the search finds the payment with its code, number, or link, the customer gets it. No second request is sent.
3. If the result is still missing after `REPLACE_AFTER`, the service makes a new attempt. It keeps searching for the old one, because the customer may still pay it.

Midtrans does not return the QR code in a search. The service repeats the same create request there once, with the same key, while the attempt is younger than 5 minutes. This step is not verified up to a paid payment, because the Midtrans simulator refuses to pay QRIS.

## OVO

OVO asks the customer on the phone. That request can be on the phone even if the answer of the provider got lost. An OVO attempt therefore locks the payment for `OVO_LOCK`.

- During the lock, the service refuses every new attempt, and does not replace a lost OVO attempt.
- The lock ends early only if the provider reports a failure or an expiry, or if the request was certainly not created. An empty search does not end it.
- `OVO_LOCK` must be longer than the time to pay at the provider, which is 15 minutes at Xendit.
- The service passes the phone number of the customer to the provider and never stores it.

The phone stops asking long before the lock ends: after 15 minutes at Xendit, 65 seconds at Midtrans, and about 70 seconds at DOKU. The `expires_at` of an OVO attempt in the API is that time. The time of Midtrans comes from its documentation and is not verified.

DOKU answers an OVO request only after the customer acts, or after about 70 seconds. The merchant therefore gets an answer with a `SENDING` attempt first, and the request continues in the background. If the service stops meanwhile, it does not send the request again. It looks up the result 110 seconds after it made the attempt.

## Refunds

The service stores a refund first and sends it exactly once. Xendit gives the money back again if it gets the same `reference_id` twice.

- One attempt can have only one unfinished refund at a time. `NEEDS_REVIEW` counts as unfinished.
- The sum of all refunds cannot be more than the money that the attempt brought.
- Virtual accounts and OVO have no refunds.

The service compares its refunds with the list of the provider before each new refund, after a refund webhook, and at regular times. The first check runs 30 seconds after the refund. The waits then double up to one hour, and become one day after the first day.

| The list of the provider | What happens to the refund |
|---|---|
| Has the refund | It takes the status of the provider, also if it was `FAILED` here |
| Does not have it, and the provider refused it with `REFUND_IN_PROGRESS` or `INELIGIBLE_TRANSACTION` | It becomes `FAILED` after one minute. The refusal alone proves nothing, because Xendit sends it for refunds that it made too |
| Does not have it, and its status is `UNKNOWN` | It becomes `NEEDS_REVIEW` after 24 hours |
| Cannot be read | Nothing |

The decision of an admin moves no money. The table `refund_decisions` keeps the admin, the note, and the time.

## Reviews

Money becomes a row in `review_items` if its payment is already paid, or if the amount is wrong. The service never refunds it by itself. There are two ways to close a review:

- Refunds return all of the money. If one attempt received several transactions, refunds return only the first one, so the reviews of the others stay open.
- An admin handles the money outside the system and writes a note. After that, the service refuses a refund of the same money.

Both ways lock the payment, so only one of them can succeed.

## Traces

One payment has one trace. The service stores the trace of the create request in `payments.traceparent`, and the webhook, the notification, and the first lookups continue it. Routine lookups have their own traces. Search for the tag `payment_id` to find both.

## Configuration

| Variable | Content | Default |
|---|---|---|
| `DATABASE_URL` | The address of the database `payment_payment`, with the user of the same name | Required |
| `TLS_DIR` | The folder with `tls.crt`, `tls.key`, and `ca.crt` | Required |
| `KAFKA_BROKERS` | The address of Kafka, such as `kafka:9092` | Required |
| `CHECKOUT_URL` | The start of the address of the payment page. DANA and ShopeePay return the customer to `<CHECKOUT_URL><token>/kembali` | Required |
| `PAYMENT_TTL` | How long a customer can pay | `24h` |
| `OVO_LOCK` | How long an OVO attempt locks the payment | `17m` |
| `MAX_ATTEMPTS` | How many attempts a payment can have. Attempts that never reached a provider do not count | `5` |
| `REPLACE_AFTER` | How long a result can stay unknown before the service makes a new attempt | `10s` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The receiver of the traces, such as `http://jaeger:4317`. If it is empty, no trace is sent | Empty |

The service applies new files in `migrations/` when it starts. `make databases` in payment-platform creates the database and the user.

## Develop

Some tests start Postgres in a container. Without Docker, those tests are skipped.

```bash
make test
make lint
make vuln
docker build -t payment-service .
```
