package main

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// inPaymentTrace starts a span in the trace that made the payment. The span that
// ctx had, such as that of a webhook, gets a link to it and back.
func inPaymentTrace(ctx context.Context, name, traceparent string) (context.Context, trace.Span) {
	from := trace.SpanFromContext(ctx)
	joined := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
	if trace.SpanContextFromContext(joined).TraceID() == from.SpanContext().TraceID() {
		return otel.Tracer("payment-service").Start(ctx, name)
	}
	ctx, span := otel.Tracer("payment-service").Start(joined, name, trace.WithLinks(trace.Link{SpanContext: from.SpanContext()}))
	from.AddLink(trace.Link{SpanContext: span.SpanContext()})
	return ctx, span
}
