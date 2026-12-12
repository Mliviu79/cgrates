// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// What the holder publishes carries the trace of the message it applied, so billing-api's record of a charge
// continues that trace.
func TestAPublishedMessageCarriesItsTrace(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{7}, SpanID: trace.SpanID{8},
		TraceFlags: trace.FlagsSampled})
	msg := traced(trace.ContextWithSpanContext(context.Background(), sc), "billing.out.charge", []byte("{}"))
	if got := msg.Header.Get("traceparent"); !strings.Contains(got, sc.TraceID().String()) {
		t.Fatalf("traceparent %q, want trace %s", got, sc.TraceID())
	}
}
