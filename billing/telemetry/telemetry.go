// SPDX-License-Identifier: AGPL-3.0-or-later

// Package telemetry sends the billing holder's traces, metrics and logs over OpenTelemetry, configured only by the
// standard OTEL_* environment: OTEL_SDK_DISABLED=true sends nothing; OTEL_TRACES_EXPORTER, OTEL_METRICS_EXPORTER and
// OTEL_LOGS_EXPORTER pick each signal's exporter (otlp by default, none, console); OTEL_EXPORTER_OTLP_ENDPOINT and
// OTEL_EXPORTER_OTLP_PROTOCOL say where and how; OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES name the process.
// Trace context crosses NATS in message headers ([Inject], [Extract]).
package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Name is the instrumentation scope of the billing holder's own spans, metrics and logs.
const Name = "github.com/cgrates/cgrates/billing"

// Start sets the global tracer, meter and logger providers and the trace context propagator. shutdown flushes and
// stops them; it is safe to call when telemetry is off.
func Start(ctx context.Context, service string) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{},
		propagation.Baggage{}))
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return func(context.Context) error { return nil }, nil
	}
	// the environment's service name and attributes win over the default
	res, err := resource.Merge(resource.NewSchemaless(attribute.String("service.name", service)),
		resource.Environment())
	if err != nil {
		return nil, err
	}
	var stops []func(context.Context) error
	shutdown = func(ctx context.Context) error {
		var errs []error
		for _, stop := range stops {
			errs = append(errs, stop(ctx))
		}
		return errors.Join(errs...)
	}
	spans, err := autoexport.NewSpanExporter(ctx)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(spans), sdktrace.WithResource(res))
	stops = append(stops, tp.Shutdown)
	otel.SetTracerProvider(tp)

	reader, err := autoexport.NewMetricReader(ctx)
	if err != nil {
		return nil, errors.Join(err, shutdown(ctx))
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(res))
	stops = append(stops, mp.Shutdown)
	otel.SetMeterProvider(mp)
	if err := runtime.Start(runtime.WithMeterProvider(mp)); err != nil {
		return nil, errors.Join(err, shutdown(ctx))
	}

	logs, err := autoexport.NewLogExporter(ctx)
	if err != nil {
		return nil, errors.Join(err, shutdown(ctx))
	}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewBatchProcessor(logs)), sdklog.WithResource(res))
	stops = append(stops, lp.Shutdown)
	otel.SetLoggerProvider(lp)
	return shutdown, nil
}

// Logger writes to h and to the OpenTelemetry logs, each record with the trace and span of its context.
func Logger(h slog.Handler) *slog.Logger {
	return slog.New(slog.NewMultiHandler(h, otelslog.NewHandler(Name)))
}

// Headers is a message's headers as a carrier of trace context: NATS headers have the same shape.
type Headers map[string][]string

// Get implements [propagation.TextMapCarrier].
func (h Headers) Get(key string) string {
	if v := h[key]; len(v) > 0 {
		return v[0]
	}
	return ""
}

// Set implements [propagation.TextMapCarrier].
func (h Headers) Set(key, value string) { h[key] = []string{value} }

// Keys implements [propagation.TextMapCarrier].
func (h Headers) Keys() []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	return keys
}

// Inject writes ctx's trace context into h.
func Inject(ctx context.Context, h map[string][]string) {
	otel.GetTextMapPropagator().Inject(ctx, Headers(h))
}

// Extract is ctx carrying the trace context of h.
func Extract(ctx context.Context, h map[string][]string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, Headers(h))
}

// Tracer is the billing holder's tracer.
func Tracer() trace.Tracer { return otel.Tracer(Name) }

// Meter is the billing holder's meter.
func Meter() metric.Meter { return otel.Meter(Name) }

// Received starts a consumer span for a message received with headers h, the child of the trace they carry.
func Received(ctx context.Context, name string, h map[string][]string,
	attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer().Start(Extract(ctx, h), name, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attrs...))
}

// Fail records err on span, when there is one.
func Fail(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}
