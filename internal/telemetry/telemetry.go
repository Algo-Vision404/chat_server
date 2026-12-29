// Package telemetry configures OpenTelemetry tracing.
//
// Code calls Tracer() unconditionally. Until Setup installs a provider the
// global provider is a no-op, so tracing costs almost nothing when off.
package telemetry

import (
	"context"
	"io"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const name = "chatserver"

// Tracer returns the server's tracer from the current global provider.
func Tracer() trace.Tracer { return otel.Tracer(name) }

// SetupStdout installs a provider exporting spans as JSON to w. It returns
// a shutdown function that flushes pending spans.
func SetupStdout(w io.Writer) (func(context.Context) error, error) {
	exp, err := stdouttrace.New(stdouttrace.WithWriter(w))
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return tp.Shutdown, nil
}

// TraceID returns the trace id in ctx, or "" when there is no sampled span.
func TraceID(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}
