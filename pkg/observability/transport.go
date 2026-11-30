// Copyright (c) 2023-2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package observability

import (
	"io"
	"net/http"
	"net/url"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// NewTracingRoundTripper returns an http.RoundTripper that starts a CLIENT span and injects
// trace context into outgoing request headers for every call made through it, so outbound
// calls, including AGS SDK calls, stay part of the request's trace. It uses the app's single
// tracer rather than a separately named scope.
func NewTracingRoundTripper() http.RoundTripper {
	return &tracingRoundTripper{base: http.DefaultTransport}
}

type tracingRoundTripper struct {
	base http.RoundTripper
}

func (t *tracingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	// An instrumented client has already started a CLIENT span for this request and injected its
	// context: the AGS Go SDK (v0.85+) wraps its transport in otelhttp, on top of this one. A second
	// span would only duplicate it, so pass the request through untouched.
	if isClientSpan(trace.SpanFromContext(req.Context())) {
		return t.base.RoundTrip(req)
	}

	// Keep the span name low-cardinality — just the method. The AGS SDK embeds
	// namespace and record keys in the path, so interpolating req.URL.Path here would mint a
	// unique span name per record/namespace. The path lives in the url.full attribute instead.
	ctx, span := Tracer().Start(req.Context(), req.Method,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			semconv.HTTPRequestMethodKey.String(req.Method),
			// Redact query-param values: AGS/OAuth/presigned URLs can carry tokens and codes in
			// the query string, and url.full is exported to the platform and broadly viewable.
			semconv.URLFull(redactURL(req.URL)),
			semconv.ServerAddress(req.URL.Hostname()),
		),
	)

	// Clone before mutating headers: the http.RoundTripper contract forbids modifying the
	// caller's request, and req.WithContext would be a shallow copy sharing the same Header map.
	req = req.Clone(ctx)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.End()
		return resp, err
	}

	span.SetAttributes(semconv.HTTPResponseStatusCodeKey.Int(resp.StatusCode))

	// End the span when the body is closed, not on return. RoundTrip returns as soon as headers
	// arrive, so ending here would exclude body-transfer time and drop body-read errors. If there
	// is no body to read, end immediately.
	if resp.Body == nil || resp.Body == http.NoBody {
		span.End()
		return resp, nil
	}
	resp.Body = &spanEndingBody{ReadCloser: resp.Body, span: span}

	return resp, nil
}

// isClientSpan reports whether span is a recording CLIENT span, i.e. an outbound call already
// being traced by the caller's own instrumentation.
func isClientSpan(span trace.Span) bool {
	ro, ok := span.(sdktrace.ReadOnlySpan)

	return ok && span.IsRecording() && ro.SpanKind() == trace.SpanKindClient
}

// redactURL renders a URL with every query-parameter value replaced by "REDACTED", keeping the
// keys for debuggability. OTel guidance is to redact query values in url.full so secrets carried
// in the query string never reach trace storage.
func redactURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	if u.RawQuery == "" {
		return u.String()
	}

	redacted := *u
	q := redacted.Query()
	for k := range q {
		q[k] = []string{"REDACTED"}
	}
	redacted.RawQuery = q.Encode()

	return redacted.String()
}

// spanEndingBody ends the CLIENT span when the response body is closed, so the span covers the
// full response including body transfer, and records any error hit while reading the body. This
// mirrors how otelhttp wraps the response body.
type spanEndingBody struct {
	io.ReadCloser
	span trace.Span
	once sync.Once
}

func (b *spanEndingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		b.span.RecordError(err)
		b.span.SetStatus(codes.Error, err.Error())
	}
	return n, err
}

func (b *spanEndingBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.span.End() })
	return err
}
