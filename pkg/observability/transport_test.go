// Copyright (c) 2023-2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package observability

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

func TestRedactURL(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "no query",
			raw:  "https://example.com/cloudsave/v1/records",
			want: "https://example.com/cloudsave/v1/records",
		},
		{
			name: "single value",
			raw:  "https://example.com/oauth?code=secret",
			want: "https://example.com/oauth?code=REDACTED",
		},
		{
			name: "several parameters",
			raw:  "https://example.com/oauth?code=secret&state=other-secret",
			want: "https://example.com/oauth?code=REDACTED&state=REDACTED",
		},
		{
			name: "repeated parameter",
			raw:  "https://example.com/oauth?token=one&token=two",
			want: "https://example.com/oauth?token=REDACTED",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := url.Parse(tt.raw)
			if err != nil {
				t.Fatalf("parse %q: %v", tt.raw, err)
			}
			if got := redactURL(u); got != tt.want {
				t.Errorf("redactURL(%q) = %q, want %q", tt.raw, got, tt.want)
			}
		})
	}
}

func TestRedactURLNil(t *testing.T) {
	if got := redactURL(nil); got != "" {
		t.Errorf("redactURL(nil) = %q, want empty", got)
	}
}

func TestRedactURLLeavesTheOriginalUnchanged(t *testing.T) {
	const raw = "https://example.com/oauth?code=secret"
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %q: %v", raw, err)
	}

	redactURL(u)

	if got := u.String(); got != raw {
		t.Errorf("original URL = %q, want %q", got, raw)
	}
}

func TestRoundTripStartsOneClientSpanPerCall(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	defer otel.SetTracerProvider(previous)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()

	get := func(t *testing.T, client *http.Client) {
		t.Helper()
		resp, err := client.Get(server.URL + "/records?code=secret")
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}

	t.Run("plain client gets our span, with the query redacted", func(t *testing.T) {
		recorder.Reset()
		get(t, &http.Client{Transport: NewTracingRoundTripper()})

		spans := recorder.Ended()
		if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindClient {
			t.Fatalf("want 1 CLIENT span, got %d", len(spans))
		}
		for _, kv := range spans[0].Attributes() {
			if kv.Key == semconv.URLFullKey && kv.Value.AsString() != server.URL+"/records?code=REDACTED" {
				t.Errorf("url.full = %q, want the query redacted", kv.Value.AsString())
			}
		}
	})

	t.Run("client already instrumented (AGS SDK) gets no second span", func(t *testing.T) {
		recorder.Reset()
		get(t, &http.Client{Transport: otelhttp.NewTransport(NewTracingRoundTripper())})

		if spans := recorder.Ended(); len(spans) != 1 {
			t.Errorf("want 1 CLIENT span (the instrumented client's), got %d", len(spans))
		}
	})
}
