// Copyright (c) 2023-2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package observability

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// RecordError is the one way to report a fault. It does exactly three things, so they
// cannot drift apart:
//
//  1. sets span status to ERROR with a short, low-cardinality description;
//  2. records the exception and error.type on the span;
//  3. emits exactly one ERROR log line, carrying trace_id.
//
// Log once: the layer that handles the error calls this. Layers that wrap and return MUST NOT
// also call it, or one failure becomes six lines.
//
// msg must be a constant string — put the variable detail in attrs.
func RecordError(ctx context.Context, err error, msg string, attrs ...slog.Attr) {
	span := trace.SpanFromContext(ctx)
	span.SetStatus(codes.Error, msg)

	if err != nil {
		span.RecordError(err)
		span.SetAttributes(attribute.String(AttrErrorType, errorType(err)))
		attrs = append(attrs, slog.String("error", err.Error()))
	}

	LoggerFromContext(ctx).LogAttrs(ctx, slog.LevelError, msg, attrs...)
}

// RecordClientError records an *expected* client-fault outcome — NOT_FOUND, ALREADY_EXISTS,
// INVALID_ARGUMENT, any 4xx that is a valid result rather than a bug.
//
// It deliberately leaves span status UNSET and logs at WARN: marking these ERROR is
// what turns a dashboard red for traffic that is working as designed. The outcome is still
// visible on the span as an event plus error.type.
func RecordClientError(ctx context.Context, err error, msg string, attrs ...slog.Attr) {
	span := trace.SpanFromContext(ctx)

	if err != nil {
		span.AddEvent(msg, trace.WithAttributes(
			attribute.String(AttrErrorType, errorType(err)),
		))
		attrs = append(attrs, slog.String("error", err.Error()))
	} else {
		span.AddEvent(msg)
	}

	LoggerFromContext(ctx).LogAttrs(ctx, slog.LevelWarn, msg, attrs...)
}

// errorType returns the concrete type name of the error, which is low cardinality and safe as a
// span attribute. The error *message* is not: it often embeds IDs and free text.
func errorType(err error) string {
	return fmt.Sprintf("%T", err)
}
