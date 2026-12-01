// Copyright (c) 2026 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package service

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"extend-custom-guild-service/pkg/observability"
	pb "extend-custom-guild-service/pkg/pb"
	asyncMessaging "extend-custom-guild-service/pkg/pb/async_messaging"
)

// capturingPublisher records the message it is asked to publish.
type capturingPublisher struct {
	published *asyncMessaging.PublishMessageRequest
}

func (c *capturingPublisher) PublishMessage(_ context.Context, in *asyncMessaging.PublishMessageRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.published = in

	return &emptypb.Empty{}, nil
}

func useTracing(t *testing.T) {
	t.Helper()

	previousTP, previousProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTP)
		otel.SetTextMapPropagator(previousProp)
	})
}

func TestJoinPublishesTheTraceContextInTheMetadata(t *testing.T) {
	useTracing(t)
	publisher := &capturingPublisher{}

	ctx, span := otel.Tracer("test").Start(context.Background(), "Service.Join")
	defer span.End()

	if _, err := NewMyServiceServer(publisher, true, nil, "mygame").Join(ctx, &pb.JoinRequest{PlayerId: "player-1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}

	metadata := publisher.published.GetMetadata()
	if metadata["PlayerId"] != "player-1" {
		t.Errorf("metadata PlayerId = %q, want player-1", metadata["PlayerId"])
	}
	if want := span.SpanContext().TraceID().String(); !strings.Contains(metadata["traceparent"], want) {
		t.Errorf("metadata traceparent = %q, want the request trace %s", metadata["traceparent"], want)
	}
}

func TestJoinWithPublishingDisabledLogsNoBody(t *testing.T) {
	useTracing(t)

	var logs bytes.Buffer
	ctx := observability.ContextWithLogger(context.Background(), slog.New(slog.NewJSONHandler(&logs, nil)))

	if _, err := NewMyServiceServer(&capturingPublisher{}, false, nil, "mygame").Join(ctx, &pb.JoinRequest{PlayerId: "player-1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}

	out := logs.String()
	if strings.Contains(out, "eventType") || strings.Contains(out, "timestamp\":\"20") {
		t.Errorf("the message body leaked into the log: %s", out)
	}
	if !strings.Contains(out, `"messaging.destination.name":"PlayerJoined"`) || !strings.Contains(out, `"ags.user.id":"player-1"`) {
		t.Errorf("log line lacks the topic or player: %s", out)
	}
}
