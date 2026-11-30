// Copyright (c) 2023-2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package observability

import (
	"net/url"
	"testing"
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
