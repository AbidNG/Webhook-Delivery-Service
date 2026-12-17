package crypto

import (
	"strings"
	"testing"
)

func TestNewID(t *testing.T) {
	a := NewID("evt")
	b := NewID("evt")
	if !strings.HasPrefix(a, "evt_") {
		t.Fatalf("expected prefix evt_, got %s", a)
	}
	if a == b {
		t.Fatalf("expected unique IDs, got identical %s", a)
	}
}

func TestAPIKeyAndSecret(t *testing.T) {
	raw, hash, prefix, err := GenerateAPIKey()
	if err != nil {
		t.Fatalf("GenerateAPIKey failed: %v", err)
	}
	if !strings.HasPrefix(raw, "wh_live_") {
		t.Fatalf("expected wh_live_ prefix, got %s", raw)
	}
	if hash != HashAPIKey(raw) {
		t.Fatalf("hash mismatch")
	}
	if prefix != raw[:16] {
		t.Fatalf("unexpected prefix %s", prefix)
	}

	sec, err := GenerateWebhookSecret()
	if err != nil {
		t.Fatalf("GenerateWebhookSecret failed: %v", err)
	}
	if !strings.HasPrefix(sec, "whsec_") {
		t.Fatalf("expected whsec_ prefix, got %s", sec)
	}
}
