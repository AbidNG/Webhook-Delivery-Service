package signature_test

import (
	"errors"
	"testing"
	"time"

	"github.com/apple/webhook-delivery-service/pkg/signature"
)

func TestSignAndVerify(t *testing.T) {
	payload := []byte(`{"order_id":"ord_123","amount":9900}`)
	secret := "whsec_super_secret_key"
	now := time.Unix(1700000000, 0)

	header, ts := signature.Sign(payload, secret, now)
	if ts != "1700000000" {
		t.Fatalf("expected timestamp 1700000000, got %s", ts)
	}

	if err := signature.VerifyAt(header, payload, secret, 5*time.Minute, now.Add(30*time.Second)); err != nil {
		t.Fatalf("expected valid signature, got error: %v", err)
	}
}

func TestVerifyFailures(t *testing.T) {
	payload := []byte(`{"event":"payment.success"}`)
	secret := "whsec_test"
	now := time.Unix(1700000000, 0)
	header, _ := signature.Sign(payload, secret, now)

	t.Run("tampered payload", func(t *testing.T) {
		err := signature.VerifyAt(header, []byte(`{"event":"payment.failed"}`), secret, 5*time.Minute, now)
		if !errors.Is(err, signature.ErrSignatureMismatch) {
			t.Fatalf("expected ErrSignatureMismatch, got %v", err)
		}
	})

	t.Run("wrong secret", func(t *testing.T) {
		err := signature.VerifyAt(header, payload, "whsec_wrong", 5*time.Minute, now)
		if !errors.Is(err, signature.ErrSignatureMismatch) {
			t.Fatalf("expected ErrSignatureMismatch, got %v", err)
		}
	})

	t.Run("expired timestamp replay protection", func(t *testing.T) {
		err := signature.VerifyAt(header, payload, secret, 5*time.Minute, now.Add(6*time.Minute))
		if !errors.Is(err, signature.ErrTimestampExpired) {
			t.Fatalf("expected ErrTimestampExpired, got %v", err)
		}
	})

	t.Run("future clock skew outside tolerance", func(t *testing.T) {
		err := signature.VerifyAt(header, payload, secret, 5*time.Minute, now.Add(-6*time.Minute))
		if !errors.Is(err, signature.ErrTimestampExpired) {
			t.Fatalf("expected ErrTimestampExpired, got %v", err)
		}
	})

	t.Run("malformed header", func(t *testing.T) {
		err := signature.VerifyAt("bad-header", payload, secret, 5*time.Minute, now)
		if !errors.Is(err, signature.ErrInvalidHeader) {
			t.Fatalf("expected ErrInvalidHeader, got %v", err)
		}
	})
}
