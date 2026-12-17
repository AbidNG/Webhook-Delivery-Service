package signature

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderSignature  = "X-Webhook-Signature"
	HeaderTimestamp  = "X-Webhook-Timestamp"
	HeaderEventID    = "X-Webhook-Id"
	HeaderDeliveryID = "X-Webhook-Delivery-Id"
	HeaderAttempt    = "X-Webhook-Attempt"
	HeaderEventType  = "X-Webhook-Event-Type"

	DefaultTolerance = 5 * time.Minute
)

var (
	ErrInvalidHeader    = errors.New("invalid webhook signature header")
	ErrTimestampExpired = errors.New("webhook timestamp outside replay tolerance")
	ErrSignatureMismatch = errors.New("webhook signature verification failed")
)

// Sign computes the HMAC-SHA256 signature for a webhook payload at the given timestamp.
// Returns the formatted X-Webhook-Signature header value: "t=<unix>,v1=<hex>".
func Sign(payload []byte, secret string, ts time.Time) (headerValue string, timestampStr string) {
	unixStr := strconv.FormatInt(ts.Unix(), 10)
	sig := computeHMAC(unixStr, payload, secret)
	return fmt.Sprintf("t=%s,v1=%s", unixStr, sig), unixStr
}

func computeHMAC(timestampStr string, payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestampStr))
	mac.Write([]byte("."))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks the X-Webhook-Signature header against payload, secret, and replay tolerance.
func Verify(signatureHeader string, payload []byte, secret string, tolerance time.Duration) error {
	return VerifyAt(signatureHeader, payload, secret, tolerance, time.Now())
}

// VerifyAt validates the signature and timestamp relative to the provided reference time.
func VerifyAt(signatureHeader string, payload []byte, secret string, tolerance time.Duration, now time.Time) error {
	tsStr, v1Sigs, err := parseHeader(signatureHeader)
	if err != nil {
		return err
	}

	tsUnix, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return ErrInvalidHeader
	}

	if tolerance > 0 {
		diff := now.Sub(time.Unix(tsUnix, 0))
		if diff < 0 {
			diff = -diff
		}
		if diff > tolerance {
			return ErrTimestampExpired
		}
	}

	expectedHex := computeHMAC(tsStr, payload, secret)
	expectedBytes, err := hex.DecodeString(expectedHex)
	if err != nil {
		return ErrSignatureMismatch
	}

	for _, candidate := range v1Sigs {
		candBytes, err := hex.DecodeString(candidate)
		if err != nil {
			continue
		}
		if hmac.Equal(expectedBytes, candBytes) {
			return nil
		}
	}

	return ErrSignatureMismatch
}

func parseHeader(header string) (string, []string, error) {
	if strings.TrimSpace(header) == "" {
		return "", nil, ErrInvalidHeader
	}
	var timestamp string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			timestamp = kv[1]
		case "v1":
			sigs = append(sigs, kv[1])
		}
	}
	if timestamp == "" || len(sigs) == 0 {
		return "", nil, ErrInvalidHeader
	}
	return timestamp, sigs, nil
}
