package crypto

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/google/uuid"
)

// NewID generates a prefixed unique identifier using UUIDv7 (time-ordered) with fallback to v4.
func NewID(prefix string) string {
	u, err := uuid.NewV7()
	if err != nil {
		u = uuid.New()
	}
	return fmt.Sprintf("%s_%s", prefix, u.String())
}

// GenerateAPIKey creates a new random API key ("wh_live_..."), its SHA-256 hash, and its display prefix.
func GenerateAPIKey() (rawKey string, hash string, prefix string, err error) {
	b := make([]byte, 24)
	if _, err = rand.Read(b); err != nil {
		return "", "", "", err
	}
	rawKey = "wh_live_" + hex.EncodeToString(b)
	hash = HashAPIKey(rawKey)
	prefix = rawKey[:16]
	return rawKey, hash, prefix, nil
}

// HashAPIKey returns the hex-encoded SHA-256 digest of a raw API key.
func HashAPIKey(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}

// GenerateWebhookSecret creates a random HMAC signing secret ("whsec_...").
func GenerateWebhookSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "whsec_" + hex.EncodeToString(b), nil
}
