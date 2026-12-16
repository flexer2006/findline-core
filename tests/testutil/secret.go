package testutil

import (
	"crypto/rand"
	"encoding/base64"
	"testing"
)

const ephemeralSecretBytes = 32

func NewEphemeralSecret(tb testing.TB) string {
	tb.Helper()
	var raw [ephemeralSecretBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		tb.Fatalf("generate ephemeral secret: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw[:])
}
