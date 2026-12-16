package testutil

import (
	"testing"

	"go.uber.org/goleak"
)

func VerifyTestMain(m *testing.M, extra ...goleak.Option) { goleak.VerifyTestMain(m, extra...) }
