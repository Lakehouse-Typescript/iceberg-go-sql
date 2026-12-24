package icebergsql

import (
	"io"
	"testing"
)

func closeTestResource(t testing.TB, closer io.Closer) {
	t.Helper()
	if err := closer.Close(); err != nil {
		t.Error(err)
	}
}

func testType[T any](t testing.TB, value any) T {
	t.Helper()
	typed, ok := value.(T)
	if !ok {
		var expected T
		t.Fatalf("expected %T, got %T", expected, value)
	}
	return typed
}
