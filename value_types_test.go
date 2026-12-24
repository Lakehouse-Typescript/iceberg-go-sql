package icebergsql

import (
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestCheckedValues(t *testing.T) {
	if value, err := valueAs[int64](int64(7)); err != nil || value != 7 {
		t.Fatalf("value %v, error %v", value, err)
	}
	if _, err := valueAs[int64]("7"); !IsCode(err, InvalidArgument) {
		t.Fatalf("unexpected type: %v", err)
	}
	if value, err := castAs[int64]("7", Type{Kind: LongKind}); err != nil || value != 7 {
		t.Fatalf("cast %v, error %v", value, err)
	}
	if _, err := castAs[int64](nil, Type{Kind: LongKind}); !IsCode(err, InvalidArgument) {
		t.Fatalf("null cast: %v", err)
	}
	if _, err := castAs[int64]("bad", Type{Kind: LongKind}); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid cast: %v", err)
	}

	builder := array.NewBooleanBuilder(memory.DefaultAllocator)
	defer builder.Release()
	if err := appendArrow(builder, int64(1), Type{Kind: LongKind}); !IsCode(err, InvalidArgument) {
		t.Fatalf("mismatched builder: %v", err)
	}
	if builder.Len() != 0 {
		t.Fatalf("builder contains %d values", builder.Len())
	}
	if err := appendArrow(builder, true, Type{Kind: BooleanKind}); err != nil {
		t.Fatal(err)
	}
}

func TestCloseWithError(t *testing.T) {
	readErr, closeErr := errors.New("read failed"), errors.New("close failed")
	for _, prior := range []error{nil, readErr} {
		result, err := "value", prior
		closeWithError(&failingRows{closeErr: closeErr}, &result, &err)
		if prior == nil {
			if result != "" || !errors.Is(err, closeErr) {
				t.Fatalf("result %q, error %v", result, err)
			}
		} else if result != "value" || !errors.Is(err, prior) {
			t.Fatalf("result %q, error %v", result, err)
		}
	}
}
