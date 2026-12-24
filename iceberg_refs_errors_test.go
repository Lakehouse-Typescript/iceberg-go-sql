package icebergsql

import (
	"context"
	"testing"
)

func TestIcebergReferenceValidationErrors(t *testing.T) {
	c, _ := newLocalCatalogTable(t)
	ctx := context.Background()
	name := []string{"db", "events"}
	for _, tc := range []struct {
		change ReferenceChange
		code   ErrorCode
	}{
		{ReferenceChange{Action: "create", Kind: "bad", Name: "x"}, InvalidArgument},
		{ReferenceChange{Action: "create", Kind: "tag"}, InvalidArgument},
		{ReferenceChange{Action: "create", Kind: "tag", Name: "x"}, InvalidOperation},
		{ReferenceChange{Action: "drop", Kind: "tag", Name: "x"}, NotFound},
		{ReferenceChange{Action: "bad", Kind: "tag", Name: "x"}, InvalidArgument},
	} {
		if err := c.AlterReference(ctx, name, tc.change); !IsCode(err, tc.code) {
			t.Errorf("%#v: %v", tc.change, err)
		}
	}
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO events VALUES (1, 'one')"); err != nil {
		t.Fatal(err)
	}
	if err := c.AlterReference(ctx, name, ReferenceChange{Action: "create", Kind: "tag", Name: "release"}); err != nil {
		t.Fatal(err)
	}
	negative := int64(-1)
	missing := int64(999)
	for _, tc := range []struct {
		change ReferenceChange
		code   ErrorCode
	}{
		{ReferenceChange{Action: "create", Kind: "tag", Name: "release"}, AlreadyExists},
		{ReferenceChange{Action: "replace", Kind: "branch", Name: "release"}, InvalidArgument},
		{ReferenceChange{Action: "drop", Kind: "branch", Name: "main"}, InvalidOperation},
		{ReferenceChange{Action: "create", Kind: "tag", Name: "missing", SnapshotID: &missing}, NotFound},
		{ReferenceChange{Action: "create", Kind: "tag", Name: "negative", MaxRefAgeMillis: &negative}, InvalidArgument},
		{ReferenceChange{Action: "create", Kind: "tag", Name: "retained", MaxSnapshotAgeMillis: &missing}, InvalidArgument},
	} {
		if err := c.AlterReference(ctx, name, tc.change); !IsCode(err, tc.code) {
			t.Errorf("%#v: %v", tc.change, err)
		}
	}
	for _, change := range []ReferenceChange{
		{Action: "create", Kind: "tag", Name: "release", IfExists: true},
		{Action: "drop", Kind: "tag", Name: "missing", IfExists: true},
	} {
		if err := c.AlterReference(ctx, name, change); err != nil {
			t.Errorf("%#v: %v", change, err)
		}
	}
}
