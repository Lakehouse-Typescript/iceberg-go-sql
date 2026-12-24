package icebergsql

import (
	"context"
	"testing"
)

func TestProcedureArgumentsAndIdentifiers(t *testing.T) {
	names := []string{"table", "id", "ref"}
	for _, args := range [][]ProcedureArgument{
		{}, {{Value: "t"}},
		{{Name: "missing", Value: "t"}},
		{{Name: "table", Value: "t"}, {Name: "TABLE", Value: "u"}},
		{{Name: "table", Value: "t"}, {Value: int64(1)}},
		{{Value: "t"}, {Value: 1}, {Value: 2}, {Value: 3}},
	} {
		if _, err := procedureArguments(ProcedureCall{Name: "sample", Arguments: args}, names, 2); !IsCode(err, InvalidArgument) {
			t.Errorf("%#v: %v", args, err)
		}
	}
	args, err := procedureArguments(ProcedureCall{Arguments: []ProcedureArgument{{Value: "t"}, {Name: "ID", Value: int64(2)}}}, names, 2)
	if err != nil || args["table"] != "t" || args["id"] != int64(2) {
		t.Fatalf("arguments: %v, %v", args, err)
	}
	if _, err := procedureString(map[string]any{"table": ""}, "table"); !IsCode(err, InvalidArgument) {
		t.Fatal(err)
	}
	if _, err := procedureLong(map[string]any{"id": "bad"}, "id"); !IsCode(err, InvalidArgument) {
		t.Fatal(err)
	}
	for _, name := range []string{"", "a.", "a b", "'unterminated"} {
		if _, err := parseTableIdentifier(name); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
}

func TestIcebergProcedureValidation(t *testing.T) {
	c, _ := newLocalCatalogTable(t)
	ctx := context.Background()
	call := func(name string, args ...ProcedureArgument) error {
		_, err := c.CallProcedure(ctx, ProcedureCall{Name: name, Catalog: "local", DefaultNamespace: []string{"db"}, Arguments: args})
		return err
	}
	table := ProcedureArgument{Name: "table", Value: "local.db.events"}
	for _, tc := range []struct {
		name string
		args []ProcedureArgument
		code ErrorCode
	}{
		{"unknown", nil, Unsupported},
		{"ancestors_of", []ProcedureArgument{{Value: 1}}, InvalidArgument},
		{"ancestors_of", []ProcedureArgument{table, {Name: "snapshot_id", Value: "bad"}}, InvalidArgument},
		{"ancestors_of", []ProcedureArgument{table, {Name: "snapshot_id", Value: int64(99)}}, NotFound},
		{"upgrade_table", []ProcedureArgument{table, {Name: "format_version", Value: "bad"}}, InvalidArgument},
		{"upgrade_table", []ProcedureArgument{table, {Name: "format_version", Value: int64(9)}}, InvalidArgument},
		{"set_current_snapshot", []ProcedureArgument{table}, InvalidArgument},
		{"set_current_snapshot", []ProcedureArgument{table, {Name: "ref", Value: "missing"}}, NotFound},
		{"set_current_snapshot", []ProcedureArgument{table, {Name: "ref", Value: "missing"}, {Name: "snapshot_id", Value: int64(1)}}, InvalidArgument},
		{"rollback_to_timestamp", []ProcedureArgument{table, {Name: "timestamp", Value: "bad"}}, InvalidCast},
		{"rollback_to_snapshot", []ProcedureArgument{table, {Name: "snapshot_id", Value: "bad"}}, InvalidArgument},
		{"cherrypick_snapshot", []ProcedureArgument{table, {Name: "snapshot_id", Value: "bad"}}, InvalidArgument},
		{"publish_changes", []ProcedureArgument{table, {Name: "wap_id", Value: "missing"}}, NotFound},
		{"fast_forward", []ProcedureArgument{table, {Name: "branch", Value: 1}, {Name: "to", Value: "main"}}, InvalidArgument},
		{"fast_forward", []ProcedureArgument{table, {Name: "branch", Value: "main"}, {Name: "to", Value: 1}}, InvalidArgument},
		{"rewrite_manifests", []ProcedureArgument{table, {Name: "sort_by", Value: "id"}}, InvalidArgument},
		{"rewrite_manifests", []ProcedureArgument{table, {Name: "use_caching", Value: 1}}, InvalidArgument},
		{"rewrite_manifests", []ProcedureArgument{table, {Name: "spec_id", Value: -1}}, InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := call(tc.name, tc.args...); !IsCode(err, tc.code) {
				t.Errorf("got %v, want %s", err, tc.code)
			}
		})
	}
	if _, err := (*IcebergCatalog)(nil).CallProcedure(ctx, ProcedureCall{}); !IsCode(err, InvalidArgument) {
		t.Fatal(err)
	}
}
