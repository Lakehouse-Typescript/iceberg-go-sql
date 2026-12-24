package icebergsql

import (
	"context"
	"errors"
	"strconv"

	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

var procedureSignatures = map[string]struct {
	names    []string
	required int
}{
	"register_table":                {[]string{"table", "metadata_file"}, 2},
	"upgrade_table":                 {[]string{"table", "format_version"}, 2},
	"ancestors_of":                  {[]string{"table", "snapshot_id"}, 1},
	"rollback_to_snapshot":          {[]string{"table", "snapshot_id"}, 2},
	"rollback_to_timestamp":         {[]string{"table", "timestamp"}, 2},
	"set_current_snapshot":          {[]string{"table", "snapshot_id", "ref"}, 1},
	"cherrypick_snapshot":           {[]string{"table", "snapshot_id"}, 2},
	"publish_changes":               {[]string{"table", "wap_id"}, 2},
	"fast_forward":                  {[]string{"table", "branch", "to"}, 3},
	"rewrite_manifests":             {[]string{"table", "use_caching", "spec_id", "sort_by"}, 1},
	"rewrite_data_files":            {[]string{"table", "strategy", "sort_order", "options", "where", "branch"}, 1},
	"rewrite_position_delete_files": {[]string{"table", "options", "where"}, 1},
	"expire_snapshots":              {[]string{"table", "older_than", "retain_last", "max_concurrent_deletes", "stream_results", "snapshot_ids", "clean_expired_metadata"}, 1},
	"remove_orphan_files":           {[]string{"table", "older_than", "location", "dry_run", "max_concurrent_deletes", "file_list_view", "equal_schemes", "equal_authorities", "prefix_mismatch_mode", "prefix_listing", "stream_results"}, 1},
}

func procedureString(args map[string]any, name string) (string, error) {
	s, ok := args[name].(string)
	if !ok || s == "" {
		return "", failure(InvalidArgument, "argument %s must be a nonempty string", name)
	}
	return s, nil
}

func procedureLong(args map[string]any, name string) (int64, error) {
	v, err := castAs[int64](args[name], Type{Kind: LongKind})
	if err != nil {
		return 0, failure(InvalidArgument, "argument %s must be a long", name)
	}
	return v, nil
}

func procedureResult(names []string, kinds []Kind, row Row) *Result {
	cols := make([]Column, len(names))
	for i := range names {
		cols[i] = Column{Name: names[i], Type: Type{Kind: kinds[i]}, Nullable: true}
	}
	return &Result{Columns: cols, Rows: []Row{row}}
}

// CallProcedure runs supported Iceberg system procedures through iceberg-go.
func (c *IcebergCatalog) CallProcedure(ctx context.Context, call ProcedureCall) (*Result, error) {
	if c == nil || c.catalog == nil {
		return nil, failure(InvalidArgument, "Iceberg catalog is required")
	}
	signature, ok := procedureSignatures[call.Name]
	if !ok {
		return nil, failure(Unsupported, "procedure %s is unsupported", call.Name)
	}
	args, err := procedureArguments(call, signature.names, signature.required)
	if err != nil {
		return nil, err
	}
	tableName, err := procedureString(args, "table")
	if err != nil {
		return nil, err
	}
	ident, err := parseTableIdentifier(tableName)
	if err != nil {
		return nil, err
	}
	if len(ident) > 1 && equalName(ident[0], call.Catalog) {
		ident = ident[1:]
	}
	if len(ident) == 1 {
		ident = append(append([]string(nil), call.DefaultNamespace...), ident...)
	}
	if call.Name == "register_table" {
		location, err := procedureString(args, "metadata_file")
		if err != nil {
			return nil, err
		}
		register, ok := icebergCapability[icebergcatalog.RegisterableCatalog](c.catalog)
		if !ok {
			return nil, failure(Unsupported, "catalog does not support table registration")
		}
		registered, err := register.RegisterTable(ctx, icebergtable.Identifier(ident), location)
		if err != nil {
			return nil, catalogError(err)
		}
		var snapshot, records, files any
		if snap := registered.Metadata().CurrentSnapshot(); snap != nil {
			snapshot = snap.SnapshotID
			if snap.Summary != nil {
				count := func(key string) any {
					n, err := strconv.ParseInt(snap.Summary.Properties[key], 10, 64)
					if err != nil || n < 0 {
						return nil
					}
					return n
				}
				records, files = count("total-records"), count("total-data-files")
			}
		}
		return procedureResult([]string{"current_snapshot_id", "total_records_count", "total_data_files_count"}, []Kind{LongKind, LongKind, LongKind}, Row{snapshot, records, files}), nil
	}
	t, err := c.catalog.LoadTable(ctx, icebergtable.Identifier(ident))
	if err != nil {
		return nil, catalogError(err)
	}
	switch call.Name {
	case "rewrite_data_files":
		return rewriteDataFiles(ctx, t, args)
	case "rewrite_position_delete_files":
		return rewritePositionDeleteFiles(ctx, t, args)
	case "expire_snapshots":
		return c.expireSnapshots(ctx, t, args)
	case "remove_orphan_files":
		return removeOrphanFiles(ctx, t, args)
	}
	var previous any
	if snap := t.Metadata().CurrentSnapshot(); snap != nil {
		previous = snap.SnapshotID
	}
	tx := t.NewTransaction()
	var resultNames []string
	switch call.Name {
	case "ancestors_of":
		if loader, ok := icebergCapability[icebergtable.FullSnapshotHistoryLoader](c.catalog); ok {
			t, err = loader.LoadTableWithFullSnapshotHistory(ctx, t.Identifier())
			if err != nil {
				return nil, err
			}
		}
		snap := t.Metadata().CurrentSnapshot()
		if args["snapshot_id"] != nil {
			id, err := procedureLong(args, "snapshot_id")
			if err != nil {
				return nil, err
			}
			snap = t.Metadata().SnapshotByID(id)
			if snap == nil {
				return nil, failure(NotFound, "snapshot %d not found", id)
			}
		}
		result := &Result{Columns: []Column{{Name: "snapshot_id", Type: Type{Kind: LongKind}}, {Name: "timestamp", Type: Type{Kind: LongKind}}}}
		seen := make(map[int64]bool)
		for snap != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if seen[snap.SnapshotID] {
				return nil, failure(InvalidOperation, "snapshot ancestry contains a cycle")
			}
			seen[snap.SnapshotID] = true
			result.Rows = append(result.Rows, Row{snap.SnapshotID, snap.TimestampMs})
			if snap.ParentSnapshotID == nil {
				break
			}
			snap = t.Metadata().SnapshotByID(*snap.ParentSnapshotID)
		}
		return result, nil
	case "upgrade_table":
		r, err := asRat(args["format_version"])
		if err != nil || !r.IsInt() || !r.Num().IsInt64() {
			return nil, failure(InvalidArgument, "format_version must be an integer")
		}
		version := r.Num().Int64()
		if version != 2 && version != 3 {
			return nil, failure(InvalidArgument, "format_version must be 2 or 3")
		}
		old := int64(t.Metadata().FormatVersion())
		if err := tx.UpgradeFormatVersion(int(version)); err != nil {
			return nil, err
		}
		if _, err := tx.Commit(ctx); err != nil {
			if errors.Is(err, icebergtable.ErrCommitFailed) {
				return nil, &Error{Code: Conflict, Message: "table changed during upgrade", Cause: err}
			}
			return nil, err
		}
		return procedureResult([]string{"previous_format_version", "current_format_version"}, []Kind{LongKind, LongKind}, Row{old, version}), nil
	case "rollback_to_snapshot", "rollback_to_timestamp", "set_current_snapshot":
		resultNames = []string{"previous_snapshot_id", "current_snapshot_id"}
		switch call.Name {
		case "rollback_to_snapshot":
			var id int64
			id, err = procedureLong(args, "snapshot_id")
			if err == nil {
				err = tx.RollbackToSnapshot(id)
			}
		case "rollback_to_timestamp":
			if args["timestamp"] == nil {
				err = failure(InvalidArgument, "timestamp is required")
			} else {
				var value TimestampTZ
				value, err = castAs[TimestampTZ](args["timestamp"], Type{Kind: TimestampTZKind})
				if err == nil {
					err = tx.RollbackToTime(floorDiv(int64(value), 1000))
				}
			}
		case "set_current_snapshot":
			if (args["snapshot_id"] == nil) == (args["ref"] == nil) {
				return nil, failure(InvalidArgument, "provide exactly one of snapshot_id and ref")
			}
			var id int64
			if args["ref"] != nil {
				var ref string
				ref, err = procedureString(args, "ref")
				if err == nil {
					snap := t.Metadata().SnapshotByName(ref)
					if snap == nil {
						err = failure(NotFound, "reference %s not found", ref)
					} else {
						id = snap.SnapshotID
					}
				}
			} else {
				id, err = procedureLong(args, "snapshot_id")
			}
			if err == nil {
				err = tx.ReplaceBranch(icebergtable.MainBranch, id)
			}
		}
	case "cherrypick_snapshot", "publish_changes":
		resultNames = []string{"source_snapshot_id", "current_snapshot_id"}
		var id int64
		if call.Name == "cherrypick_snapshot" {
			id, err = procedureLong(args, "snapshot_id")
		} else {
			var wap string
			wap, err = procedureString(args, "wap_id")
			if err == nil {
				for _, snap := range t.Metadata().Snapshots() {
					if snap.Summary != nil && snap.Summary.Properties["wap.id"] == wap {
						if id != 0 {
							return nil, failure(InvalidArgument, "multiple snapshots have WAP ID %s", wap)
						}
						id = snap.SnapshotID
					}
				}
				if id == 0 {
					return nil, failure(NotFound, "WAP ID %s not found", wap)
				}
			}
		}
		if err == nil {
			err = tx.CherryPickSnapshot(ctx, id, nil)
			previous = id
		}
	case "fast_forward":
		branch, e := procedureString(args, "branch")
		if e != nil {
			return nil, e
		}
		to, e := procedureString(args, "to")
		if e != nil {
			return nil, e
		}
		previous = nil
		for name, ref := range t.Metadata().Refs() {
			if name == branch {
				previous = ref.SnapshotID
			}
		}
		tx, err = t.NewTransactionOnBranch(branch)
		if err == nil {
			err = tx.FastForwardBranch(branch, to)
		}
		if err == nil {
			_, err = tx.Commit(ctx)
		}
		if errors.Is(err, icebergtable.ErrCommitFailed) {
			return nil, &Error{Code: Conflict, Message: "table changed during fast-forward", Cause: err}
		}
		if err != nil {
			return nil, err
		}
		var updated any
		fresh, err := c.catalog.LoadTable(ctx, icebergtable.Identifier(ident))
		if err != nil {
			return nil, err
		}
		for name, ref := range fresh.Metadata().Refs() {
			if name == branch {
				updated = ref.SnapshotID
			}
		}
		return procedureResult([]string{"branch_updated", "previous_ref", "updated_ref"}, []Kind{StringKind, LongKind, LongKind}, Row{branch, previous, updated}), nil
	case "rewrite_manifests":
		if args["use_caching"] != nil {
			if _, ok := args["use_caching"].(bool); !ok {
				return nil, failure(InvalidArgument, "use_caching must be boolean")
			}
		}
		opts, e := manifestRewriteOptions(t, args)
		if e != nil {
			return nil, e
		}
		var rewritten *icebergtable.RewriteManifestsResult
		rewritten, err = tx.RewriteManifests(ctx, opts...)
		if err != nil {
			return nil, err
		}
		if !rewritten.IsNoOp() {
			_, err = tx.Commit(ctx)
		}
		if errors.Is(err, icebergtable.ErrCommitFailed) {
			return nil, &Error{Code: Conflict, Message: "table changed during manifest rewrite", Cause: err}
		}
		if err != nil {
			return nil, err
		}
		return procedureResult([]string{"rewritten_manifests_count", "added_manifests_count"}, []Kind{IntKind, IntKind},
			Row{int64(len(rewritten.RewrittenManifests)), int64(len(rewritten.AddedManifests))}), nil
	}
	if err != nil {
		return nil, err
	}
	fresh, err := tx.Commit(ctx)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return nil, &Error{Code: Conflict, Message: "table changed during procedure", Cause: err}
	}
	if err != nil {
		return nil, err
	}
	var current any
	if snap := fresh.Metadata().CurrentSnapshot(); snap != nil {
		current = snap.SnapshotID
	}
	return procedureResult(resultNames, []Kind{LongKind, LongKind}, Row{previous, current}), nil
}
