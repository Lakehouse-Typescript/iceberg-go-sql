package icebergsql

import (
	"context"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
	"github.com/apache/iceberg-go/table/maintenance"
)

func stringOptions(value any, name string) (map[string]string, error) {
	out := make(map[string]string)
	if value == nil {
		return out, nil
	}
	m, ok := value.(MapValue)
	if !ok {
		return nil, failure(InvalidArgument, "%s must be a string map", name)
	}
	for _, entry := range m {
		key, ok := entry.Key.(string)
		if !ok {
			return nil, failure(InvalidArgument, "%s keys must be strings", name)
		}
		value, ok := entry.Value.(string)
		if !ok {
			return nil, failure(InvalidArgument, "%s values must be strings", name)
		}
		if _, exists := out[key]; exists {
			return nil, failure(InvalidArgument, "duplicate %s key %s", name, key)
		}
		out[key] = value
	}
	return out, nil
}

func compactionConfig(t *icebergtable.Table, options map[string]string) (compaction.Config, error) {
	cfg := compaction.DefaultConfig()
	target := t.Properties().GetInt64(icebergtable.WriteTargetFileSizeBytesKey, cfg.TargetFileSizeBytes)
	if value, ok := options["target-file-size-bytes"]; ok {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return cfg, failure(InvalidArgument, "invalid target-file-size-bytes")
		}
		target = n
	}
	if target <= 0 || target > math.MaxInt64/2 {
		return cfg, failure(InvalidArgument, "invalid target file size")
	}
	cfg.TargetFileSizeBytes = target
	cfg.MinFileSizeBytes = target/4*3 + target%4*3/4
	cfg.MaxFileSizeBytes = target/5*9 + target%5*9/5
	for key, value := range options {
		switch key {
		case "target-file-size-bytes":
		case "min-file-size-bytes", "max-file-size-bytes", "max-file-group-size-bytes":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 0 {
				return cfg, failure(InvalidArgument, "invalid %s", key)
			}
			switch key {
			case "min-file-size-bytes":
				cfg.MinFileSizeBytes = n
			case "max-file-size-bytes":
				cfg.MaxFileSizeBytes = n
			default:
				cfg.MaxGroupSizeBytes = n
			}
		case "min-input-files":
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n == 0 {
				return cfg, failure(InvalidArgument, "invalid min-input-files")
			}
			cfg.MinInputFiles = uint(n)
		case "rewrite-all":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return cfg, failure(InvalidArgument, "invalid rewrite-all")
			}
			cfg.RewriteAll = b
		default:
			return cfg, failure(Unsupported, "rewrite option %s is unsupported", key)
		}
	}
	if err := cfg.Validate(); err != nil {
		return cfg, failure(InvalidArgument, "%v", err)
	}
	return cfg, nil
}

func maintenanceFilter(ctx context.Context, where string, columns []Column) (iceberg.BooleanExpression, error) {
	stmt, err := parse("SELECT 1 WHERE " + where)
	if err != nil {
		return nil, err
	}
	q, ok := stmt.(*query)
	if !ok || len(q.ctes) != 0 || len(q.order) != 0 || q.limit != nil || q.offset != nil {
		return nil, failure(InvalidArgument, "where must be a predicate")
	}
	sel, ok := q.body.(*selectCore)
	if !ok || sel.where == nil || sel.from != nil || len(sel.group) != 0 || sel.having != nil {
		return nil, failure(InvalidArgument, "where must be a predicate")
	}
	fields := fieldsOf(columns, nil)
	p := &planner{ctx: ctx}
	bound, err := p.bind(sel.where, bindContext{scope: &scope{fields: fields}})
	if err != nil {
		return nil, err
	}
	if err := requireBoolean(bound.typ); err != nil {
		return nil, err
	}
	var supported func(*expression) bool
	supported = func(x *expression) bool {
		if x.kind == "binary" && (x.name == "AND" || x.name == "OR") {
			return supported(x.args[0]) && supported(x.args[1])
		}
		if x.kind == "between" && x.name == "BETWEEN" {
			return supported(&expression{kind: "binary", name: ">=", args: []*expression{x.args[0], x.args[1]}}) &&
				supported(&expression{kind: "binary", name: "<=", args: []*expression{x.args[0], x.args[2]}})
		}
		if x.kind == "in" && x.name == "IN" && x.query == nil {
			for _, value := range x.args[1:] {
				if !supported(&expression{kind: "binary", name: "=", args: []*expression{x.args[0], value}}) {
					return false
				}
			}
		}
		pred := scanPredicate(x, fields, nil)
		return pred != nil && icebergFilter(pred, columns) != nil
	}
	if !supported(sel.where) {
		return nil, failure(Unsupported, "where requires comparisons that can be evaluated by Iceberg")
	}
	return icebergFilter(scanPredicate(sel.where, fields, nil), columns), nil
}

func maintenanceSortOrder(t *icebergtable.Table, order string) (icebergtable.SortOrder, error) {
	stmt, err := parse("SELECT 1 ORDER BY " + order)
	if err != nil {
		return icebergtable.SortOrder{}, err
	}
	q, ok := stmt.(*query)
	if !ok || len(q.order) == 0 || q.limit != nil || q.offset != nil {
		return icebergtable.SortOrder{}, failure(InvalidArgument, "sort_order must contain column names")
	}
	fields := make([]icebergtable.SortField, len(q.order))
	for i, item := range q.order {
		if item.expr.kind != "column" {
			return icebergtable.SortOrder{}, failure(Unsupported, "sort_order requires column names")
		}
		name := strings.Join(item.expr.path, ".")
		field, ok := t.Schema().FindFieldByNameCaseInsensitive(name)
		if !ok {
			return icebergtable.SortOrder{}, failure(UnknownColumn, "sort column %s not found", name)
		}
		direction, nulls := icebergtable.SortASC, icebergtable.NullsFirst
		if item.desc {
			direction, nulls = icebergtable.SortDESC, icebergtable.NullsLast
		}
		if item.nullsFirst != nil {
			if *item.nullsFirst {
				nulls = icebergtable.NullsFirst
			} else {
				nulls = icebergtable.NullsLast
			}
		}
		fields[i] = icebergtable.SortField{SourceIDs: []int{field.ID}, Transform: iceberg.IdentityTransform{}, Direction: direction, NullOrder: nulls}
	}
	sortOrder, err := icebergtable.NewSortOrder(1, fields)
	if err == nil {
		err = sortOrder.CheckCompatibility(t.Schema())
	}
	return sortOrder, err
}

func rewriteDataFiles(ctx context.Context, t *icebergtable.Table, args map[string]any) (*Result, error) {
	strategy := "binpack"
	if args["sort_order"] != nil {
		strategy = "sort"
	}
	if args["strategy"] != nil {
		value, err := procedureString(args, "strategy")
		if err != nil {
			return nil, err
		}
		strategy = strings.ToLower(value)
	}
	if strategy != "binpack" && strategy != "sort" {
		return nil, failure(Unsupported, "rewrite strategy %s is unsupported", strategy)
	}
	if strategy == "binpack" && args["sort_order"] != nil {
		return nil, failure(InvalidArgument, "binpack strategy cannot use sort_order")
	}
	options, err := stringOptions(args["options"], "options")
	if err != nil {
		return nil, err
	}
	cfg, err := compactionConfig(t, options)
	if err != nil {
		return nil, err
	}
	branch := icebergtable.MainBranch
	if args["branch"] != nil {
		branch, err = procedureString(args, "branch")
		if err != nil {
			return nil, err
		}
	}
	tx, err := t.NewTransactionOnBranch(branch)
	if err != nil {
		return nil, err
	}
	if err := tx.AssertRefSnapshotID(branch); err != nil {
		return nil, err
	}
	if err := tx.AssertDefaultShape(); err != nil {
		return nil, err
	}
	var opts []icebergtable.ScanOption
	if args["where"] != nil {
		where, err := procedureString(args, "where")
		if err != nil {
			return nil, err
		}
		cols, err := icebergColumns(t.Schema())
		if err != nil {
			return nil, err
		}
		filter, err := maintenanceFilter(ctx, where, cols)
		if err != nil {
			return nil, err
		}
		opts = append(opts, icebergtable.WithRowFilter(filter))
	}
	scan := t.Scan(opts...)
	if branch != icebergtable.MainBranch {
		ref, err := scan.UseRef(branch)
		closeErr := scan.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeOnError(ref, closeErr)
		}
		scan = ref
	}
	tasks, err := scan.PlanFiles(ctx)
	closeErr := scan.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	plan, err := cfg.PlanCompaction(tasks)
	if err != nil {
		return nil, err
	}
	groups := make([]icebergtable.CompactionTaskGroup, len(plan.Groups))
	for i, group := range plan.Groups {
		groups[i] = icebergtable.CompactionTaskGroup{
			PartitionKey: group.PartitionKey, Tasks: group.Tasks, TotalSizeBytes: group.TotalSizeBytes,
		}
	}
	groupOpts := []icebergtable.CompactionGroupOption{icebergtable.WithCompactionTargetFileSize(cfg.TargetFileSizeBytes)}
	if strategy == "sort" {
		order := t.SortOrder()
		if args["sort_order"] != nil {
			text, err := procedureString(args, "sort_order")
			if err != nil {
				return nil, err
			}
			order, err = maintenanceSortOrder(t, text)
			if err != nil {
				return nil, err
			}
		}
		if order.IsUnsorted() {
			return nil, failure(InvalidArgument, "sort strategy requires a sort order")
		}
		groupOpts = append(groupOpts, icebergtable.WithCompactionSortOrder(order))
	}
	result, err := tx.RewriteDataFiles(ctx, groups, icebergtable.RewriteDataFilesOptions{GroupOptions: groupOpts})
	if err != nil {
		return nil, err
	}
	if result.RewrittenGroups > 0 {
		if _, err = tx.Commit(ctx); errors.Is(err, icebergtable.ErrCommitFailed) {
			return nil, &Error{Code: Conflict, Message: "table changed during data rewrite", Cause: err}
		} else if err != nil {
			return nil, err
		}
	}
	return procedureResult(
		[]string{"rewritten_data_files_count", "added_data_files_count", "rewritten_bytes_count", "failed_data_files_count", "removed_delete_files_count"},
		[]Kind{IntKind, IntKind, LongKind, IntKind, IntKind},
		Row{int64(result.RemovedDataFiles), int64(result.AddedDataFiles), result.BytesBefore, int64(0),
			int64(result.RemovedPositionDeleteFiles + result.RemovedEqualityDeleteFiles + result.RemovedDeletionVectorFiles)},
	), nil
}

func rewritePositionDeleteFiles(ctx context.Context, t *icebergtable.Table, args map[string]any) (*Result, error) {
	if args["where"] != nil {
		return nil, failure(Unsupported, "position delete rewrite filters are unsupported")
	}
	options, err := stringOptions(args["options"], "options")
	if err != nil {
		return nil, err
	}
	opts := icebergtable.PositionDeleteRewriteOptions{MinInputFiles: 5}
	rewriteAll := false
	for key, value := range options {
		switch key {
		case "min-input-files":
			n, err := strconv.ParseInt(value, 10, 32)
			if err != nil || n < 1 {
				return nil, failure(InvalidArgument, "invalid min-input-files")
			}
			opts.MinInputFiles = int(n)
		case "max-file-group-size-bytes":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 1 {
				return nil, failure(InvalidArgument, "invalid max-file-group-size-bytes")
			}
			opts.MaxInputBytes = n
		case "rewrite-all":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return nil, failure(InvalidArgument, "invalid rewrite-all")
			}
			rewriteAll = b
		default:
			return nil, failure(Unsupported, "position delete rewrite option %s is unsupported", key)
		}
	}
	if rewriteAll {
		opts.MinInputFiles = 1
	}
	tx := t.NewTransaction()
	result, err := tx.RewritePositionDeleteFiles(ctx, opts)
	if err != nil {
		return nil, err
	}
	if result.RemovedDeleteFiles > 0 {
		if _, err = tx.Commit(ctx); errors.Is(err, icebergtable.ErrCommitFailed) {
			return nil, &Error{Code: Conflict, Message: "table changed during position delete rewrite", Cause: err}
		} else if err != nil {
			return nil, err
		}
	}
	return procedureResult(
		[]string{"rewritten_delete_files_count", "added_delete_files_count", "rewritten_bytes_count", "added_bytes_count"},
		[]Kind{IntKind, IntKind, LongKind, LongKind},
		Row{int64(result.RemovedDeleteFiles), int64(result.AddedDeleteFiles), result.BytesBefore, result.BytesAfter},
	), nil
}

func removeOrphanFiles(ctx context.Context, t *icebergtable.Table, args map[string]any) (*Result, error) {
	for _, key := range []string{"file_list_view", "prefix_listing"} {
		if args[key] != nil && (key != "prefix_listing" || args[key] != false) {
			return nil, failure(Unsupported, "%s is unsupported", key)
		}
	}
	opts := []maintenance.OrphanCleanupOption{maintenance.WithCleanupLocation(t.Location())}
	if args["older_than"] != nil {
		v, err := castAs[TimestampTZ](args["older_than"], Type{Kind: TimestampTZKind})
		if err != nil {
			return nil, err
		}
		cutoff := time.UnixMicro(int64(v))
		age := time.Since(cutoff)
		if age < 0 {
			return nil, failure(InvalidArgument, "older_than must be in the past")
		}
		opts = append(opts, maintenance.WithCleanupFilesOlderThan(age))
	}
	if args["location"] != nil {
		location, err := procedureString(args, "location")
		if err != nil {
			return nil, err
		}
		opts = append(opts, maintenance.WithCleanupLocation(location))
	}
	if args["dry_run"] != nil {
		dry, ok := args["dry_run"].(bool)
		if !ok {
			return nil, failure(InvalidArgument, "dry_run must be boolean")
		}
		opts = append(opts, maintenance.WithCleanupDryRun(dry))
	}
	if args["max_concurrent_deletes"] != nil {
		n, err := procedureLong(args, "max_concurrent_deletes")
		if err != nil || n < 1 || n > math.MaxInt32 {
			return nil, failure(InvalidArgument, "max_concurrent_deletes must be positive")
		}
		opts = append(opts, maintenance.WithCleanupMaxConcurrency(int(n)))
	}
	for _, key := range []string{"equal_schemes", "equal_authorities"} {
		if args[key] == nil {
			continue
		}
		m, err := stringOptions(args[key], key)
		if err != nil {
			return nil, err
		}
		equivalences := make(map[string]string)
		for from, to := range m {
			for _, item := range strings.Split(from, ",") {
				equivalences[strings.TrimSpace(item)] = to
			}
		}
		if key == "equal_schemes" {
			opts = append(opts, maintenance.WithEqualSchemes(equivalences))
		} else {
			opts = append(opts, maintenance.WithEqualAuthorities(equivalences))
		}
	}
	if args["prefix_mismatch_mode"] != nil {
		mode, err := procedureString(args, "prefix_mismatch_mode")
		if err != nil {
			return nil, err
		}
		switch strings.ToUpper(mode) {
		case "ERROR":
			opts = append(opts, maintenance.WithPrefixMismatchMode(maintenance.PrefixMismatchError))
		case "IGNORE":
			opts = append(opts, maintenance.WithPrefixMismatchMode(maintenance.PrefixMismatchIgnore))
		case "DELETE":
			opts = append(opts, maintenance.WithPrefixMismatchMode(maintenance.PrefixMismatchDelete))
		default:
			return nil, failure(InvalidArgument, "invalid prefix_mismatch_mode")
		}
	}
	stream := false
	if args["stream_results"] != nil {
		var ok bool
		stream, ok = args["stream_results"].(bool)
		if !ok {
			return nil, failure(InvalidArgument, "stream_results must be boolean")
		}
	}
	result, err := maintenance.DeleteOrphanFiles(ctx, t, opts...)
	if errors.Is(err, maintenance.ErrStaleOrphanCleanupPlan) {
		return nil, &Error{Code: Conflict, Message: "table changed during orphan cleanup", Cause: err}
	}
	if err != nil {
		return nil, err
	}
	paths := make([]string, len(result.OrphanFiles))
	for i, file := range result.OrphanFiles {
		paths[i] = file.Path
	}
	sort.Strings(paths)
	if stream && len(paths) > 20000 {
		paths = paths[:20000]
	}
	rows := make([]Row, len(paths))
	for i, path := range paths {
		rows[i] = Row{path}
	}
	return inspectResult([]string{"orphan_file_location"}, []Kind{StringKind}, rows), nil
}
