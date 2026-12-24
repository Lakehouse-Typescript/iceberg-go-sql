package icebergsql

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

type expirationFileKind uint8

func stageSnapshotExpiration(ctx context.Context, tx *icebergtable.Transaction, opts ...icebergtable.ExpireSnapshotsOpt) error {
	if current, ok := any(tx).(interface {
		ExpireSnapshots(context.Context, ...icebergtable.ExpireSnapshotsOpt) error
	}); ok {
		return current.ExpireSnapshots(ctx, opts...)
	}
	if released, ok := any(tx).(interface {
		ExpireSnapshotsWithContext(context.Context, ...icebergtable.ExpireSnapshotsOpt) error
	}); ok {
		return released.ExpireSnapshotsWithContext(ctx, opts...)
	}
	return failure(Unsupported, "Iceberg snapshot expiration API is unsupported")
}

const (
	expiredData expirationFileKind = iota + 1
	expiredPositionDelete
	expiredEqualityDelete
	expiredManifest
	expiredManifestList
	expiredStatistics
)

func expirationFiles(ctx context.Context, t *icebergtable.Table, fs icebergio.IO) (map[string]expirationFileKind, error) {
	files := make(map[string]expirationFileKind)
	seen := make(map[string]bool)
	for _, snap := range t.Metadata().Snapshots() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if snap.ManifestList != "" {
			files[snap.ManifestList] = expiredManifestList
		}
		manifests, err := snap.Manifests(ctx, fs)
		if err != nil {
			return nil, err
		}
		for _, manifest := range manifests {
			path := manifest.FilePath()
			if seen[path] {
				continue
			}
			seen[path] = true
			files[path] = expiredManifest
			for entry, err := range manifest.Entries(ctx, fs, false) {
				if err != nil {
					return nil, err
				}
				file := entry.DataFile()
				switch file.ContentType() {
				case iceberg.EntryContentData:
					files[file.FilePath()] = expiredData
				case iceberg.EntryContentPosDeletes:
					files[file.FilePath()] = expiredPositionDelete
				case iceberg.EntryContentEqDeletes:
					files[file.FilePath()] = expiredEqualityDelete
				}
			}
		}
	}
	for stat := range t.Metadata().Statistics() {
		files[stat.StatisticsPath] = expiredStatistics
	}
	for stat := range t.Metadata().PartitionStatistics() {
		files[stat.StatisticsPath] = expiredStatistics
	}
	return files, nil
}

type expirationFS struct {
	icebergio.WriteFileIO
	files       map[string]expirationFileKind
	concurrency int
	mu          sync.Mutex
	removed     map[string]bool
	counts      [7]int64
}

func (f *expirationFS) record(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if kind := f.files[path]; kind != 0 && !f.removed[path] {
		f.removed[path] = true
		f.counts[kind]++
	}
}

func (f *expirationFS) Remove(ctx context.Context, path string) error {
	if err := f.WriteFileIO.Remove(ctx, path); err != nil {
		return err
	}
	f.record(path)
	return nil
}

func (f *expirationFS) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	if bulk, ok := f.WriteFileIO.(icebergio.BulkRemovableIO); ok && f.concurrency == 1 {
		removed, err := bulk.DeleteFiles(ctx, paths)
		for _, path := range removed {
			f.record(path)
		}
		return removed, err
	}
	var next atomic.Int64
	var workers sync.WaitGroup
	results := make([]error, len(paths))
	for range min(f.concurrency, len(paths)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= len(paths) {
					return
				}
				results[i] = f.Remove(ctx, paths[i])
			}
		}()
	}
	workers.Wait()
	var removed []string
	var err error
	for i, e := range results {
		if e != nil {
			err = errors.Join(err, e)
		} else {
			removed = append(removed, paths[i])
		}
	}
	return removed, err
}

func (c *IcebergCatalog) expireSnapshots(ctx context.Context, t *icebergtable.Table, args map[string]any) (*Result, error) {
	if args["snapshot_ids"] != nil {
		return nil, failure(Unsupported, "explicit snapshot_ids expiration is unsupported")
	}
	for _, key := range []string{"clean_expired_metadata", "stream_results"} {
		if args[key] != nil {
			b, ok := args[key].(bool)
			if !ok {
				return nil, failure(InvalidArgument, "%s must be boolean", key)
			}
			if key == "clean_expired_metadata" && b {
				return nil, failure(Unsupported, "clean_expired_metadata is unsupported")
			}
		}
	}
	concurrency := 1
	if args["max_concurrent_deletes"] != nil {
		n, err := procedureLong(args, "max_concurrent_deletes")
		if err != nil || n < 1 || n > math.MaxInt32 {
			return nil, failure(InvalidArgument, "max_concurrent_deletes must be positive")
		}
		concurrency = min(int(n), 256)
	}
	var cutoff *time.Time
	if args["older_than"] != nil {
		v, err := castAs[TimestampTZ](args["older_than"], Type{Kind: TimestampTZKind})
		if err != nil {
			return nil, err
		}
		when := time.UnixMicro(int64(v))
		if when.After(time.Now()) {
			return nil, failure(InvalidArgument, "older_than must be in the past")
		}
		cutoff = &when
	}
	var opts []icebergtable.ExpireSnapshotsOpt
	if args["retain_last"] != nil {
		n, err := procedureLong(args, "retain_last")
		if err != nil || n < 1 || n > math.MaxInt32 {
			return nil, failure(InvalidArgument, "retain_last must be positive")
		}
		opts = append(opts, icebergtable.WithRetainLast(int(n)))
	}
	if loader, ok := icebergCapability[icebergtable.FullSnapshotHistoryLoader](c.catalog); ok {
		full, err := loader.LoadTableWithFullSnapshotHistory(ctx, t.Identifier())
		if err != nil {
			return nil, err
		}
		t = full
	}
	fs, err := t.FS(ctx)
	if err != nil {
		return nil, err
	}
	wfs, ok := fs.(icebergio.WriteFileIO)
	if !ok {
		return nil, icebergtable.ErrWriteIORequired
	}
	files, err := expirationFiles(ctx, t, fs)
	if err != nil {
		return nil, err
	}
	tracked := &expirationFS{WriteFileIO: wfs, files: files, concurrency: concurrency, removed: make(map[string]bool)}
	wrapped := icebergtable.New(t.Identifier(), t.Metadata(), t.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return tracked, nil }, c.catalog)
	tx := wrapped.NewTransaction()
	for name := range t.Metadata().Refs() {
		if err := tx.AssertRefSnapshotID(name); err != nil {
			return nil, err
		}
	}
	if cutoff != nil {
		opts = append(opts, icebergtable.WithOlderThan(time.Since(*cutoff)))
	}
	if err := stageSnapshotExpiration(ctx, tx, opts...); err != nil {
		return nil, err
	}
	fresh, err := tx.Commit(ctx)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return nil, &Error{Code: Conflict, Message: "table changed during snapshot expiration", Cause: err}
	}
	if err != nil {
		if fresh != nil {
			return nil, &Error{Code: InvalidOperation, Message: "snapshots expired but file cleanup failed", Cause: err}
		}
		return nil, err
	}
	return procedureResult(
		[]string{"deleted_data_files_count", "deleted_position_delete_files_count", "deleted_equality_delete_files_count", "deleted_manifest_files_count", "deleted_manifest_lists_count", "deleted_statistics_files_count"},
		[]Kind{LongKind, LongKind, LongKind, LongKind, LongKind, LongKind},
		Row{tracked.counts[expiredData], tracked.counts[expiredPositionDelete], tracked.counts[expiredEqualityDelete], tracked.counts[expiredManifest], tracked.counts[expiredManifestList], tracked.counts[expiredStatistics]},
	), nil
}
