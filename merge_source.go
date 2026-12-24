package icebergsql

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

// mergeSource keeps the source and its match state for one MERGE statement.
// Larger sources use a private temporary database and a file of match flags.
type mergeSource struct {
	e       *execution
	keys    []joinKey
	rows    []Row
	index   map[string][]int
	matched []bool
	lease   *memoryLease
	disk    *mergeDisk
}

func loadMergeSource(it RowIterator, e *execution, keys []joinKey) (_ *mergeSource, err error) {
	s := &mergeSource{e: e, keys: keys, lease: e.lease()}
	if len(keys) > 0 {
		s.index = make(map[string][]int)
	}
	closer := &rowCloser{rows: it}
	defer func() {
		if closeErr := closer.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			_ = s.Close()
		}
	}()
	for {
		if err = e.ctx.Err(); err != nil {
			return nil, err
		}
		var row Row
		row, err = it.Next()
		if isEOF(err) {
			err = nil
			break
		}
		if err != nil {
			return nil, err
		}
		if err = s.add(row); err != nil {
			return nil, err
		}
	}
	if s.disk != nil {
		if err = s.disk.finish(); err != nil {
			return nil, err
		}
	} else {
		s.matched = make([]bool, len(s.rows))
	}
	return s, nil
}

func (s *mergeSource) add(row Row) error {
	var key string
	var hasKey bool
	var err error
	if len(s.keys) > 0 {
		key, hasKey, err = makeJoinKey(row, s.keys, false)
		if err != nil {
			return err
		}
	}
	size := estimateRow(row)
	if s.e.budget != nil {
		if err := checkLimit("working memory bytes", s.e.budget.limits.MaxWorkingMemoryBytes, size); err != nil {
			return err
		}
	}
	if s.disk != nil {
		return s.disk.add(row, key, hasKey)
	}
	cost := size + 16
	if hasKey {
		cost += int64(len(key)) + 48
	}
	if err = s.lease.add(cost); err != nil {
		if s.e.budget == nil || s.e.budget.limits.DisableSpill {
			return err
		}
		if err = s.spill(); err != nil {
			return err
		}
		return s.disk.add(row, key, hasKey)
	}
	i := len(s.rows)
	s.rows = append(s.rows, copyRow(row))
	if hasKey {
		s.index[key] = append(s.index[key], i)
	}
	return nil
}

func (s *mergeSource) spill() error {
	limits := s.e.budget.limits
	disk, err := newMergeDisk(s.e, limits, len(s.keys) > 0)
	if err != nil {
		return err
	}
	s.disk = disk
	for _, row := range s.rows {
		if err := s.e.ctx.Err(); err != nil {
			return err
		}
		var key string
		var ok bool
		if len(s.keys) > 0 {
			key, ok, err = makeJoinKey(row, s.keys, false)
			if err != nil {
				return err
			}
		}
		if err := disk.add(row, key, ok); err != nil {
			return err
		}
	}
	s.rows, s.index = nil, nil
	s.lease.close()
	return nil
}

func (s *mergeSource) candidates(target Row, visit func(Row) (bool, error)) error {
	var key string
	if len(s.keys) > 0 {
		k, ok, err := makeJoinKey(target, s.keys, true)
		if err != nil || !ok {
			return err
		}
		key = k
	}
	if s.disk != nil {
		return s.disk.candidates(key, visit)
	}
	if len(s.keys) > 0 {
		for _, i := range s.index[key] {
			matched, err := visit(s.rows[i])
			if err != nil {
				return err
			}
			s.matched[i] = s.matched[i] || matched
		}
		return nil
	}
	for i, row := range s.rows {
		matched, err := visit(row)
		if err != nil {
			return err
		}
		s.matched[i] = s.matched[i] || matched
	}
	return nil
}

func (s *mergeSource) unmatched(visit func(Row) error) error {
	if s.disk != nil {
		return s.disk.unmatched(visit)
	}
	for i, row := range s.rows {
		if err := s.e.ctx.Err(); err != nil {
			return err
		}
		if !s.matched[i] {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *mergeSource) Close() error {
	s.lease.close()
	if s.disk != nil {
		return s.disk.close()
	}
	return nil
}

var (
	mergeRowsBucket  = []byte("rows")
	mergeIndexBucket = []byte("index")
)

type mergeDisk struct {
	dir       string
	db        *bolt.DB
	tx        *bolt.Tx
	flags     *os.File
	limits    Limits
	spill     *spillLease
	indexed   bool
	count     int64
	batchSize int64
	batchRows int
}

func newMergeDisk(e *execution, limits Limits, indexed bool) (_ *mergeDisk, err error) {
	dir, err := os.MkdirTemp(limits.SpillDirectory, "iceberg-sql-merge-")
	if err != nil {
		return nil, fmt.Errorf("create MERGE spill directory: %w", err)
	}
	d := &mergeDisk{dir: dir, limits: limits, indexed: indexed, spill: e.spillLease()}
	defer func() {
		if err != nil {
			_ = d.close()
		}
	}()
	d.db, err = bolt.Open(filepath.Join(dir, "source.db"), 0600, &bolt.Options{NoSync: true, NoGrowSync: true, Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("open MERGE spill: %w", err)
	}
	d.db.AllocSize = 32 << 10
	if err = d.begin(); err != nil {
		return nil, err
	}
	if _, err = d.tx.CreateBucket(mergeRowsBucket); err != nil {
		return nil, err
	}
	if indexed {
		if _, err = d.tx.CreateBucket(mergeIndexBucket); err != nil {
			return nil, err
		}
	}
	if err = d.checkSize(); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *mergeDisk) begin() error {
	tx, err := d.db.Begin(true)
	if err == nil {
		d.tx = tx
	}
	return err
}

func mergeOrdinal(i int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(i))
}

func mergeIndexKey(key string, ordinal []byte) []byte {
	hash := sha256.Sum256([]byte(key))
	return append(hash[:], ordinal...)
}

func (d *mergeDisk) add(row Row, key string, hasKey bool) error {
	data, err := encodeSpillRow(row)
	if err != nil {
		return err
	}
	if d.tx == nil {
		if err := d.begin(); err != nil {
			return err
		}
	}
	id := mergeOrdinal(d.count)
	if err := d.tx.Bucket(mergeRowsBucket).Put(id, data); err != nil {
		return err
	}
	if d.indexed && hasKey {
		if err := d.tx.Bucket(mergeIndexBucket).Put(mergeIndexKey(key, id), []byte{1}); err != nil {
			return err
		}
	}
	d.count++
	d.batchRows++
	d.batchSize += int64(len(data) + len(key))
	batchLimit := int64(1 << 20)
	if d.limits.MaxWorkingMemoryBytes > 0 {
		batchLimit = min(batchLimit, max(d.limits.MaxWorkingMemoryBytes, 1))
	}
	if d.batchRows >= 256 || d.batchSize >= batchLimit {
		return d.commit()
	}
	return nil
}

func (d *mergeDisk) commit() error {
	if d.tx == nil {
		return nil
	}
	tx := d.tx
	d.tx = nil
	if err := tx.Commit(); err != nil {
		return err
	}
	d.batchRows, d.batchSize = 0, 0
	return d.checkSize()
}

func (d *mergeDisk) checkSize() error {
	var size int64
	for _, name := range []string{"source.db", "matched"} {
		info, err := os.Stat(filepath.Join(d.dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		size += info.Size()
	}
	return d.spill.set(size)
}

func (d *mergeDisk) finish() error {
	if err := d.commit(); err != nil {
		return err
	}
	flags, err := os.OpenFile(filepath.Join(d.dir, "matched"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	d.flags = flags
	if err := flags.Truncate(d.count); err != nil {
		return err
	}
	return d.checkSize()
}

func (d *mergeDisk) candidates(key string, visit func(Row) (bool, error)) error {
	return d.db.View(func(tx *bolt.Tx) error {
		rows := tx.Bucket(mergeRowsBucket)
		bucket := rows
		var prefix []byte
		if d.indexed {
			bucket = tx.Bucket(mergeIndexBucket)
			hash := sha256.Sum256([]byte(key))
			prefix = hash[:]
		}
		cursor := bucket.Cursor()
		k, v := cursor.First()
		if prefix != nil {
			k, v = cursor.Seek(prefix)
		}
		for ; k != nil && (prefix == nil || len(k) >= len(prefix) && string(k[:len(prefix)]) == string(prefix)); k, v = cursor.Next() {
			id := k
			if prefix != nil {
				id = k[len(prefix):]
				v = rows.Get(id)
			}
			if len(id) != 8 || v == nil {
				return failure(InvalidOperation, "invalid MERGE spill index")
			}
			row, err := decodeSpillRow(v)
			if err != nil {
				return err
			}
			matched, err := visit(row)
			if err != nil {
				return err
			}
			if matched {
				ordinal := binary.BigEndian.Uint64(id)
				if ordinal >= uint64(d.count) {
					return failure(InvalidOperation, "invalid MERGE spill ordinal")
				}
				if _, err := d.flags.WriteAt([]byte{1}, int64(ordinal)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (d *mergeDisk) unmatched(visit func(Row) error) error {
	return d.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(mergeRowsBucket).Cursor()
		var flag [1]byte
		for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
			if len(k) != 8 || binary.BigEndian.Uint64(k) >= uint64(d.count) {
				return failure(InvalidOperation, "invalid MERGE spill ordinal")
			}
			if _, err := d.flags.ReadAt(flag[:], int64(binary.BigEndian.Uint64(k))); err != nil {
				return err
			}
			if flag[0] != 0 {
				continue
			}
			row, err := decodeSpillRow(v)
			if err != nil {
				return err
			}
			if err := visit(row); err != nil {
				return err
			}
		}
		return nil
	})
}

func (d *mergeDisk) close() error {
	var errs []error
	if d.tx != nil {
		errs = append(errs, d.tx.Rollback())
		d.tx = nil
	}
	if d.flags != nil {
		errs = append(errs, d.flags.Close())
		d.flags = nil
	}
	if d.db != nil {
		errs = append(errs, d.db.Close())
		d.db = nil
	}
	if d.dir != "" {
		errs = append(errs, os.RemoveAll(d.dir))
		d.dir = ""
	}
	d.spill.close()
	return errors.Join(errs...)
}
