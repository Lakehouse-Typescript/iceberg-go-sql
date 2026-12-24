package icebergsql

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// A file's prefix is retained until its first changed row. Unchanged files
// never produce new Iceberg data files.
type mutationSpool struct {
	e     *execution
	lease *memoryLease
	spill *spillLease
	rows  []Row
	file  *os.File
}

func newMutationSpool(e *execution) *mutationSpool {
	return &mutationSpool{e: e, lease: e.lease(), spill: e.spillLease()}
}

func (s *mutationSpool) add(row Row) error {
	if s.e.budget != nil {
		if err := checkLimit("working memory bytes", s.e.budget.limits.MaxWorkingMemoryBytes, estimateRow(row)); err != nil {
			return err
		}
	}
	if s.file != nil {
		return s.write(row)
	}
	if err := s.lease.add(estimateRow(row)); err != nil {
		if s.e.budget == nil || s.e.budget.limits.DisableSpill {
			return err
		}
		if err := s.open(); err != nil {
			return err
		}
		return s.write(row)
	}
	s.rows = append(s.rows, copyRow(row))
	return nil
}

func (s *mutationSpool) open() error {
	f, err := os.CreateTemp(s.e.budget.limits.SpillDirectory, "iceberg-sql-mutation-*")
	if err != nil {
		return fmt.Errorf("create mutation spill: %w", err)
	}
	s.file = f
	for _, row := range s.rows {
		if err := s.write(row); err != nil {
			return err
		}
	}
	s.rows = nil
	s.lease.close()
	return nil
}

func (s *mutationSpool) write(row Row) error {
	data, err := encodeSpillRow(row)
	if err != nil {
		return err
	}
	if err := s.spill.set(s.spill.bytes + 8 + int64(len(data))); err != nil {
		return err
	}
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(data)))
	if _, err := s.file.Write(size[:]); err != nil {
		return err
	}
	_, err = s.file.Write(data)
	return err
}

func (s *mutationSpool) emit(visit func(Row) error) error {
	if s.file == nil {
		s.lease.close()
		for i, row := range s.rows {
			if err := visit(row); err != nil {
				return err
			}
			s.rows[i] = nil
		}
		s.rows = nil
		return nil
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	for {
		if err := s.e.ctx.Err(); err != nil {
			return err
		}
		var size [8]byte
		_, err := io.ReadFull(s.file, size[:])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		n := binary.BigEndian.Uint64(size[:])
		if n > uint64(s.spill.bytes) || n > uint64(int(^uint(0)>>1)) {
			return failure(InvalidOperation, "invalid mutation spill row")
		}
		data := make([]byte, int(n))
		if _, err := io.ReadFull(s.file, data); err != nil {
			return err
		}
		row, err := decodeSpillRow(data)
		if err != nil {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
	}
}

func (s *mutationSpool) close() error {
	s.lease.close()
	s.spill.close()
	s.rows = nil
	if s.file == nil {
		return nil
	}
	name := s.file.Name()
	err := s.file.Close()
	s.file = nil
	return errors.Join(err, os.Remove(name))
}
