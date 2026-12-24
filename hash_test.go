package icebergsql

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestSparkHashFunctions(t *testing.T) {
	s := NewSession()
	cases := []struct {
		sql  string
		want Row
	}{
		{"SELECT hash(TIMESTAMP '2020-01-01 00:00:00'), hash(CAST(1.25 AS DECIMAL(19,2))), hash(array(1.25D)), hash(named_struct('a',1.25D)), hash(1.25F), hash(array(1D)), hash(named_struct('a',1D)), hash(array(1.25F))",
			Row{int64(-1486022740), int64(-1153375511), int64(1919146617), int64(1919146617), int64(1410698154), int64(-460888942), int64(-460888942), int64(1410698154)}},
		{"SELECT hash('abc'), hash('abcd'), hash('é'), hash(1), hash(1L), hash(NULL), hash(1, 'abc'), xxhash64('abc'), xxhash64(1), xxhash64(1L), xxhash64(NULL)",
			Row{int64(1322437556), int64(-396302900), int64(2119106806), int64(-559580957), int64(-1712319331), int64(42), int64(-1267584506), int64(1423657621850124518), int64(-6698625589789238999), int64(-7001672635703045582), int64(42)}},
		{"SELECT md5('abc'), sha1('abc'), sha2('abc',256), sha2('abc',128), crc32('abc'), md5(NULL)",
			Row{"900150983cd24fb0d6963f7d28e17f72", "a9993e364706816aba3e25717850c26c9cd0d89d", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", nil, int64(891568578), nil}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
	for _, sql := range []string{"SELECT hash()", "SELECT md5(1)", "SELECT sha2('x','bad')"} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestSparkHashReference(t *testing.T) {
	data, err := os.ReadFile("testdata/spark-4.0.1-hashes.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Expr     string `json:"expr"`
		Hash     int64  `json:"hash"`
		XXHash64 int64  `json:"xxhash64"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	for _, tc := range cases {
		t.Run(tc.Expr, func(t *testing.T) {
			r, err := s.Query(context.Background(), "SELECT hash("+tc.Expr+"), xxhash64("+tc.Expr+")")
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{{tc.Hash, tc.XXHash64}}) {
				t.Fatalf("got %#v, want %d and %d", r.Rows, tc.Hash, tc.XXHash64)
			}
		})
	}
}
