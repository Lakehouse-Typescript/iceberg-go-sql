package icebergsql

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go/table/dv"
)

type variantTestReader struct{ array.RecordReader }

func (r *variantTestReader) SeekToRow(int64) error { return errors.New("seeking is unavailable") }
func (r *variantTestReader) Read() (arrow.RecordBatch, error) {
	if r.Next() {
		return r.RecordBatch(), nil
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	return nil, io.EOF
}

func TestNestedVariantRowLineage(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	for _, tc := range []struct {
		name   string
		idType arrow.DataType
		data   string
		rowID  int
		live   []uint64
		want   []Row
		code   ErrorCode
	}{
		{"materialized", arrow.PrimitiveTypes.Int64, "[{\"id\":5,\"value\":\"a\"},{\"id\":6,\"value\":\"b\"}]", 0, []uint64{5}, []Row{{"a"}}, ""},
		{"synthetic", arrow.PrimitiveTypes.Int64, "[{\"id\":null,\"value\":\"a\"},{\"id\":null,\"value\":\"b\"}]", 0, []uint64{uint64(1) << 63}, []Row{{"a"}}, ""},
		{"no id column", arrow.PrimitiveTypes.Int64, "[{\"id\":5,\"value\":\"a\"}]", -1, []uint64{uint64(1) << 63}, []Row{{"a"}}, ""},
		{"negative id", arrow.PrimitiveTypes.Int64, "[{\"id\":-1,\"value\":\"a\"}]", 0, nil, nil, InvalidOperation},
		{"wrong id type", arrow.PrimitiveTypes.Int32, "[{\"id\":5,\"value\":\"a\"}]", 0, nil, nil, InvalidOperation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: tc.idType, Nullable: true}, {Name: "value", Type: arrow.BinaryTypes.String}}, nil)
			empty, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader("[]"))
			if err != nil {
				t.Fatal(err)
			}
			defer empty.Release()
			record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(tc.data))
			if err != nil {
				t.Fatal(err)
			}
			defer record.Release()
			reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{empty, record})
			if err != nil {
				t.Fatal(err)
			}
			live := dv.NewRoaringPositionBitmap()
			for _, id := range tc.live {
				live.Set(id)
			}
			rows := &nestedVariantRows{ctx: ctx, scan: raw.Scan(), reader: &variantTestReader{reader}, row: -1,
				rowID: tc.rowID, live: live, indexes: []int{0}, columns: []Column{{Name: "value", Type: Type{Kind: StringKind}}},
				mapping: []arrowProjection{{index: 1, typ: Type{Kind: StringKind}}}}
			defer closeTestResource(t, rows)
			var got []Row
			for {
				row, err := rows.Next()
				if isEOF(err) {
					break
				}
				if err != nil {
					if !IsCode(err, tc.code) {
						t.Fatalf("read: %v", err)
					}
					return
				}
				got = append(got, row)
			}
			if tc.code != "" || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("rows: %#v", got)
			}
		})
	}
}
