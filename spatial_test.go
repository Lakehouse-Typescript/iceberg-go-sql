package icebergsql

import (
	"bytes"
	"context"
	"encoding/binary"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestSpatialValuesAndPredicates(t *testing.T) {
	for _, text := range []string{
		"POINT (1 2)", "POINT Z (1 2 3)", "POINT M (1 2 4)",
		"POINT ZM (1 2 3 4)", "POINT EMPTY",
		"LINESTRING (0 0, 2 2)",
		"POLYGON ((0 0, 0 3, 3 3, 3 0, 0 0))",
		"GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))",
	} {
		t.Run(text, func(t *testing.T) {
			g, err := ParseGeometry(text)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decodeSpatial(g); err != nil {
				t.Fatal(err)
			}
			if _, err := ParseGeography(text); err != nil {
				t.Fatal(err)
			}
			if _, err := decodeSpatial(append(append([]byte(nil), g...), 0)); err == nil {
				t.Fatal("accepted trailing WKB")
			}
		})
	}
	for _, text := range []string{"", "POINT (1)", "POINT (1 2) junk", strings.Repeat("(", 129)} {
		if _, err := ParseGeometry(text); err == nil {
			t.Fatalf("accepted invalid WKT %q", text)
		}
	}
	badCount := make([]byte, 9)
	badCount[0] = 1
	binary.LittleEndian.PutUint32(badCount[1:], 2)
	binary.LittleEndian.PutUint32(badCount[5:], ^uint32(0))
	if _, err := decodeSpatial(badCount); err == nil {
		t.Fatal("accepted oversized WKB")
	}
	ctx := context.Background()
	s := NewSession()
	r, err := s.Query(ctx, `SELECT
		ST_AsText(ST_Point(1, 2)),
		ST_Intersects(ST_GeomFromText('POINT (1 2)'), ST_Point(1, 2)),
		ST_Contains(ST_GeomFromText('POLYGON ((0 0, 0 3, 3 3, 3 0, 0 0))'), ST_Point(1, 2)),
		ST_Within(ST_Point(1, 2), ST_GeomFromText('POLYGON ((0 0, 0 3, 3 3, 3 0, 0 0))')),
		ST_Equals(ST_GeomFromText('LINESTRING (0 0, 2 2)'), ST_GeomFromText('LINESTRING (2 2, 0 0)')),
		ST_Distance(ST_Point(0, 0), ST_Point(3, 4)),
		ST_IsEmpty(ST_GeogFromText('POINT EMPTY')),
		ST_AsText(ST_GeomFromWKB(ST_AsBinary(ST_Point(5, 6)))),
		ST_AsText(NULL)`)
	want := []Row{{"POINT(1 2)", true, true, true, true, float64(5), true, "POINT(5 6)", nil}}
	if err != nil || !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("spatial query: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"SELECT ST_Intersects(ST_GeogFromText('POINT (1 2)'), ST_GeogFromText('POINT (1 2)'))",
		"SELECT ST_Intersects(CAST(ST_Point(1, 2) AS GEOMETRY('EPSG:3857')), ST_Point(1, 2))",
		"SELECT ST_GeomFromWKB(X'00')",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Fatalf("accepted %s", sql)
		}
	}
	if _, err := s.Exec(ctx, "CREATE TABLE invalid (g GEOGRAPHY('OGC:CRS84', 'unknown'))"); err == nil {
		t.Fatal("accepted invalid geography algorithm")
	}
}

func TestIcebergSpatialRoundTrip(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat)); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.places (id INT, shape GEOMETRY('EPSG:3857'), location GEOGRAPHY('OGC:CRS84', 'karney'), shapes ARRAY<GEOMETRY>) TBLPROPERTIES ('format-version'='3')",
		`INSERT INTO db.places VALUES
			(1, CAST(ST_GeomFromText('POINT ZM (1 2 3 4)') AS GEOMETRY('EPSG:3857')),
			ST_GeogFromText('POINT (7 8)'), array(ST_Point(1, 2), ST_GeomFromText('POINT EMPTY'))),
			(2, NULL, NULL, NULL)`,
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	raw, err := cat.LoadTable(ctx, icebergtable.Identifier{"db", "places"})
	if err != nil {
		t.Fatal(err)
	}
	shape, ok := raw.Schema().FindFieldByName("shape")
	if !ok || !shape.Type.Equals(mustSpatialIcebergType(t, GeometryKind, "EPSG:3857", "")) {
		t.Fatalf("shape schema: %#v", shape)
	}
	location, ok := raw.Schema().FindFieldByName("location")
	if !ok || !location.Type.Equals(mustSpatialIcebergType(t, GeographyKind, defaultSpatialCRS, "karney")) {
		t.Fatalf("location schema: %#v", location)
	}
	res, err := s.Query(ctx, "SELECT ST_AsText(shape), ST_AsText(location), ST_AsText(shapes[0]), ST_IsEmpty(shapes[1]) FROM db.places WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if want := []Row{{"POINT ZM (1 2 3 4)", "POINT(7 8)", "POINT(1 2)", true}}; !reflect.DeepEqual(res.Rows, want) {
		t.Fatalf("round trip: %#v", res.Rows)
	}
	res, err = s.Query(ctx, "SELECT shape, location FROM db.places WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.Rows[0][0].(Geometry); !ok {
		t.Fatalf("geometry type: %T", res.Rows[0][0])
	}
	if _, ok := res.Rows[0][1].(Geography); !ok {
		t.Fatalf("geography type: %T", res.Rows[0][1])
	}
	g, err := ParseGeometry("POINT (3 4)")
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Query(ctx, "SELECT ST_AsBinary(ST_GeomFromWKB($1))", []byte(g))
	if err != nil || !bytes.Equal(testType[[]byte](t, b.Rows[0][0]), g) {
		t.Fatalf("binary round trip: %#v, %v", b, err)
	}
}

func TestNestedVariantWithSpatialCRSProperty(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat)); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		`CREATE TABLE db.places (id BIGINT, shape GEOMETRY('projjson:custom-crs'), data ARRAY<VARIANT>)
		 TBLPROPERTIES ('format-version'='3', 'custom-crs'='{"type":"ProjectedCRS","id":{"authority":"EPSG","code":3857}}')`,
		`INSERT INTO db.places SELECT 1, CAST(ST_Point(3, 4) AS GEOMETRY('projjson:custom-crs')), array(parse_json('{"x":1}'))`,
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	result, err := s.Query(ctx, "SELECT ST_AsText(shape), variant_get(data[0], '$.x', 'bigint') FROM db.places")
	if err != nil || !reflect.DeepEqual(result.Rows, []Row{{"POINT(3 4)", int64(1)}}) {
		t.Fatalf("nested spatial query: %#v, %v", result, err)
	}
}

func TestSpatialSchemaRequiresV3(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "CREATE NAMESPACE db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE TABLE invalid (shape GEOMETRY)",
		"CREATE TABLE invalid (shapes ARRAY<GEOGRAPHY>) TBLPROPERTIES ('format-version'='2')",
		"CREATE TABLE invalid AS SELECT ST_Point(1, 2) AS shape",
	} {
		if _, err := s.Exec(ctx, sql); !IsCode(err, InvalidArgument) {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if _, err := s.Exec(ctx, "CREATE TABLE items (id BIGINT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "ALTER TABLE items ADD COLUMN shape GEOMETRY"); !IsCode(err, InvalidArgument) {
		t.Fatalf("v2 schema evolution: %v", err)
	}
	if _, err := s.Exec(ctx, "CREATE TABLE valid (shape GEOMETRY('projjson:missing')) TBLPROPERTIES ('format-version'='3')"); !IsCode(err, Unsupported) {
		t.Fatalf("missing CRS property: %v", err)
	}
	if _, err := s.Exec(ctx, "CREATE TABLE valid (shape GEOMETRY('projjson:custom')) TBLPROPERTIES ('format-version'='3', 'custom'='bad JSON')"); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid CRS property: %v", err)
	}
	if _, err := s.Exec(ctx, `CREATE TABLE valid (shape GEOMETRY('projjson:custom')) TBLPROPERTIES ('format-version'='3', 'custom'='{"type":"ProjectedCRS"}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "ALTER TABLE valid UNSET TBLPROPERTIES ('custom')"); !IsCode(err, Unsupported) {
		t.Fatalf("remove referenced CRS property: %v", err)
	}
}

func mustSpatialIcebergType(t *testing.T, kind Kind, crs, algorithm string) iceberg.Type {
	t.Helper()
	typ, err := icebergFieldType(spatialType(kind, crs, algorithm), new(int))
	if err != nil {
		t.Fatal(err)
	}
	return typ
}
