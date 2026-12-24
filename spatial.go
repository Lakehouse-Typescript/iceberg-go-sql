package icebergsql

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/peterstace/simplefeatures/geom"
)

const defaultSpatialCRS = "OGC:CRS84"

func validateSpatialProperties(schema *iceberg.Schema, props iceberg.Properties) error {
	var visit func(iceberg.Type) error
	visit = func(t iceberg.Type) error {
		var crs string
		switch x := t.(type) {
		case iceberg.GeometryType:
			crs = x.CRS()
		case iceberg.GeographyType:
			crs = x.CRS()
		case iceberg.NestedType:
			for _, f := range x.Fields() {
				if err := visit(f.Type); err != nil {
					return err
				}
			}
		}
		if strings.HasPrefix(strings.ToLower(crs), "projjson:") {
			key := strings.TrimSpace(crs[len("projjson:"):])
			value := props.Get(key, "")
			if key == "" || strings.TrimSpace(value) == "" {
				return failure(Unsupported, "spatial CRS property %q is missing", key)
			}
			if !json.Valid([]byte(value)) {
				return failure(InvalidArgument, "spatial CRS property %q must contain valid PROJJSON", key)
			}
		}
		return nil
	}
	for _, f := range schema.Fields() {
		if err := visit(f.Type); err != nil {
			return err
		}
	}
	return nil
}

// Geometry contains an ISO WKB geometry with planar edges.
type Geometry []byte

// Geography contains an ISO WKB geography with geodesic edges.
type Geography []byte

func spatialParameters(t Type) (string, string) {
	crs, algorithm := strings.TrimSpace(t.CRS), strings.ToLower(strings.TrimSpace(t.Algorithm))
	if crs == "" {
		crs = defaultSpatialCRS
	}
	if algorithm == "" {
		algorithm = "spherical"
	}
	return crs, algorithm
}

func spatialType(kind Kind, crs, algorithm string) Type {
	crs = strings.TrimSpace(crs)
	algorithm = strings.ToLower(strings.TrimSpace(algorithm))
	if crs == defaultSpatialCRS {
		crs = ""
	}
	if kind == GeometryKind || algorithm == "spherical" {
		algorithm = ""
	}
	return Type{Kind: kind, CRS: crs, Algorithm: algorithm}
}

func spatialBytes(v any, kind Kind) ([]byte, bool) {
	switch x := v.(type) {
	case Geometry:
		return x, kind == GeometryKind
	case Geography:
		return x, kind == GeographyKind
	default:
		return nil, false
	}
}

func spatialValue(data []byte, kind Kind) any {
	b := append([]byte(nil), data...)
	if kind == GeographyKind {
		return Geography(b)
	}
	return Geometry(b)
}

// checkWKB verifies ISO WKB framing, including nested collections and trailing
// bytes, before passing data to the geometry parser.
func checkWKB(data []byte) error {
	pos := 0
	var read func(int, uint32) error
	bad := func() error { return failure(InvalidCast, "invalid ISO WKB") }
	read = func(depth int, expected uint32) error {
		if depth > 128 || len(data)-pos < 5 {
			return bad()
		}
		var order binary.ByteOrder
		switch data[pos] {
		case 0:
			order = binary.BigEndian
		case 1:
			order = binary.LittleEndian
		default:
			return bad()
		}
		code := order.Uint32(data[pos+1:])
		pos += 5
		dim, kind := code/1000, code%1000
		if dim > 3 || kind < 1 || kind > 7 || expected != 0 && kind != expected {
			return bad()
		}
		stride := uint64(2)
		switch dim {
		case 1, 2:
			stride = 3
		case 3:
			stride = 4
		}
		count := func() (uint64, error) {
			if len(data)-pos < 4 {
				return 0, bad()
			}
			n := uint64(order.Uint32(data[pos:]))
			pos += 4
			return n, nil
		}
		coords := func(n uint64) error {
			size := n * stride * 8
			if size > uint64(len(data)-pos) {
				return bad()
			}
			pos += int(size)
			return nil
		}
		switch kind {
		case 1:
			return coords(1)
		case 2:
			n, err := count()
			if err != nil {
				return err
			}
			return coords(n)
		case 3:
			n, err := count()
			if err != nil || n > uint64(len(data)-pos)/4 {
				return bad()
			}
			for range n {
				m, err := count()
				if err != nil {
					return err
				}
				if err = coords(m); err != nil {
					return err
				}
			}
		default:
			n, err := count()
			if err != nil || n > uint64(len(data)-pos)/5 {
				return bad()
			}
			child := uint32(0)
			if kind < 7 {
				child = kind - 3
			}
			for range n {
				if err := read(depth+1, child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := read(0, 0); err != nil {
		return err
	}
	if pos != len(data) {
		return bad()
	}
	return nil
}

func decodeSpatial(data []byte) (geom.Geometry, error) {
	if err := checkWKB(data); err != nil {
		return geom.Geometry{}, err
	}
	g, err := geom.UnmarshalWKB(data, geom.NoValidate{})
	if err != nil {
		return geom.Geometry{}, failure(InvalidCast, "invalid WKB: %v", err)
	}
	return g, nil
}

func spatialFromText(text string, kind Kind) (any, error) {
	depth := 0
	for _, c := range text {
		switch c {
		case '(':
			depth++
			if depth > 128 {
				return nil, failure(InvalidCast, "spatial text nesting exceeds 128 levels")
			}
		case ')':
			depth--
			if depth < 0 {
				return nil, failure(InvalidCast, "invalid WKT")
			}
		}
	}
	g, err := geom.UnmarshalWKT(text, geom.NoValidate{})
	if err != nil {
		return nil, failure(InvalidCast, "invalid WKT: %v", err)
	}
	data := g.AsBinary()
	if _, err := decodeSpatial(data); err != nil {
		return nil, err
	}
	return spatialValue(data, kind), nil
}

// ParseGeometry parses ISO WKT into a planar geometry.
func ParseGeometry(text string) (Geometry, error) {
	v, err := spatialFromText(text, GeometryKind)
	if err != nil {
		return nil, err
	}
	g, ok := v.(Geometry)
	if !ok {
		return nil, failure(InvalidCast, "invalid geometry value")
	}
	return g, nil
}

// ParseGeography parses ISO WKT into a geography.
func ParseGeography(text string) (Geography, error) {
	v, err := spatialFromText(text, GeographyKind)
	if err != nil {
		return nil, err
	}
	g, ok := v.(Geography)
	if !ok {
		return nil, failure(InvalidCast, "invalid geography value")
	}
	return g, nil
}

func bindSpatialScalar(name string, args []boundExpr) (boundExpr, error) {
	arity := 1
	switch name {
	case "ST_POINT", "ST_INTERSECTS", "ST_CONTAINS", "ST_WITHIN", "ST_EQUALS", "ST_DISTANCE":
		arity = 2
	}
	if len(args) != arity {
		return boundExpr{}, failure(InvalidArgument, "%s expects %d arguments", name, arity)
	}
	kind := func(k Kind) Type { return Type{Kind: k} }
	result := Type{}
	switch name {
	case "ST_GEOMFROMTEXT", "ST_GEOMETRYFROMTEXT":
		result = kind(GeometryKind)
	case "ST_GEOGFROMTEXT", "ST_GEOGRAPHYFROMTEXT":
		result = kind(GeographyKind)
	case "ST_GEOMFROMWKB", "ST_GEOMETRYFROMWKB", "ST_POINT":
		result = kind(GeometryKind)
	case "ST_GEOGFROMWKB", "ST_GEOGRAPHYFROMWKB":
		result = kind(GeographyKind)
	case "ST_ASTEXT":
		result = kind(StringKind)
	case "ST_ASBINARY":
		result = kind(BinaryKind)
	case "ST_ISEMPTY", "ST_INTERSECTS", "ST_CONTAINS", "ST_WITHIN", "ST_EQUALS":
		result = kind(BooleanKind)
	case "ST_DISTANCE":
		result = kind(DoubleKind)
	default:
		return boundExpr{}, failure(Unsupported, "unknown spatial function %s", name)
	}
	isSpatial := func(t Type) bool { return t.Kind == GeometryKind || t.Kind == GeographyKind }
	switch name {
	case "ST_GEOMFROMTEXT", "ST_GEOMETRYFROMTEXT", "ST_GEOGFROMTEXT", "ST_GEOGRAPHYFROMTEXT":
		if args[0].typ.Kind != StringKind && args[0].typ.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "%s requires WKT text", name)
		}
	case "ST_GEOMFROMWKB", "ST_GEOMETRYFROMWKB", "ST_GEOGFROMWKB", "ST_GEOGRAPHYFROMWKB":
		if args[0].typ.Kind != BinaryKind && args[0].typ.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "%s requires WKB binary", name)
		}
	case "ST_POINT":
		for _, a := range args {
			if !isNumeric(a.typ.Kind) && a.typ.Kind != NullKind {
				return boundExpr{}, failure(InvalidArgument, "%s requires numeric coordinates", name)
			}
		}
	default:
		for _, a := range args {
			if !isSpatial(a.typ) && a.typ.Kind != NullKind {
				return boundExpr{}, failure(InvalidArgument, "%s requires spatial values", name)
			}
		}
		if arity == 2 {
			a, b := args[0].typ, args[1].typ
			if a.Kind == GeographyKind || b.Kind == GeographyKind {
				return boundExpr{}, failure(Unsupported, "%s requires planar geometry", name)
			}
			if a.Kind != NullKind && b.Kind != NullKind {
				ac, _ := spatialParameters(a)
				bc, _ := spatialParameters(b)
				if ac != bc {
					return boundExpr{}, failure(InvalidArgument, "%s requires matching coordinate reference systems", name)
				}
			}
		}
	}
	return boundExpr{result, func(e *execution, row Row) (any, error) {
		values := make([]any, len(args))
		for i, a := range args {
			v, err := a.eval(e, row)
			if err != nil || v == nil {
				return nil, err
			}
			values[i] = v
		}
		switch name {
		case "ST_GEOMFROMTEXT", "ST_GEOMETRYFROMTEXT", "ST_GEOGFROMTEXT", "ST_GEOGRAPHYFROMTEXT":
			text, ok := values[0].(string)
			if !ok {
				return nil, failure(InvalidArgument, "%s requires WKT text", name)
			}
			return spatialFromText(text, result.Kind)
		case "ST_GEOMFROMWKB", "ST_GEOMETRYFROMWKB", "ST_GEOGFROMWKB", "ST_GEOGRAPHYFROMWKB":
			data, ok := values[0].([]byte)
			if !ok {
				return nil, failure(InvalidArgument, "%s requires WKB binary", name)
			}
			if _, err := decodeSpatial(data); err != nil {
				return nil, err
			}
			return spatialValue(data, result.Kind), nil
		case "ST_POINT":
			x, err := castValue(values[0], kind(DoubleKind))
			if err != nil {
				return nil, err
			}
			y, err := castValue(values[1], kind(DoubleKind))
			if err != nil {
				return nil, err
			}
			fx, xOK := x.(float64)
			fy, yOK := y.(float64)
			if !xOK || !yOK {
				return nil, failure(InvalidArgument, "%s requires numeric coordinates", name)
			}
			p := geom.NewPoint(geom.Coordinates{XY: geom.XY{X: fx, Y: fy}, Type: geom.DimXY})
			return spatialValue(p.AsBinary(), GeometryKind), nil
		}
		geoms := make([]geom.Geometry, len(values))
		for i, v := range values {
			data, ok := spatialBytes(v, args[i].typ.Kind)
			if !ok {
				return nil, failure(InvalidArgument, "%s received an invalid spatial value", name)
			}
			var err error
			geoms[i], err = decodeSpatial(data)
			if err != nil {
				return nil, err
			}
		}
		switch name {
		case "ST_ASTEXT":
			return geoms[0].AsText(), nil
		case "ST_ASBINARY":
			data, _ := spatialBytes(values[0], args[0].typ.Kind)
			return append([]byte(nil), data...), nil
		case "ST_ISEMPTY":
			return geoms[0].IsEmpty(), nil
		}
		for _, g := range geoms {
			if err := g.Validate(); err != nil {
				return nil, failure(InvalidArgument, "invalid geometry: %v", err)
			}
		}
		switch name {
		case "ST_INTERSECTS":
			return geom.Intersects(geoms[0], geoms[1]), nil
		case "ST_CONTAINS":
			return geom.Contains(geoms[0], geoms[1])
		case "ST_WITHIN":
			return geom.Within(geoms[0], geoms[1])
		case "ST_EQUALS":
			return geom.Equals(geoms[0], geoms[1])
		case "ST_DISTANCE":
			d, ok := geom.Distance(geoms[0], geoms[1])
			if !ok {
				return nil, nil
			}
			return d, nil
		}
		return nil, fmt.Errorf("unknown spatial function %s", name)
	}}, nil
}
