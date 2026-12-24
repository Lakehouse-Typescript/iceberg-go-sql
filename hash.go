package icebergsql

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"math"
	"math/big"
	"math/bits"

	"github.com/cespare/xxhash/v2"
)

// Spark uses the signed-byte tail variant of Murmur3 for byte sequences.
func sparkMurmur3(data []byte, seed uint32) uint32 {
	mix := func(k uint32) uint32 {
		k *= 0xcc9e2d51
		k = bits.RotateLeft32(k, 15)
		return k * 0x1b873593
	}
	step := func(h, k uint32) uint32 {
		h ^= mix(k)
		return bits.RotateLeft32(h, 13)*5 + 0xe6546b64
	}
	h := seed
	i := 0
	for ; i+4 <= len(data); i += 4 {
		h = step(h, binary.LittleEndian.Uint32(data[i:]))
	}
	for ; i < len(data); i++ {
		h = step(h, uint32(int32(int8(data[i]))))
	}
	h ^= uint32(len(data))
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	return h ^ (h >> 16)
}

func hashIntBytes(n int64, size int) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(n))
	return b[:size]
}

func signedBigEndian(n *big.Int) []byte {
	width := max(1, (n.BitLen()+8)/8)
	if n.Sign() >= 0 {
		return n.FillBytes(make([]byte, width))
	}
	v := new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), uint(width*8)), n)
	b := v.FillBytes(make([]byte, width))
	for len(b) > 1 && b[0] == 0xff && b[1]&0x80 != 0 {
		b = b[1:]
	}
	return b
}

func sparkHashValue(v any, typ Type, seed uint64, wide bool, depth int) (uint64, error) {
	if depth > maxJSONDepth {
		return 0, failure(InvalidArgument, "hash input is nested too deeply")
	}
	if v == nil {
		return seed, nil
	}
	hashBytes := func(b []byte, seed uint64) uint64 {
		if wide {
			h := xxhash.NewWithSeed(seed)
			_, _ = h.Write(b)
			return h.Sum64()
		}
		return uint64(sparkMurmur3(b, uint32(seed)))
	}
	var b []byte
	switch x := v.(type) {
	case bool:
		var n int64
		if x {
			n = 1
		}
		b = hashIntBytes(n, 4)
	case int64:
		size := 8
		if typ.Kind == IntKind {
			size = 4
		}
		b = hashIntBytes(x, size)
	case float64:
		if typ.Kind == FloatKind {
			f := float32(x)
			n := math.Float32bits(f)
			if f == 0 {
				n = 0
			}
			if math.IsNaN(float64(f)) {
				n = 0x7fc00000
			}
			b = hashIntBytes(int64(n), 4)
		} else {
			n := math.Float64bits(x)
			if x == 0 {
				n = 0
			}
			if math.IsNaN(x) {
				n = 0x7ff8000000000000
			}
			b = hashIntBytes(int64(n), 8)
		}
	case string:
		b = []byte(x)
	case []byte:
		b = x
	case Geometry:
		b = x
	case Geography:
		b = x
	case Date:
		b = hashIntBytes(int64(x), 4)
	case Time:
		b = hashIntBytes(int64(x), 8)
	case Timestamp:
		b = hashIntBytes(int64(x), 8)
	case TimestampTZ:
		b = hashIntBytes(int64(x), 8)
	case TimestampNS:
		b = hashIntBytes(floorDiv(int64(x), 1000), 8)
	case TimestampTZNS:
		b = hashIntBytes(floorDiv(int64(x), 1000), 8)
	case Decimal:
		n := x.Unscaled()
		if typ.Precision > 18 {
			b = signedBigEndian(n)
		} else {
			b = hashIntBytes(n.Int64(), 8)
		}
	case Interval:
		if x.Qualifier == calendarQualifier {
			for _, part := range []struct {
				value int64
				kind  Kind
			}{{x.Microseconds, LongKind}, {x.Days, IntKind}, {x.Months, IntKind}} {
				var err error
				seed, err = sparkHashValue(part.value, Type{Kind: part.kind}, seed, wide, depth+1)
				if err != nil {
					return 0, err
				}
			}
			return seed, nil
		}
		first, _, _ := intervalRange(x.Qualifier)
		if first < 2 {
			b = hashIntBytes(x.Months, 4)
		} else {
			b = hashIntBytes(x.Microseconds, 8)
		}
	case Variant:
		b = append(append([]byte(nil), x.Metadata().Bytes()...), x.Bytes()...)
	case []any:
		elem := Type{}
		if typ.Element != nil {
			elem = *typ.Element
		}
		for _, item := range x {
			var err error
			seed, err = sparkHashValue(item, elem, seed, wide, depth+1)
			if err != nil {
				return 0, err
			}
		}
		return seed, nil
	case StructValue:
		for i, item := range x {
			field := Type{}
			if i < len(typ.Fields) {
				field = typ.Fields[i].Type
			}
			var err error
			seed, err = sparkHashValue(item, field, seed, wide, depth+1)
			if err != nil {
				return 0, err
			}
		}
		return seed, nil
	case MapValue:
		key, value := Type{}, Type{}
		if typ.Key != nil {
			key = *typ.Key
		}
		if typ.Value != nil {
			value = *typ.Value
		}
		var combined uint64
		for _, item := range x {
			k, err := sparkHashValue(item.Key, key, seed, wide, depth+1)
			if err != nil {
				return 0, err
			}
			v, err := sparkHashValue(item.Value, value, seed, wide, depth+1)
			if err != nil {
				return 0, err
			}
			combined += k ^ v
		}
		if wide {
			b = hashIntBytes(int64(combined), 8)
		} else {
			b = hashIntBytes(int64(int32(combined)), 4)
		}
	default:
		return 0, failure(InvalidArgument, "hash does not support %T", v)
	}
	return hashBytes(b, seed), nil
}

func (p *planner) bindHashScalar(name string, args []boundExpr) (boundExpr, error) {
	badArity := func() (boundExpr, error) {
		return boundExpr{}, failure(InvalidArgument, "invalid argument count for %s", name)
	}
	if name == "HASH" || name == "XXHASH64" {
		if len(args) == 0 {
			return badArity()
		}
		typ := Type{Kind: IntKind}
		wide := name == "XXHASH64"
		if wide {
			typ.Kind = LongKind
		}
		return boundExpr{typ, func(e *execution, row Row) (any, error) {
			seed := uint64(42)
			for _, a := range args {
				v, err := a.eval(e, row)
				if err != nil {
					return nil, err
				}
				seed, err = sparkHashValue(v, a.typ, seed, wide, 0)
				if err != nil {
					return nil, err
				}
			}
			if wide {
				return int64(seed), nil
			}
			return int64(int32(seed)), nil
		}}, nil
	}
	want := 1
	if name == "SHA2" {
		want = 2
	}
	if len(args) != want {
		return badArity()
	}
	if k := args[0].typ.Kind; k != StringKind && k != BinaryKind && k != NullKind {
		return boundExpr{}, failure(InvalidArgument, "%s requires a string or binary", name)
	}
	if want == 2 && !isInteger(args[1].typ.Kind) && args[1].typ.Kind != NullKind {
		return boundExpr{}, failure(InvalidArgument, "SHA2 requires an integer bit length")
	}
	typ := Type{Kind: StringKind}
	if name == "CRC32" {
		typ.Kind = LongKind
	}
	return boundExpr{typ, func(e *execution, row Row) (any, error) {
		values := make([]any, len(args))
		for i, a := range args {
			v, err := a.eval(e, row)
			if err != nil || v == nil {
				return nil, err
			}
			values[i] = v
		}
		var b []byte
		switch v := values[0].(type) {
		case string:
			b = []byte(v)
		case []byte:
			b = v
		default:
			return nil, failure(InvalidArgument, "%s requires a string or binary", name)
		}
		switch name {
		case "MD5":
			sum := md5.Sum(b)
			return hex.EncodeToString(sum[:]), nil
		case "SHA", "SHA1":
			sum := sha1.Sum(b)
			return hex.EncodeToString(sum[:]), nil
		case "CRC32":
			return int64(crc32.ChecksumIEEE(b)), nil
		case "SHA2":
			bits, err := valueAs[int64](values[1])
			if err != nil {
				return nil, err
			}
			switch bits {
			case 224:
				sum := sha256.Sum224(b)
				return hex.EncodeToString(sum[:]), nil
			case 0, 256:
				sum := sha256.Sum256(b)
				return hex.EncodeToString(sum[:]), nil
			case 384:
				sum := sha512.Sum384(b)
				return hex.EncodeToString(sum[:]), nil
			case 512:
				sum := sha512.Sum512(b)
				return hex.EncodeToString(sum[:]), nil
			default:
				return nil, nil
			}
		}
		return nil, failure(Unsupported, "unknown hash function %s", name)
	}}, nil
}
