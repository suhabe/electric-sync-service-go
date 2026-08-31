package electricv1

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"

	"github.com/electric-sql/electric-sync-go/internal/shape"
)

const etfVersion = 131

type Atom string
type Tuple []any
type MapEntry struct{ Key, Value any }
type Map []MapEntry

func ReadMetadata(path string) (any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return DecodeETF(data)
}

func DecodeETF(data []byte) (any, error) {
	if len(data) == 0 || data[0] != etfVersion {
		return nil, errors.New("invalid Erlang external term version")
	}
	decoder := etfDecoder{data: data[1:]}
	value, err := decoder.term()
	if err != nil {
		return nil, err
	}
	if decoder.pos != len(decoder.data) {
		return nil, errors.New("trailing data after Erlang external term")
	}
	return value, nil
}

func MetadataOffset(value any) (shape.Offset, bool) {
	entries, ok := value.(Map)
	if !ok {
		return shape.Offset{}, false
	}
	var offset shape.Offset
	var hasTX, hasOp bool
	for _, entry := range entries {
		key, ok := entry.Key.(Atom)
		if !ok {
			continue
		}
		switch key {
		case "tx_offset":
			tx, ok := unsigned(entry.Value)
			if !ok {
				return shape.Offset{}, false
			}
			offset.TX, hasTX = tx, true
		case "op_offset":
			if atom, ok := entry.Value.(Atom); ok && atom == "infinity" {
				offset.Inf, hasOp = true, true
			} else {
				op, ok := unsigned(entry.Value)
				if !ok {
					return shape.Offset{}, false
				}
				offset.Op, hasOp = op, true
			}
		}
	}
	return offset, hasTX && hasOp
}

type etfDecoder struct {
	data []byte
	pos  int
}

func (d *etfDecoder) term() (any, error) {
	tag, err := d.byte()
	if err != nil {
		return nil, err
	}
	switch tag {
	case 70:
		data, err := d.take(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(data)), nil
	case 97:
		value, err := d.byte()
		return uint64(value), err
	case 98:
		data, err := d.take(4)
		if err != nil {
			return nil, err
		}
		return int64(int32(binary.BigEndian.Uint32(data))), nil
	case 100, 118:
		length, err := d.u16()
		if err != nil {
			return nil, err
		}
		return d.atom(int(length))
	case 115, 119:
		length, err := d.byte()
		if err != nil {
			return nil, err
		}
		return d.atom(int(length))
	case 104:
		arity, err := d.byte()
		if err != nil {
			return nil, err
		}
		return d.tuple(uint32(arity))
	case 105:
		arity, err := d.u32()
		if err != nil {
			return nil, err
		}
		return d.tuple(arity)
	case 106:
		return []any{}, nil
	case 107:
		length, err := d.u16()
		if err != nil {
			return nil, err
		}
		data, err := d.take(int(length))
		if err != nil {
			return nil, err
		}
		result := make([]any, len(data))
		for i, value := range data {
			result[i] = uint64(value)
		}
		return result, nil
	case 108:
		length, err := d.u32()
		if err != nil {
			return nil, err
		}
		result := make([]any, length)
		for i := range result {
			result[i], err = d.term()
			if err != nil {
				return nil, err
			}
		}
		tail, err := d.term()
		if err != nil {
			return nil, err
		}
		if listTail, ok := tail.([]any); !ok || len(listTail) != 0 {
			return Tuple{Atom("improper_list"), result, tail}, nil
		}
		return result, nil
	case 109:
		length, err := d.u32()
		if err != nil {
			return nil, err
		}
		data, err := d.take(int(length))
		if err != nil {
			return nil, err
		}
		return string(data), nil
	case 110:
		length, err := d.byte()
		if err != nil {
			return nil, err
		}
		return d.bigInt(uint32(length))
	case 111:
		length, err := d.u32()
		if err != nil {
			return nil, err
		}
		return d.bigInt(length)
	case 116:
		arity, err := d.u32()
		if err != nil {
			return nil, err
		}
		result := make(Map, arity)
		for i := range result {
			result[i].Key, err = d.term()
			if err != nil {
				return nil, err
			}
			result[i].Value, err = d.term()
			if err != nil {
				return nil, err
			}
		}
		return result, nil
	default:
		return nil, fmt.Errorf("unsupported Erlang external term tag %d", tag)
	}
}

func (d *etfDecoder) atom(length int) (Atom, error) {
	data, err := d.take(length)
	if err != nil {
		return "", err
	}
	return Atom(data), nil
}
func (d *etfDecoder) tuple(arity uint32) (Tuple, error) {
	result := make(Tuple, arity)
	var err error
	for i := range result {
		result[i], err = d.term()
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}
func (d *etfDecoder) bigInt(length uint32) (any, error) {
	sign, err := d.byte()
	if err != nil {
		return nil, err
	}
	digits, err := d.take(int(length))
	if err != nil {
		return nil, err
	}
	reversed := make([]byte, len(digits))
	for i := range digits {
		reversed[len(digits)-1-i] = digits[i]
	}
	value := new(big.Int).SetBytes(reversed)
	if sign != 0 {
		value.Neg(value)
	}
	if value.IsInt64() {
		return value.Int64(), nil
	}
	return value, nil
}
func (d *etfDecoder) byte() (byte, error) {
	value, err := d.take(1)
	if err != nil {
		return 0, err
	}
	return value[0], nil
}
func (d *etfDecoder) u16() (uint16, error) {
	value, err := d.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(value), nil
}
func (d *etfDecoder) u32() (uint32, error) {
	value, err := d.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(value), nil
}
func (d *etfDecoder) take(size int) ([]byte, error) {
	if size < 0 || len(d.data)-d.pos < size {
		return nil, errors.New("truncated Erlang external term")
	}
	value := d.data[d.pos : d.pos+size]
	d.pos += size
	return value, nil
}

func unsigned(value any) (uint64, bool) {
	switch value := value.(type) {
	case uint64:
		return value, true
	case int64:
		if value >= 0 {
			return uint64(value), true
		}
	case *big.Int:
		if value.Sign() >= 0 && value.IsUint64() {
			return value.Uint64(), true
		}
	}
	return 0, false
}
