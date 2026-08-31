package replication

import (
	"encoding/binary"
	"errors"
	"fmt"
)

type Relation struct {
	ID        uint32
	Namespace string
	Name      string
	Columns   []RelationColumn
}

type RelationColumn struct {
	Name  string
	Flags byte
	OID   uint32
	Mod   int32
}

type Begin struct{ XID uint32 }
type Commit struct{ EndLSN uint64 }
type Insert struct {
	RelationID uint32
	New        Tuple
}
type Update struct {
	RelationID uint32
	Old, New   *Tuple
}
type Delete struct {
	RelationID uint32
	Old        Tuple
}
type Truncate struct{ RelationIDs []uint32 }

type Tuple struct{ Values []TupleValue }
type TupleValue struct {
	Kind byte
	Data string
}

func Decode(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, errors.New("empty pgoutput message")
	}
	reader := wireReader{data: data[1:]}
	switch data[0] {
	case 'B':
		if _, err := reader.u64(); err != nil {
			return nil, err
		}
		if _, err := reader.u64(); err != nil {
			return nil, err
		}
		xid, err := reader.u32()
		return Begin{XID: xid}, err
	case 'C':
		if _, err := reader.byte(); err != nil {
			return nil, err
		}
		if _, err := reader.u64(); err != nil {
			return nil, err
		}
		end, err := reader.u64()
		if err != nil {
			return nil, err
		}
		if _, err := reader.u64(); err != nil {
			return nil, err
		}
		return Commit{EndLSN: end}, nil
	case 'R':
		return decodeRelation(&reader)
	case 'I':
		id, err := reader.u32()
		if err != nil {
			return nil, err
		}
		kind, err := reader.byte()
		if err != nil || kind != 'N' {
			return nil, fmt.Errorf("insert missing new tuple")
		}
		tuple, err := decodeTuple(&reader)
		return Insert{RelationID: id, New: tuple}, err
	case 'U':
		id, err := reader.u32()
		if err != nil {
			return nil, err
		}
		message := Update{RelationID: id}
		for reader.remaining() > 0 {
			kind, err := reader.byte()
			if err != nil {
				return nil, err
			}
			tuple, err := decodeTuple(&reader)
			if err != nil {
				return nil, err
			}
			switch kind {
			case 'K', 'O':
				message.Old = &tuple
			case 'N':
				message.New = &tuple
			default:
				return nil, fmt.Errorf("unknown update tuple kind %q", kind)
			}
		}
		if message.New == nil {
			return nil, errors.New("update missing new tuple")
		}
		return message, nil
	case 'D':
		id, err := reader.u32()
		if err != nil {
			return nil, err
		}
		kind, err := reader.byte()
		if err != nil || kind != 'K' && kind != 'O' {
			return nil, errors.New("delete missing old tuple")
		}
		tuple, err := decodeTuple(&reader)
		return Delete{RelationID: id, Old: tuple}, err
	case 'T':
		count, err := reader.u32()
		if err != nil {
			return nil, err
		}
		if _, err := reader.byte(); err != nil {
			return nil, err
		}
		message := Truncate{RelationIDs: make([]uint32, count)}
		for index := range message.RelationIDs {
			message.RelationIDs[index], err = reader.u32()
			if err != nil {
				return nil, err
			}
		}
		return message, nil
	case 'O', 'Y', 'M':
		return nil, nil
	default:
		return nil, fmt.Errorf("unsupported pgoutput message %q", data[0])
	}
}

func decodeRelation(reader *wireReader) (Relation, error) {
	id, err := reader.u32()
	if err != nil {
		return Relation{}, err
	}
	namespace, err := reader.cstring()
	if err != nil {
		return Relation{}, err
	}
	name, err := reader.cstring()
	if err != nil {
		return Relation{}, err
	}
	if _, err := reader.byte(); err != nil {
		return Relation{}, err
	}
	count, err := reader.u16()
	if err != nil {
		return Relation{}, err
	}
	relation := Relation{ID: id, Namespace: namespace, Name: name, Columns: make([]RelationColumn, count)}
	for index := range relation.Columns {
		flags, err := reader.byte()
		if err != nil {
			return Relation{}, err
		}
		columnName, err := reader.cstring()
		if err != nil {
			return Relation{}, err
		}
		oid, err := reader.u32()
		if err != nil {
			return Relation{}, err
		}
		mod, err := reader.u32()
		if err != nil {
			return Relation{}, err
		}
		relation.Columns[index] = RelationColumn{Name: columnName, Flags: flags, OID: oid, Mod: int32(mod)}
	}
	return relation, nil
}

func decodeTuple(reader *wireReader) (Tuple, error) {
	count, err := reader.u16()
	if err != nil {
		return Tuple{}, err
	}
	tuple := Tuple{Values: make([]TupleValue, count)}
	for index := range tuple.Values {
		kind, err := reader.byte()
		if err != nil {
			return Tuple{}, err
		}
		tuple.Values[index].Kind = kind
		switch kind {
		case 'n', 'u':
		case 't', 'b':
			length, err := reader.u32()
			if err != nil {
				return Tuple{}, err
			}
			value, err := reader.take(int(length))
			if err != nil {
				return Tuple{}, err
			}
			tuple.Values[index].Data = string(value)
		default:
			return Tuple{}, fmt.Errorf("unknown tuple value kind %q", kind)
		}
	}
	return tuple, nil
}

type wireReader struct {
	data []byte
	pos  int
}

func (r *wireReader) remaining() int { return len(r.data) - r.pos }
func (r *wireReader) take(count int) ([]byte, error) {
	if count < 0 || r.remaining() < count {
		return nil, errors.New("truncated pgoutput message")
	}
	value := r.data[r.pos : r.pos+count]
	r.pos += count
	return value, nil
}
func (r *wireReader) byte() (byte, error) {
	value, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return value[0], nil
}
func (r *wireReader) u16() (uint16, error) {
	value, err := r.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(value), nil
}
func (r *wireReader) u32() (uint32, error) {
	value, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(value), nil
}
func (r *wireReader) u64() (uint64, error) {
	value, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(value), nil
}
func (r *wireReader) cstring() (string, error) {
	start := r.pos
	for r.pos < len(r.data) && r.data[r.pos] != 0 {
		r.pos++
	}
	if r.pos == len(r.data) {
		return "", errors.New("unterminated pgoutput string")
	}
	value := string(r.data[start:r.pos])
	r.pos++
	return value, nil
}
