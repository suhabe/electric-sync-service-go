package replication

import (
	"encoding/binary"
	"testing"
)

func TestDecodeRelationAndInsert(t *testing.T) {
	t.Parallel()
	relationData := []byte{'R'}
	relationData = appendU32(relationData, 42)
	relationData = appendCString(relationData, "public")
	relationData = appendCString(relationData, "items")
	relationData = append(relationData, 'd')
	relationData = appendU16(relationData, 2)
	relationData = append(relationData, 1)
	relationData = appendCString(relationData, "id")
	relationData = appendU32(relationData, 25)
	relationData = appendU32(relationData, ^uint32(0))
	relationData = append(relationData, 0)
	relationData = appendCString(relationData, "value")
	relationData = appendU32(relationData, 25)
	relationData = appendU32(relationData, ^uint32(0))
	decoded, err := Decode(relationData)
	if err != nil {
		t.Fatal(err)
	}
	relation, ok := decoded.(Relation)
	if !ok || relation.ID != 42 || relation.Namespace != "public" || relation.Name != "items" || len(relation.Columns) != 2 || relation.Columns[0].Flags != 1 {
		t.Fatalf("unexpected relation: %#v", decoded)
	}
	insertData := []byte{'I'}
	insertData = appendU32(insertData, 42)
	insertData = append(insertData, 'N')
	insertData = appendU16(insertData, 2)
	insertData = appendText(insertData, "one")
	insertData = append(insertData, 'n')
	decoded, err = Decode(insertData)
	if err != nil {
		t.Fatal(err)
	}
	insert, ok := decoded.(Insert)
	if !ok || insert.RelationID != 42 || insert.New.Values[0].Data != "one" || insert.New.Values[1].Kind != 'n' {
		t.Fatalf("unexpected insert: %#v", decoded)
	}
}

func TestDecodeCommit(t *testing.T) {
	t.Parallel()
	data := []byte{'C', 0}
	data = appendU64(data, 100)
	data = appendU64(data, 101)
	data = appendU64(data, 0)
	decoded, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	if commit, ok := decoded.(Commit); !ok || commit.EndLSN != 101 {
		t.Fatalf("unexpected commit: %#v", decoded)
	}
}

func appendU16(data []byte, value uint16) []byte {
	buffer := make([]byte, 2)
	binary.BigEndian.PutUint16(buffer, value)
	return append(data, buffer...)
}
func appendU32(data []byte, value uint32) []byte {
	buffer := make([]byte, 4)
	binary.BigEndian.PutUint32(buffer, value)
	return append(data, buffer...)
}
func appendU64(data []byte, value uint64) []byte {
	buffer := make([]byte, 8)
	binary.BigEndian.PutUint64(buffer, value)
	return append(data, buffer...)
}
func appendCString(data []byte, value string) []byte { return append(append(data, value...), 0) }
func appendText(data []byte, value string) []byte {
	data = append(data, 't')
	data = appendU32(data, uint32(len(value)))
	return append(data, value...)
}
