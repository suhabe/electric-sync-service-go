package electricv1

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/electric-sql/electric-sync-go/internal/shape"
)

func TestLogFormatRoundTrip(t *testing.T) {
	t.Parallel()
	want := LogEntry{Offset: shape.Offset{TX: 123, Op: 4}, Key: `"public"."items"/"1"`, Op: 'u', Flag: 1, JSON: json.RawMessage(`{"key":"one"}`)}
	encoded, err := EncodeLogEntry(want)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := ReadLog(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Offset != want.Offset || entries[0].Key != want.Key || entries[0].Op != want.Op || !bytes.Equal(entries[0].JSON, want.JSON) {
		t.Fatalf("round trip = %#v, want %#v", entries, want)
	}
}

func TestReadChunkIndex(t *testing.T) {
	t.Parallel()
	data := make([]byte, 96)
	values := []uint64{1, 2, 10, 20, 3, 4, 30, 40, 5, 6, 50, 60}
	for index, value := range values {
		binary.BigEndian.PutUint64(data[index*8:], value)
	}
	chunks, err := ReadChunkIndex(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 2 || !chunks[0].Complete || chunks[0].Max != (shape.Offset{TX: 3, Op: 4}) || chunks[1].Complete || chunks[1].LogStart != 50 {
		t.Fatalf("chunks = %#v", chunks)
	}
}

func TestReadKeyIndex(t *testing.T) {
	t.Parallel()
	key := "item/1"
	data := make([]byte, keyEntryHeader+len(key))
	binary.BigEndian.PutUint32(data[0:4], uint32(keyEntryFields+len(key)))
	data[4] = 0
	binary.BigEndian.PutUint64(data[5:13], 10)
	binary.BigEndian.PutUint64(data[13:21], 2)
	data[21] = 'i'
	binary.BigEndian.PutUint64(data[22:30], 99)
	binary.BigEndian.PutUint64(data[30:38], 12)
	copy(data[38:], key)
	entries, err := ReadKeyIndex(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Key != key || entries[0].Offset != (shape.Offset{TX: 10, Op: 2}) || entries[0].LogStart != 99 {
		t.Fatalf("entries = %#v", entries)
	}
}

func TestSnapshotFormatAndOrdering(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	for name, items := range map[string][]json.RawMessage{
		"10.jsonsnapshot": {json.RawMessage(`{"n":10}`)},
		"2.jsonsnapshot":  {json.RawMessage(`{"n":2}`)},
	} {
		var buffer bytes.Buffer
		if err := WriteSnapshotChunk(&buffer, items); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, name), buffer.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	items, err := ReadSnapshot(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || string(items[0]) != `{"n":2}` || string(items[1]) != `{"n":10}` {
		t.Fatalf("snapshot items = %s", items)
	}
}

func TestShapePathsMatchElixirNesting(t *testing.T) {
	t.Parallel()
	paths, err := ShapePaths("/data", "stack", "abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if paths.ShapeDir != filepath.Join("/data", "shapes", "stack", "ab", "cd", "abcdef") {
		t.Fatalf("shape dir = %s", paths.ShapeDir)
	}
}
