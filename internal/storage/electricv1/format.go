package electricv1

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/electric-sql/electric-sync-go/internal/shape"
)

const (
	logEntryOverhead = 30
	chunkHalfWidth   = 32
	chunkFullWidth   = 64
	keyEntryFields   = 34
	keyEntryHeader   = 38
)

type Paths struct {
	ShapeDir    string
	LogDir      string
	MetadataDir string
	SnapshotDir string
}

func ShapePaths(storageDir, stackID, handle string) (Paths, error) {
	if len(handle) < 4 || strings.ContainsAny(stackID, `/\\`) || strings.ContainsAny(handle, `/\\`) {
		return Paths{}, errors.New("invalid stack ID or shape handle")
	}
	shapeDir := filepath.Join(storageDir, "shapes", stackID, handle[:2], handle[2:4], handle)
	return Paths{
		ShapeDir: shapeDir, LogDir: filepath.Join(shapeDir, "log"),
		MetadataDir: filepath.Join(shapeDir, "metadata"), SnapshotDir: filepath.Join(shapeDir, "snapshot"),
	}, nil
}

type LogEntry struct {
	Offset shape.Offset
	Key    string
	Op     byte
	Flag   byte
	JSON   json.RawMessage
}

func ReadLog(reader io.Reader) ([]LogEntry, error) {
	buffered := bufio.NewReader(reader)
	entries := make([]LogEntry, 0)
	for {
		header, err := readExactlyOrEOF(buffered, 20)
		if errors.Is(err, io.EOF) {
			return entries, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read log header: %w", err)
		}
		tx := binary.BigEndian.Uint64(header[0:8])
		op := binary.BigEndian.Uint64(header[8:16])
		keySize := binary.BigEndian.Uint32(header[16:20])
		key, err := readBounded(buffered, uint64(keySize))
		if err != nil {
			return nil, fmt.Errorf("read log key: %w", err)
		}
		trailer, err := readExactlyOrEOF(buffered, 10)
		if err != nil {
			return nil, fmt.Errorf("read log trailer: %w", err)
		}
		jsonSize := binary.BigEndian.Uint64(trailer[2:10])
		payload, err := readBounded(buffered, jsonSize)
		if err != nil {
			return nil, fmt.Errorf("read log JSON: %w", err)
		}
		if !json.Valid(payload) {
			return nil, errors.New("invalid JSON in Electric log entry")
		}
		entries = append(entries, LogEntry{Offset: shape.Offset{TX: tx, Op: op}, Key: string(key), Op: trailer[0], Flag: trailer[1], JSON: payload})
	}
}

func EncodeLogEntry(entry LogEntry) ([]byte, error) {
	if !json.Valid(entry.JSON) {
		return nil, errors.New("invalid log entry JSON")
	}
	if uint64(len(entry.Key)) > uint64(^uint32(0)) {
		return nil, errors.New("log key is too large")
	}
	result := make([]byte, logEntryOverhead+len(entry.Key)+len(entry.JSON))
	binary.BigEndian.PutUint64(result[0:8], entry.Offset.TX)
	binary.BigEndian.PutUint64(result[8:16], entry.Offset.Op)
	binary.BigEndian.PutUint32(result[16:20], uint32(len(entry.Key)))
	copy(result[20:], entry.Key)
	trailer := 20 + len(entry.Key)
	result[trailer], result[trailer+1] = entry.Op, entry.Flag
	binary.BigEndian.PutUint64(result[trailer+2:trailer+10], uint64(len(entry.JSON)))
	copy(result[trailer+10:], entry.JSON)
	return result, nil
}

type Chunk struct {
	Min, Max         shape.Offset
	LogStart, LogEnd uint64
	KeyStart, KeyEnd uint64
	Complete         bool
}

func ReadChunkIndex(reader io.Reader) ([]Chunk, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	chunks := make([]Chunk, 0, (len(data)+chunkFullWidth-1)/chunkFullWidth)
	for len(data) >= chunkFullWidth {
		chunks = append(chunks, decodeChunk(data[:chunkFullWidth], true))
		data = data[chunkFullWidth:]
	}
	if len(data) >= chunkHalfWidth {
		chunks = append(chunks, decodeChunk(data[:chunkHalfWidth], false))
		data = data[chunkHalfWidth:]
	}
	// The Elixir reader ignores a torn final write smaller than a half record.
	_ = data
	return chunks, nil
}

func decodeChunk(data []byte, complete bool) Chunk {
	chunk := Chunk{
		Min:      shape.Offset{TX: binary.BigEndian.Uint64(data[0:8]), Op: binary.BigEndian.Uint64(data[8:16])},
		LogStart: binary.BigEndian.Uint64(data[16:24]), KeyStart: binary.BigEndian.Uint64(data[24:32]), Complete: complete,
	}
	if complete {
		chunk.Max = shape.Offset{TX: binary.BigEndian.Uint64(data[32:40]), Op: binary.BigEndian.Uint64(data[40:48])}
		chunk.LogEnd = binary.BigEndian.Uint64(data[48:56])
		chunk.KeyEnd = binary.BigEndian.Uint64(data[56:64])
	}
	return chunk
}

type KeyEntry struct {
	Key      string
	Label    byte
	Offset   shape.Offset
	Op       byte
	LogStart uint64
	JSONSize uint64
}

func ReadKeyIndex(reader io.Reader) ([]KeyEntry, error) {
	buffered := bufio.NewReader(reader)
	entries := make([]KeyEntry, 0)
	for {
		header, err := readExactlyOrEOF(buffered, keyEntryHeader)
		if errors.Is(err, io.EOF) {
			return entries, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read key index header: %w", err)
		}
		totalSize := binary.BigEndian.Uint32(header[0:4])
		if totalSize < keyEntryFields {
			return nil, errors.New("invalid Electric key index entry size")
		}
		key, err := readBounded(buffered, uint64(totalSize-keyEntryFields))
		if err != nil {
			return nil, fmt.Errorf("read key index key: %w", err)
		}
		entries = append(entries, KeyEntry{
			Key: string(key), Label: header[4],
			Offset: shape.Offset{TX: binary.BigEndian.Uint64(header[5:13]), Op: binary.BigEndian.Uint64(header[13:21])},
			Op:     header[21], LogStart: binary.BigEndian.Uint64(header[22:30]), JSONSize: binary.BigEndian.Uint64(header[30:38]),
		})
	}
}

func ReadSnapshot(logDir string) ([]json.RawMessage, error) {
	matches, err := filepath.Glob(filepath.Join(logDir, "*.jsonsnapshot"))
	if err != nil {
		return nil, err
	}
	sort.Slice(matches, func(i, j int) bool { return snapshotNumber(matches[i]) < snapshotNumber(matches[j]) })
	items := make([]json.RawMessage, 0)
	for _, path := range matches {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if len(data) == 0 || data[len(data)-1] != 4 {
			return nil, fmt.Errorf("incomplete Electric snapshot chunk %s", path)
		}
		data = data[:len(data)-1]
		for _, line := range bytes.Split(data, []byte("\n")) {
			line = bytes.TrimSpace(line)
			line = bytes.TrimSuffix(line, []byte(","))
			if len(line) == 0 {
				continue
			}
			if !json.Valid(line) {
				return nil, fmt.Errorf("invalid JSON in snapshot chunk %s", path)
			}
			items = append(items, append(json.RawMessage(nil), line...))
		}
	}
	return items, nil
}

func WriteSnapshotChunk(writer io.Writer, items []json.RawMessage) error {
	for _, item := range items {
		if !json.Valid(item) {
			return errors.New("invalid snapshot JSON")
		}
		if _, err := writer.Write(item); err != nil {
			return err
		}
		if _, err := writer.Write([]byte(",\n")); err != nil {
			return err
		}
	}
	_, err := writer.Write([]byte{4})
	return err
}

func snapshotNumber(path string) int {
	value := strings.TrimSuffix(filepath.Base(path), ".jsonsnapshot")
	number, err := strconv.Atoi(value)
	if err != nil {
		return int(^uint(0) >> 1)
	}
	return number
}

func readExactlyOrEOF(reader io.Reader, size int) ([]byte, error) {
	result := make([]byte, size)
	read, err := io.ReadFull(reader, result)
	if errors.Is(err, io.EOF) && read == 0 {
		return nil, io.EOF
	}
	return result, err
}

func readBounded(reader io.Reader, size uint64) ([]byte, error) {
	const maxInt = int(^uint(0) >> 1)
	if size > uint64(maxInt) {
		return nil, errors.New("Electric file entry exceeds addressable memory")
	}
	result := make([]byte, int(size))
	_, err := io.ReadFull(reader, result)
	return result, err
}
