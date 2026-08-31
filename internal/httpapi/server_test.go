package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/electric-sql/electric-sync-go/internal/shape"
)

type fakeSource struct {
	snapshot shape.Snapshot
	lookup   shape.Row
	subset   shape.SubsetSnapshot
}

func (s *fakeSource) Snapshot(context.Context, shape.Definition) (shape.Snapshot, error) {
	return s.snapshot, nil
}
func (s *fakeSource) Lookup(context.Context, shape.Definition, shape.TableInfo, shape.Row) (shape.Row, bool, error) {
	return s.lookup, s.lookup != nil, nil
}
func (s *fakeSource) QuerySubset(context.Context, shape.Definition, shape.Subset) (shape.SubsetSnapshot, error) {
	return s.subset, nil
}

func TestSnapshotAndLiveChangeContract(t *testing.T) {
	id, first, second := "1", "first", "second"
	source := &fakeSource{snapshot: shape.Snapshot{
		Rows: []shape.Row{{"id": &id, "value": &first}},
		Table: shape.TableInfo{
			Columns:    []shape.Column{{Name: "id", Type: "text", NotNull: true, PKPosition: intPtr(0)}, {Name: "value", Type: "text"}},
			PrimaryKey: []string{"id"},
		},
	}}
	manager := shape.NewManager(source, 100)
	server := New(manager, StaticHealth{IsActive: true}, Config{LongPollTimeout: time.Millisecond, Version: "test"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	initial := httptest.NewRecorder()
	server.ServeHTTP(initial, httptest.NewRequest(http.MethodGet, "/v1/shape?table=items&offset=-1", nil))
	if initial.Code != http.StatusOK {
		t.Fatalf("initial status = %d, body=%s", initial.Code, initial.Body.String())
	}
	handle := initial.Header().Get("electric-handle")
	if handle == "" || initial.Header().Get("electric-offset") != "0_0" || initial.Header().Get("electric-schema") == "" {
		t.Fatalf("missing Electric headers: %#v", initial.Header())
	}
	etag := initial.Header().Get("etag")
	if etag == "" {
		t.Fatal("snapshot response is missing ETag")
	}
	cachedRequest := httptest.NewRequest(http.MethodGet, "/v1/shape?table=items&offset=-1", nil)
	cachedRequest.Header.Set("if-none-match", etag)
	cached := httptest.NewRecorder()
	server.ServeHTTP(cached, cachedRequest)
	if cached.Code != http.StatusNotModified {
		t.Fatalf("cached status = %d, want 304", cached.Code)
	}
	var initialItems []shape.Item
	if err := json.Unmarshal(initial.Body.Bytes(), &initialItems); err != nil {
		t.Fatal(err)
	}
	if len(initialItems) != 2 || initialItems[0].Headers["operation"] != "insert" || initialItems[1].Headers["control"] != "snapshot-end" {
		t.Fatalf("unexpected snapshot: %#v", initialItems)
	}
	source.lookup = shape.Row{"id": &id, "value": &second}
	if err := manager.Apply(context.Background(), shape.Change{Schema: "public", Table: "items", TXID: 7, LSN: 10, Op: 0, New: source.lookup}); err != nil {
		t.Fatal(err)
	}
	live := httptest.NewRecorder()
	url := "/v1/shape?table=items&handle=" + handle + "&offset=0_0&live"
	server.ServeHTTP(live, httptest.NewRequest(http.MethodGet, url, nil))
	_, hasUpToDate := live.Header()["Electric-Up-To-Date"]
	if live.Code != http.StatusOK || live.Header().Get("electric-offset") != "10_0" || !hasUpToDate {
		t.Fatalf("live response status=%d headers=%#v body=%s", live.Code, live.Header(), live.Body.String())
	}
	var changes []shape.Item
	if err := json.Unmarshal(live.Body.Bytes(), &changes); err != nil {
		t.Fatal(err)
	}
	if len(changes) != 2 || changes[0].Headers["operation"] != "update" || changes[1].Headers["control"] != "up-to-date" {
		t.Fatalf("unexpected changes: %#v", changes)
	}
}

func TestShapeAuthentication(t *testing.T) {
	manager := shape.NewManager(&fakeSource{}, 10)
	server := New(manager, StaticHealth{IsActive: true}, Config{Secret: "hunter2", Version: "test"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/shape?table=items&offset=-1", nil))
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", response.Code)
	}
}

func TestSubsetSnapshotContract(t *testing.T) {
	id, value := "1", "Alice"
	table := shape.TableInfo{
		Columns:    []shape.Column{{Name: "id", Type: "int8", PKPosition: intPtr(0)}, {Name: "name", Type: "text"}},
		PrimaryKey: []string{"id"},
	}
	source := &fakeSource{
		snapshot: shape.Snapshot{Rows: []shape.Row{{"id": &id, "name": &value}}, Table: table},
		subset: shape.SubsetSnapshot{
			Metadata: shape.SnapshotMetadata{XMin: "10", XMax: "12", XIPList: []string{"11"}, SnapshotMark: 42, DatabaseLSN: "99"},
			Rows:     []shape.Row{{"id": &id, "name": &value}}, Table: table,
		},
	}
	server := New(shape.NewManager(source, 100), StaticHealth{IsActive: true}, Config{Version: "test"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := httptest.NewRequest(http.MethodGet, "/v1/shape?table=users&offset=-1&subset__order_by=name%20ASC", nil)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("electric-snapshot") != "true" {
		t.Fatalf("status=%d headers=%#v body=%s", response.Code, response.Header(), response.Body.String())
	}
	var body struct {
		Metadata shape.SnapshotMetadata `json:"metadata"`
		Data     []shape.Item           `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Metadata.SnapshotMark != 42 || len(body.Data) != 1 || body.Data[0].Headers["snapshot_mark"] != float64(42) {
		t.Fatalf("unexpected subset response: %#v", body)
	}
}

func TestSSEUsesElectricEventFraming(t *testing.T) {
	id := "1"
	source := &fakeSource{snapshot: shape.Snapshot{
		Rows:  []shape.Row{{"id": &id}},
		Table: shape.TableInfo{Columns: []shape.Column{{Name: "id", Type: "int8", PKPosition: intPtr(0)}}, PrimaryKey: []string{"id"}},
	}}
	server := New(shape.NewManager(source, 100), StaticHealth{IsActive: true}, Config{Version: "test"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/shape?table=items&offset=-1&live=true&live_sse=true", nil))
	if response.Code != http.StatusOK || response.Header().Get("content-type") != "text/event-stream" {
		t.Fatalf("status=%d headers=%#v", response.Code, response.Header())
	}
	if body := response.Body.String(); !strings.Contains(body, "data: {\"key\":") || !strings.Contains(body, "\n\ndata: {\"headers\":{\"control\":\"snapshot-end\"}}\n\n") {
		t.Fatalf("unexpected SSE body %q", body)
	}
}

func intPtr(value int) *int { return &value }
