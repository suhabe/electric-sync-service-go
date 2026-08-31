package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type wireItem struct {
	Key      string         `json:"key"`
	Value    map[string]any `json:"value"`
	OldValue map[string]any `json:"old_value"`
	Headers  map[string]any `json:"headers"`
}

type serviceProcess struct {
	command *exec.Cmd
	logs    bytes.Buffer
	done    chan error
	port    int
}

func TestServicePostgresIntegration(t *testing.T) {
	databaseURL := os.Getenv("ELECTRIC_INTEGRATION_DATABASE_URL")
	binary := os.Getenv("ELECTRIC_INTEGRATION_BINARY")
	if databaseURL == "" || binary == "" {
		t.Skip("set ELECTRIC_INTEGRATION_DATABASE_URL and ELECTRIC_INTEGRATION_BINARY to run the PostgreSQL gate")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping PostgreSQL: %v", err)
	}

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	schema := "electric_it_" + suffix
	publication := "electric_it_pub_" + suffix
	slot := "electric_it_slot_" + suffix
	quotedSchema := quoteIdentifier(schema)
	if _, err := pool.Exec(ctx, fmt.Sprintf(`
CREATE SCHEMA %s;
CREATE TABLE %s.parents (id integer PRIMARY KEY, enabled boolean NOT NULL);
CREATE TABLE %s.items (
  id integer PRIMARY KEY,
  parent_id integer NOT NULL REFERENCES %s.parents(id),
  name text NOT NULL,
  score integer NOT NULL
);
INSERT INTO %s.parents VALUES (1, true), (2, false);
INSERT INTO %s.items VALUES
  (1, 1, 'one', 10),
  (2, 2, 'two', 20),
  (3, 1, 'three', 30);`, quotedSchema, quotedSchema, quotedSchema, quotedSchema, quotedSchema, quotedSchema)); err != nil {
		t.Fatalf("create fixture schema: %v", err)
	}

	var service *serviceProcess
	defer func() {
		if service != nil {
			service.stop(t)
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND NOT active", slot)
		_, _ = pool.Exec(cleanupCtx, "DROP PUBLICATION IF EXISTS "+quoteIdentifier(publication))
		_, _ = pool.Exec(cleanupCtx, "DROP SCHEMA IF EXISTS "+quotedSchema+" CASCADE")
	}()

	service = startService(t, ctx, binary, databaseURL, publication, slot)
	client := &http.Client{Timeout: 5 * time.Second}
	waitForHealth(t, ctx, client, service)

	t.Run("container-style healthcheck", func(t *testing.T) {
		command := exec.CommandContext(ctx, binary, "healthcheck")
		command.Env = append(os.Environ(), "ELECTRIC_PORT="+strconv.Itoa(service.port))
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("healthcheck command failed: %v\n%s", err, output)
		}
	})

	t.Run("snapshot and filtered WAL transaction", func(t *testing.T) {
		params := url.Values{
			"table":  {schema + ".items"},
			"offset": {"-1"},
			"where":  {"score >= $1"},
			"params": {`{"1":"20"}`},
		}
		response, body := get(t, client, service.port, params)
		assertStatus(t, response, body, http.StatusOK)
		items := decodeItems(t, body)
		assertIDs(t, items, "2", "3")
		assertControl(t, items, "snapshot-end")
		handle := requiredHeader(t, response, "electric-handle")

		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO "+quotedSchema+".items VALUES (4, 2, 'four', 40)"); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "UPDATE "+quotedSchema+".items SET score=5 WHERE id=2"); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM "+quotedSchema+".items WHERE id=3"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		changes := pollChanges(t, ctx, client, service.port, handle, "0_0", 3)
		assertOperations(t, changes, map[string]string{"2": "delete", "3": "delete", "4": "insert"})
		lastCount := 0
		for _, item := range changes {
			if last, _ := item.Headers["last"].(bool); last {
				lastCount++
			}
		}
		if lastCount != 1 {
			t.Fatalf("expected exactly one transaction-last marker, got %d in %#v", lastCount, changes)
		}
	})

	t.Run("ordered subset snapshot", func(t *testing.T) {
		params := url.Values{
			"table":            {schema + ".items"},
			"offset":           {"-1"},
			"where":            {"score >= 0"},
			"subset__order_by": {"score DESC"},
			"subset__limit":    {"2"},
		}
		response, body := get(t, client, service.port, params)
		assertStatus(t, response, body, http.StatusOK)
		if response.Header.Get("electric-snapshot") != "true" {
			t.Fatalf("missing Electric subset snapshot header: %#v", response.Header)
		}
		var envelope struct {
			Metadata map[string]any `json:"metadata"`
			Data     []wireItem     `json:"data"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			t.Fatalf("decode subset: %v\n%s", err, body)
		}
		assertIDs(t, envelope.Data, "4", "1")
		for _, field := range []string{"xmin", "xmax", "xip_list", "snapshot_mark", "database_lsn"} {
			if _, ok := envelope.Metadata[field]; !ok {
				t.Fatalf("subset metadata missing %s: %#v", field, envelope.Metadata)
			}
		}
	})

	t.Run("SSE snapshot framing", func(t *testing.T) {
		params := url.Values{
			"table":    {schema + ".items"},
			"offset":   {"-1"},
			"where":    {"score >= 0"},
			"live":     {"true"},
			"live_sse": {"true"},
		}
		response, body := get(t, client, service.port, params)
		assertStatus(t, response, body, http.StatusOK)
		if mediaType := response.Header.Get("content-type"); !strings.HasPrefix(mediaType, "text/event-stream") {
			t.Fatalf("unexpected SSE content type %q", mediaType)
		}
		text := string(body)
		if !strings.Contains(text, "data: ") || !strings.Contains(text, `"control":"snapshot-end"`) {
			t.Fatalf("invalid SSE framing:\n%s", text)
		}
	})

	t.Run("subquery dependency reconciliation", func(t *testing.T) {
		params := url.Values{
			"table":  {schema + ".items"},
			"offset": {"-1"},
			"where":  {"parent_id IN (SELECT id FROM " + schema + ".parents WHERE enabled)"},
		}
		response, body := get(t, client, service.port, params)
		assertStatus(t, response, body, http.StatusOK)
		assertIDs(t, decodeItems(t, body), "1")
		handle := requiredHeader(t, response, "electric-handle")

		if _, err := pool.Exec(ctx, "UPDATE "+quotedSchema+".parents SET enabled = NOT enabled"); err != nil {
			t.Fatal(err)
		}
		changes := pollChanges(t, ctx, client, service.port, handle, "0_0", 3)
		assertOperations(t, changes, map[string]string{"1": "delete", "2": "insert", "4": "insert"})
	})

	t.Run("logical slot resumes after process restart", func(t *testing.T) {
		var active bool
		if err := pool.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active); err != nil || !active {
			t.Fatalf("replication slot not active before restart: active=%v err=%v", active, err)
		}
		service.stop(t)
		service = startService(t, ctx, binary, databaseURL, publication, slot)
		waitForHealth(t, ctx, client, service)

		params := url.Values{
			"table":  {schema + ".items"},
			"offset": {"-1"},
			"where":  {"name = 'restart'"},
		}
		response, body := get(t, client, service.port, params)
		assertStatus(t, response, body, http.StatusOK)
		assertIDs(t, decodeItems(t, body))
		handle := requiredHeader(t, response, "electric-handle")
		if _, err := pool.Exec(ctx, "INSERT INTO "+quotedSchema+".items VALUES (5, 2, 'restart', 50)"); err != nil {
			t.Fatal(err)
		}
		changes := pollChanges(t, ctx, client, service.port, handle, "0_0", 1)
		assertOperations(t, changes, map[string]string{"5": "insert"})
	})
}

func startService(t *testing.T, ctx context.Context, binary, databaseURL, publication, slot string) *serviceProcess {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve service port: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()

	process := &serviceProcess{port: port, done: make(chan error, 1)}
	process.command = exec.CommandContext(ctx, binary)
	process.command.Env = append(os.Environ(),
		"DATABASE_URL="+databaseURL,
		"ELECTRIC_INSECURE=true",
		"ELECTRIC_HTTP_ADDR=127.0.0.1:"+strconv.Itoa(port),
		"ELECTRIC_STORAGE=memory",
		"ELECTRIC_LONG_POLL_TIMEOUT=250",
		"ELECTRIC_REPLICATION_PUBLICATION="+publication,
		"ELECTRIC_REPLICATION_SLOT="+slot,
	)
	process.command.Stdout = &process.logs
	process.command.Stderr = &process.logs
	if err := process.command.Start(); err != nil {
		t.Fatalf("start service: %v", err)
	}
	go func() { process.done <- process.command.Wait() }()
	return process
}

func (p *serviceProcess) stop(t *testing.T) {
	t.Helper()
	if p == nil || p.command == nil || p.command.Process == nil || p.command.ProcessState != nil {
		return
	}
	_ = p.command.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-p.done:
		if err != nil {
			t.Errorf("service did not stop cleanly: %v\n%s", err, p.logs.String())
		}
	case <-time.After(10 * time.Second):
		_ = p.command.Process.Kill()
		t.Errorf("service shutdown timed out\n%s", p.logs.String())
	}
}

func waitForHealth(t *testing.T, ctx context.Context, client *http.Client, process *serviceProcess) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/v1/health", process.port), nil)
		response, err := client.Do(request)
		if err == nil {
			body, _ := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK && strings.Contains(string(body), `"status":"active"`) {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("service did not become healthy\n%s", process.logs.String())
}

func get(t *testing.T, client *http.Client, port int, params url.Values) (*http.Response, []byte) {
	t.Helper()
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/v1/shape?%s", port, params.Encode())
	response, err := client.Get(endpoint)
	if err != nil {
		t.Fatalf("GET %s: %v", endpoint, err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatalf("read %s: %v", endpoint, err)
	}
	return response, body
}

func pollChanges(t *testing.T, ctx context.Context, client *http.Client, port int, handle, offset string, expected int) []wireItem {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		default:
		}
		response, body := get(t, client, port, url.Values{"handle": {handle}, "offset": {offset}})
		assertStatus(t, response, body, http.StatusOK)
		items := decodeItems(t, body)
		changes := make([]wireItem, 0, len(items))
		for _, item := range items {
			if _, ok := item.Headers["operation"]; ok {
				changes = append(changes, item)
			}
		}
		if len(changes) >= expected {
			return changes
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d changes", expected)
	return nil
}

func assertStatus(t *testing.T, response *http.Response, body []byte, expected int) {
	t.Helper()
	if response.StatusCode != expected {
		t.Fatalf("expected HTTP %d, got %d\n%s", expected, response.StatusCode, body)
	}
}

func requiredHeader(t *testing.T, response *http.Response, name string) string {
	t.Helper()
	value := response.Header.Get(name)
	if value == "" {
		t.Fatalf("missing response header %s: %#v", name, response.Header)
	}
	return value
}

func decodeItems(t *testing.T, body []byte) []wireItem {
	t.Helper()
	var items []wireItem
	if err := json.Unmarshal(body, &items); err != nil {
		t.Fatalf("decode shape response: %v\n%s", err, body)
	}
	return items
}

func assertControl(t *testing.T, items []wireItem, wanted string) {
	t.Helper()
	for _, item := range items {
		if item.Headers["control"] == wanted {
			return
		}
	}
	t.Fatalf("missing %q control in %#v", wanted, items)
}

func assertIDs(t *testing.T, items []wireItem, expected ...string) {
	t.Helper()
	got := make([]string, 0, len(items))
	for _, item := range items {
		if id, ok := item.Value["id"].(string); ok {
			got = append(got, id)
		}
	}
	if strings.Join(got, ",") != strings.Join(expected, ",") {
		t.Fatalf("expected row ids %v, got %v in %#v", expected, got, items)
	}
}

func assertOperations(t *testing.T, items []wireItem, expected map[string]string) {
	t.Helper()
	got := make(map[string]string)
	for _, item := range items {
		id, _ := item.Value["id"].(string)
		operation, _ := item.Headers["operation"].(string)
		if id != "" && operation != "" {
			got[id] = operation
		}
	}
	if len(got) != len(expected) {
		t.Fatalf("expected operations %v, got %v in %#v", expected, got, items)
	}
	for id, operation := range expected {
		if got[id] != operation {
			t.Fatalf("expected %s=%s, got %v in %#v", id, operation, got, items)
		}
	}
}

func quoteIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}
