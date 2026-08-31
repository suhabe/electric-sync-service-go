package httpapi

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	pgsource "github.com/electric-sql/electric-sync-go/internal/postgres"
	"github.com/electric-sql/electric-sync-go/internal/shape"
)

type Health interface {
	Active() bool
	Error() error
}

type Config struct {
	Secret          string
	AllowDelete     bool
	LongPollTimeout time.Duration
	SSETimeout      time.Duration
	Keepalive       time.Duration
	CacheMaxAge     int
	CacheStaleAge   int
	Version         string
}

type Server struct {
	manager *shape.Manager
	health  Health
	config  Config
	logger  *slog.Logger
	mux     *http.ServeMux
}

func New(manager *shape.Manager, health Health, config Config, logger *slog.Logger) *Server {
	if config.SSETimeout <= 0 {
		config.SSETimeout = 60 * time.Second
	}
	if config.Keepalive <= 0 {
		config.Keepalive = 21 * time.Second
	}
	server := &Server{manager: manager, health: health, config: config, logger: logger, mux: http.NewServeMux()}
	server.mux.HandleFunc("/", server.root)
	server.mux.HandleFunc("/v1/health", server.healthCheck)
	server.mux.HandleFunc("/v1/shape", server.shape)
	return server
}

func (s *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("electric-server", "ElectricSQL/"+s.config.Version)
	writer.Header().Set("access-control-allow-origin", "*")
	writer.Header().Set("access-control-expose-headers", "electric-handle,electric-offset,electric-schema,electric-up-to-date,electric-cursor,electric-has-data")
	s.mux.ServeHTTP(writer, request)
}

func (s *Server) root(writer http.ResponseWriter, request *http.Request) {
	if request.URL.Path != "/" {
		http.Error(writer, "Not found", http.StatusNotFound)
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writer.WriteHeader(http.StatusOK)
}

func (s *Server) healthCheck(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writer.Header().Set("content-type", "application/json")
	writer.Header().Set("cache-control", "no-cache")
	status := "starting"
	code := http.StatusServiceUnavailable
	if s.health.Active() {
		status, code = "active", http.StatusOK
	} else if s.health.Error() != nil {
		status = "error"
	}
	writeJSON(writer, request, code, map[string]any{"status": status})
}

func (s *Server) shape(writer http.ResponseWriter, request *http.Request) {
	if request.Method == http.MethodOptions {
		writer.Header().Set("access-control-allow-methods", "GET,POST,HEAD,DELETE,OPTIONS")
		writer.Header().Set("access-control-allow-headers", "content-type,if-none-match")
		writer.WriteHeader(http.StatusNoContent)
		return
	}
	if !s.authenticate(request) {
		writer.Header().Set("content-type", "application/json")
		writeJSON(writer, request, http.StatusUnauthorized, map[string]any{"message": "Unauthorized - Invalid API secret"})
		return
	}
	switch request.Method {
	case http.MethodGet, http.MethodHead, http.MethodPost:
		s.serveShape(writer, request)
	case http.MethodDelete:
		s.deleteShape(writer, request)
	default:
		writer.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) authenticate(request *http.Request) bool {
	if s.config.Secret == "" {
		return true
	}
	provided := request.URL.Query().Get("secret")
	if provided == "" {
		provided = request.URL.Query().Get("api_secret")
	}
	return provided == s.config.Secret
}

func (s *Server) serveShape(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("content-type", "application/json")
	if !s.health.Active() {
		writer.Header().Set("retry-after", "1")
		writeJSON(writer, request, http.StatusServiceUnavailable, map[string]any{"code": "database_unreachable", "error": "Replication is not active"})
		return
	}
	params, err := requestParams(request)
	if err != nil {
		writeError(writer, request, http.StatusBadRequest, "body", err.Error())
		return
	}
	handle := params["handle"]
	liveSSE := truthy(params, "live_sse") || truthy(params, "experimental_live_sse")
	if liveSSE && !truthy(params, "live") {
		writeError(writer, request, http.StatusBadRequest, "live_sse", "can only be enabled when live is true")
		return
	}
	var known *shape.State
	if handle != "" {
		known, _ = s.manager.Get(handle)
	}
	definition, err := definitionFrom(params, known)
	if err != nil {
		writeError(writer, request, http.StatusBadRequest, "table", err.Error())
		return
	}
	offsetValue := params["offset"]
	if offsetValue == "" {
		offsetValue = "-1"
	}
	offset, now, err := shape.ParseOffset(offsetValue)
	if err != nil {
		writeError(writer, request, http.StatusBadRequest, "offset", err.Error())
		return
	}
	state, _, err := s.manager.GetOrCreate(request.Context(), definition)
	if err != nil {
		if validation, ok := pgsource.IsValidationError(err); ok {
			writeError(writer, request, http.StatusBadRequest, validation.Field, validation.Message)
		} else {
			s.logger.Error("create shape", "error", err)
			writer.Header().Set("retry-after", "10")
			writeJSON(writer, request, http.StatusServiceUnavailable, map[string]any{"code": "database_unreachable", "error": "Database is unreachable"})
		}
		return
	}
	writer.Header().Set("electric-handle", state.Handle)
	if handle != "" && handle != state.Handle || handle == "" && offsetValue != "-1" && !now {
		writer.Header().Set("cache-control", "public, max-age=1, must-revalidate")
		writer.Header().Set("electric-offset", "-1")
		writeJSON(writer, request, http.StatusConflict, []shape.Item{shape.Control("must-refetch")})
		return
	}
	if hasSubset(params) {
		if liveSSE {
			writeError(writer, request, http.StatusBadRequest, "subset", "Subset snapshots are a stable view of data, so SSE is not applicable")
			return
		}
		s.serveSubset(writer, request, state, definition, params)
		return
	}
	live := truthy(params, "live")
	if offsetValue == "-1" {
		writer.Header().Set("cache-control", "public, max-age=604800, s-maxage=3600, stale-while-revalidate=2629746")
		writer.Header().Set("electric-offset", "0_0")
		writer.Header().Set("electric-has-data", strconv.FormatBool(len(state.SnapshotItems()) > 1))
		if !live {
			schemaJSON, _ := json.Marshal(state.Table.SchemaMap(state.Definition.Columns))
			writer.Header().Set("electric-schema", string(schemaJSON))
		}
		if liveSSE {
			s.writeSSE(writer, request, state, shape.BeforeAll, state.SnapshotItems())
		} else {
			writeShapeJSON(writer, request, state.Handle, offsetValue, "0_0", false, state.SnapshotItems())
		}
		return
	}
	if now {
		offset = state.Latest()
	}
	items, latest, empty := state.EntriesAfter(offset)
	if live && empty {
		if liveSSE {
			s.writeSSE(writer, request, state, offset, nil)
			return
		}
		state.Wait(request.Context(), offset, s.config.LongPollTimeout)
		items, latest, empty = state.EntriesAfter(offset)
	}
	upToDate := !state.Latest().After(latest)
	if upToDate {
		items = append(items, shape.Control("up-to-date"))
		writer.Header().Set("electric-up-to-date", "")
	}
	writer.Header().Set("electric-offset", latest.String())
	writer.Header().Set("electric-has-data", strconv.FormatBool(!empty))
	if live {
		writer.Header().Set("cache-control", "public, max-age=5, stale-while-revalidate=5")
		writer.Header().Set("electric-cursor", strconv.FormatInt(time.Now().Add(s.config.LongPollTimeout).UnixMilli(), 10))
	} else {
		writer.Header().Set("cache-control", fmt.Sprintf("public, max-age=%d, stale-while-revalidate=%d", s.config.CacheMaxAge, s.config.CacheStaleAge))
		schemaJSON, _ := json.Marshal(state.Table.SchemaMap(state.Definition.Columns))
		writer.Header().Set("electric-schema", string(schemaJSON))
	}
	if liveSSE {
		s.writeSSE(writer, request, state, offset, items)
	} else {
		writeShapeJSON(writer, request, state.Handle, offsetValue, latest.String(), empty, items)
	}
}

func (s *Server) serveSubset(writer http.ResponseWriter, request *http.Request, state *shape.State, definition shape.Definition, params map[string]string) {
	subset, subsetErr := subsetFrom(params)
	if subsetErr != nil {
		writeNestedError(writer, request, http.StatusBadRequest, "subset", subsetErr.Field, subsetErr.Message)
		return
	}
	result, err := s.manager.QuerySubset(request.Context(), definition, subset)
	if err != nil {
		if validation, ok := pgsource.IsValidationError(err); ok {
			field := strings.TrimPrefix(validation.Field, "subset.")
			if field != validation.Field {
				writeNestedError(writer, request, http.StatusBadRequest, "subset", field, validation.Message)
			} else {
				writeError(writer, request, http.StatusBadRequest, field, validation.Message)
			}
			return
		}
		s.logger.Error("query subset", "error", err)
		writeJSON(writer, request, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	items := make([]shape.Item, 0, len(result.Rows))
	for _, row := range result.Rows {
		items = append(items, shape.Item{
			Key:   shape.BuildKey(definition.Schema, definition.Table, row, result.Table.PrimaryKey),
			Value: row.JSONValue(),
			Headers: map[string]any{
				"operation": "insert", "relation": []string{definition.Schema, definition.Table},
				"snapshot_mark": result.Metadata.SnapshotMark,
			},
		})
	}
	writer.Header().Set("cache-control", "no-cache")
	writer.Header().Set("electric-snapshot", "true")
	writer.Header().Set("electric-offset", state.Latest().String())
	schemaJSON, _ := json.Marshal(state.Table.SchemaMap(state.Definition.Columns))
	writer.Header().Set("electric-schema", string(schemaJSON))
	writeJSON(writer, request, http.StatusOK, map[string]any{"metadata": result.Metadata, "data": items})
}

func (s *Server) writeSSE(writer http.ResponseWriter, request *http.Request, state *shape.State, since shape.Offset, initial []shape.Item) {
	writer.Header().Set("content-type", "text/event-stream")
	writer.Header().Set("connection", "keep-alive")
	writer.Header().Set("cache-control", fmt.Sprintf("public, max-age=%d", max(1, int(s.config.SSETimeout/time.Second)-1)))
	writer.WriteHeader(http.StatusOK)
	if request.Method == http.MethodHead {
		return
	}
	flusher, _ := writer.(http.Flusher)
	writeItems := func(items []shape.Item) bool {
		for _, item := range items {
			encoded, err := json.Marshal(item)
			if err != nil {
				return false
			}
			if _, err := fmt.Fprintf(writer, "data: %s\n\n", encoded); err != nil {
				return false
			}
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}
	if len(initial) > 0 && !writeItems(initial) {
		return
	}
	if len(initial) > 0 {
		return
	}
	deadline := time.NewTimer(s.config.SSETimeout)
	defer deadline.Stop()
	keepalive := time.NewTicker(s.config.Keepalive)
	defer keepalive.Stop()
	current := since
	if len(initial) > 0 {
		current = state.Latest()
	}
	for {
		waitCtx, cancel := context.WithCancel(request.Context())
		changed := make(chan struct{}, 1)
		go func(offset shape.Offset) {
			state.Wait(waitCtx, offset, s.config.Keepalive)
			changed <- struct{}{}
		}(current)
		select {
		case <-request.Context().Done():
			cancel()
			return
		case <-deadline.C:
			cancel()
			return
		case <-keepalive.C:
			cancel()
			if _, err := io.WriteString(writer, ": keep-alive\n\n"); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		case <-changed:
			cancel()
			items, latest, empty := state.EntriesAfter(current)
			if empty {
				continue
			}
			items = append(items, shape.Control("up-to-date"))
			if !writeItems(items) {
				return
			}
			current = latest
		}
	}
}

type subsetValidationError struct{ Field, Message string }

func subsetFrom(params map[string]string) (shape.Subset, *subsetValidationError) {
	result := shape.Subset{Where: params["subset.where"], OrderBy: params["subset.order_by"], Params: map[string]string{}}
	if value := params["subset.params"]; value != "" {
		if err := json.Unmarshal([]byte(value), &result.Params); err != nil {
			return shape.Subset{}, &subsetValidationError{Field: "params", Message: "must be a JSON object with string values"}
		}
	}
	for key, target := range map[string]**int{"limit": &result.Limit, "offset": &result.Offset} {
		value := params["subset."+key]
		if value == "" {
			continue
		}
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 || key == "limit" && parsed == 0 {
			return shape.Subset{}, &subsetValidationError{Field: key, Message: "has an invalid value"}
		}
		*target = &parsed
	}
	return result, nil
}

func hasSubset(params map[string]string) bool {
	if _, ok := params["_subset"]; ok {
		return true
	}
	for key := range params {
		if strings.HasPrefix(key, "subset.") {
			return true
		}
	}
	return false
}

func (s *Server) deleteShape(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("content-type", "application/json")
	writer.Header().Set("cache-control", "no-cache")
	if !s.config.AllowDelete {
		writeJSON(writer, request, http.StatusForbidden, map[string]any{"error": "Shape deletion is disabled"})
		return
	}
	handle := request.URL.Query().Get("handle")
	if handle == "" || !s.manager.Delete(handle) {
		writeJSON(writer, request, http.StatusNotFound, map[string]any{"error": "Shape not found"})
		return
	}
	writeJSON(writer, request, http.StatusAccepted, []any{})
}

func requestParams(request *http.Request) (map[string]string, error) {
	params := make(map[string]string)
	for key, values := range request.URL.Query() {
		if len(values) == 0 {
			continue
		}
		if strings.HasPrefix(key, "subset__") {
			params["subset."+strings.TrimPrefix(key, "subset__")] = values[len(values)-1]
		} else {
			params[key] = values[len(values)-1]
		}
	}
	if request.Method != http.MethodPost {
		return params, nil
	}
	body, err := io.ReadAll(io.LimitReader(request.Body, (1<<20)+1))
	if err != nil {
		return nil, errors.New("request body too large")
	}
	if len(body) > 1<<20 {
		return nil, errors.New("request body too large")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return params, nil
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("invalid JSON request body: %w", err)
	}
	if subset, ok := decoded["subset"].(map[string]any); ok {
		params["_subset"] = "true"
		for key, value := range subset {
			params["subset."+key] = stringify(value)
		}
		delete(decoded, "subset")
	}
	for key, value := range decoded {
		switch key {
		case "where", "order_by", "limit", "offset", "params", "where_expr", "order_by_expr":
			params["subset."+key] = stringify(value)
		default:
			params[key] = stringify(value)
		}
	}
	return params, nil
}

func definitionFrom(params map[string]string, known *shape.State) (shape.Definition, error) {
	if params["table"] == "" && known != nil {
		return known.Definition, nil
	}
	schemaName, tableName, err := parseRelation(params["table"])
	if err != nil {
		return shape.Definition{}, err
	}
	definition := shape.Definition{Schema: schemaName, Table: tableName, Where: params["where"], Replica: params["replica"]}
	if definition.Replica == "" {
		definition.Replica = "default"
	}
	if definition.Replica != "default" && definition.Replica != "full" {
		return shape.Definition{}, errors.New("replica must be default or full")
	}
	definition.Log = params["log"]
	if definition.Log == "" {
		definition.Log = "full"
	}
	if definition.Log != "full" && definition.Log != "changes_only" {
		return shape.Definition{}, errors.New("log must be full or changes_only")
	}
	if value := params["columns"]; value != "" {
		reader := csv.NewReader(strings.NewReader(value))
		definition.Columns, err = reader.Read()
		if err != nil {
			return shape.Definition{}, fmt.Errorf("invalid columns: %w", err)
		}
		for index := range definition.Columns {
			definition.Columns[index], err = parseIdentifier(strings.TrimSpace(definition.Columns[index]))
			if err != nil {
				return shape.Definition{}, err
			}
		}
	}
	if value := params["queryable_columns"]; value != "" {
		definition.QueryableColumns, err = parseColumnList(value)
		if err != nil {
			return shape.Definition{}, err
		}
	}
	definition.Params = make(map[string]string)
	if value := params["params"]; value != "" {
		if err := json.Unmarshal([]byte(value), &definition.Params); err != nil {
			return shape.Definition{}, errors.New("params must be valid JSON object with string values")
		}
	}
	return definition, nil
}

func parseColumnList(value string) ([]string, error) {
	reader := csv.NewReader(strings.NewReader(value))
	columns, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("invalid columns: %w", err)
	}
	for index := range columns {
		columns[index], err = parseIdentifier(strings.TrimSpace(columns[index]))
		if err != nil {
			return nil, err
		}
	}
	return columns, nil
}

func parseRelation(value string) (string, string, error) {
	if value == "" {
		return "", "", errors.New("is required")
	}
	parts := splitOutsideQuotes(value, '.')
	if len(parts) == 1 {
		table, err := parseIdentifier(parts[0])
		return "public", table, err
	}
	if len(parts) != 2 {
		return "", "", errors.New("invalid relation identifier")
	}
	schemaName, err := parseIdentifier(parts[0])
	if err != nil {
		return "", "", err
	}
	tableName, err := parseIdentifier(parts[1])
	return schemaName, tableName, err
}

func parseIdentifier(value string) (string, error) {
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		value = strings.ReplaceAll(value[1:len(value)-1], `""`, `"`)
		if value == "" {
			return "", errors.New("invalid zero-length identifier")
		}
		return value, nil
	}
	if value == "" {
		return "", errors.New("invalid zero-length identifier")
	}
	for index, r := range value {
		if !(r == '_' || r == '$' && index > 0 || unicode.IsLetter(r) || unicode.IsDigit(r) && index > 0) {
			return "", fmt.Errorf("invalid unquoted identifier %q", value)
		}
	}
	return strings.ToLower(value), nil
}

func splitOutsideQuotes(value string, delimiter rune) []string {
	parts, quoted, start := []string{}, false, 0
	for index, r := range value {
		if r == '"' {
			quoted = !quoted
		}
		if r == delimiter && !quoted {
			parts = append(parts, value[start:index])
			start = index + 1
		}
	}
	return append(parts, value[start:])
}

func truthy(params map[string]string, key string) bool {
	value, exists := params[key]
	return exists && value != "false"
}

func stringify(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func writeError(writer http.ResponseWriter, request *http.Request, status int, field, message string) {
	writer.Header().Set("cache-control", "no-store")
	writer.Header().Set("surrogate-control", "no-store")
	writeJSON(writer, request, status, map[string]any{"errors": map[string][]string{field: []string{message}}})
}

func writeNestedError(writer http.ResponseWriter, request *http.Request, status int, parent, field, message string) {
	writer.Header().Set("cache-control", "no-store")
	writer.Header().Set("surrogate-control", "no-store")
	writeJSON(writer, request, status, map[string]any{"errors": map[string]any{parent: map[string][]string{field: []string{message}}}})
}

func writeJSON(writer http.ResponseWriter, request *http.Request, status int, value any) {
	writer.WriteHeader(status)
	if request.Method == http.MethodHead {
		return
	}
	if err := json.NewEncoder(writer).Encode(value); err != nil {
		return
	}
}

func writeShapeJSON(writer http.ResponseWriter, request *http.Request, handle, requestedOffset, responseOffset string, empty bool, value any) {
	etagValue := handle + ":" + requestedOffset + ":" + responseOffset
	if empty {
		etagValue += ":" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	etag := `"` + etagValue + `"`
	writer.Header().Set("etag", etag)
	if request.Header.Get("if-none-match") == etag {
		writer.WriteHeader(http.StatusNotModified)
		return
	}
	writeJSON(writer, request, http.StatusOK, value)
}

type StaticHealth struct{ IsActive bool }

func (h StaticHealth) Active() bool { return h.IsActive }
func (h StaticHealth) Error() error { return nil }
