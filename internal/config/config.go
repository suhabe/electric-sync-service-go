package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL         string
	PooledDatabaseURL   string
	HTTPAddr            string
	Secret              string
	Insecure            bool
	AllowDelete         bool
	Publication         string
	Slot                string
	LongPollTimeout     time.Duration
	ShutdownTimeout     time.Duration
	MaxLogEntries       int
	StorageDir          string
	Storage             string
	CacheMaxAge         int
	CacheStaleAge       int
	ChunkBytes          int
	ReplicationStreamID string
	StackID             string
	Version             string
}

func Load() (Config, error) {
	streamID := env("ELECTRIC_REPLICATION_STREAM_ID", "default")
	c := Config{
		DatabaseURL:         os.Getenv("DATABASE_URL"),
		PooledDatabaseURL:   os.Getenv("ELECTRIC_POOLED_DATABASE_URL"),
		HTTPAddr:            os.Getenv("ELECTRIC_HTTP_ADDR"),
		Secret:              os.Getenv("ELECTRIC_SECRET"),
		Publication:         env("ELECTRIC_REPLICATION_PUBLICATION", "electric_publication_"+streamID),
		Slot:                env("ELECTRIC_REPLICATION_SLOT", "electric_slot_"+streamID),
		LongPollTimeout:     durationMS("ELECTRIC_LONG_POLL_TIMEOUT", 20*time.Second),
		ShutdownTimeout:     durationMS("ELECTRIC_SHUTDOWN_TIMEOUT", 10*time.Second),
		MaxLogEntries:       envInt("ELECTRIC_MAX_LOG_ENTRIES", 100_000),
		StorageDir:          env("ELECTRIC_STORAGE_DIR", "./persistent"),
		Storage:             strings.ToLower(env("ELECTRIC_STORAGE", "fast_file")),
		CacheMaxAge:         envInt("ELECTRIC_CACHE_MAX_AGE", 60),
		CacheStaleAge:       envInt("ELECTRIC_CACHE_STALE_AGE", 300),
		ChunkBytes:          envInt("ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD", 10*1024*1024),
		ReplicationStreamID: streamID,
		StackID:             env("ELECTRIC_DATABASE_ID", "single_stack"),
		Version:             env("ELECTRIC_VERSION", "0.1.0-go"),
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = ":" + strconv.Itoa(envInt("ELECTRIC_PORT", 3000))
	}
	if c.PooledDatabaseURL == "" {
		c.PooledDatabaseURL = os.Getenv("ELECTRIC_QUERY_DATABASE_URL")
		if c.PooledDatabaseURL == "" {
			c.PooledDatabaseURL = c.DatabaseURL
		}
	}
	var err error
	if c.Insecure, err = envBool("ELECTRIC_INSECURE", false); err != nil {
		return Config{}, err
	}
	if c.AllowDelete, err = envBool("ELECTRIC_ENABLE_INTEGRATION_TESTING", false); err != nil {
		return Config{}, err
	}
	if c.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	if !c.Insecure && c.Secret == "" {
		return Config{}, errors.New("ELECTRIC_SECRET is required unless ELECTRIC_INSECURE=true")
	}
	if !validIdentifier(c.Publication) || !validIdentifier(c.Slot) {
		return Config{}, errors.New("replication publication and slot must be unquoted PostgreSQL identifiers")
	}
	if c.MaxLogEntries < 1 {
		return Config{}, errors.New("ELECTRIC_MAX_LOG_ENTRIES must be positive")
	}
	if c.Storage != "memory" && c.Storage != "fast_file" {
		return Config{}, errors.New("ELECTRIC_STORAGE must be one of: MEMORY, FAST_FILE")
	}
	return c, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envBool(key string, fallback bool) (bool, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", key, err)
	}
	return parsed, nil
}

func envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func durationMS(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		return fallback
	}
	return time.Duration(parsed) * time.Millisecond
}

func validIdentifier(value string) bool {
	if value == "" || len(value) > 63 {
		return false
	}
	for i, r := range value {
		if !(r == '_' || r == '$' || r >= '0' && r <= '9' && i > 0 || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return false
		}
	}
	return !strings.ContainsRune("0123456789$", rune(value[0]))
}
