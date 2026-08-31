package config

import "testing"

func TestReferenceCompatibleDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://db/electric")
	t.Setenv("ELECTRIC_INSECURE", "true")
	clearConfigEnvironment(t)
	config, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if config.HTTPAddr != ":3000" || config.Publication != "electric_publication_default" || config.Slot != "electric_slot_default" || config.StorageDir != "./persistent" || config.Storage != "fast_file" || config.StackID != "single_stack" {
		t.Fatalf("unexpected defaults: %#v", config)
	}
}

func TestDatabaseURLPrecedence(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://replication")
	t.Setenv("ELECTRIC_QUERY_DATABASE_URL", "postgres://deprecated")
	t.Setenv("ELECTRIC_POOLED_DATABASE_URL", "postgres://pooled")
	t.Setenv("ELECTRIC_INSECURE", "true")
	config, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if config.PooledDatabaseURL != "postgres://pooled" {
		t.Fatalf("pooled URL = %s", config.PooledDatabaseURL)
	}
	t.Setenv("ELECTRIC_POOLED_DATABASE_URL", "")
	config, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if config.PooledDatabaseURL != "postgres://deprecated" {
		t.Fatalf("deprecated fallback = %s", config.PooledDatabaseURL)
	}
}

func TestReplicationStreamNaming(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://db/electric")
	t.Setenv("ELECTRIC_INSECURE", "true")
	t.Setenv("ELECTRIC_REPLICATION_STREAM_ID", "tenant_1")
	config, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if config.Publication != "electric_publication_tenant_1" || config.Slot != "electric_slot_tenant_1" {
		t.Fatalf("publication=%s slot=%s", config.Publication, config.Slot)
	}
}

func clearConfigEnvironment(t *testing.T) {
	for _, key := range []string{
		"ELECTRIC_HTTP_ADDR", "ELECTRIC_PORT", "ELECTRIC_POOLED_DATABASE_URL", "ELECTRIC_QUERY_DATABASE_URL",
		"ELECTRIC_REPLICATION_STREAM_ID", "ELECTRIC_REPLICATION_PUBLICATION", "ELECTRIC_REPLICATION_SLOT",
		"ELECTRIC_STORAGE_DIR", "ELECTRIC_STORAGE", "ELECTRIC_DATABASE_ID",
	} {
		t.Setenv(key, "")
	}
}
