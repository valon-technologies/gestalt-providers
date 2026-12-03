package secretstore

import (
	"context"
	"database/sql"
	"os"
	"testing"
)

const testDSNEnv = "RELATIONALDB_SECRETS_TEST_DSN"

// Runs against a real MySQL-compatible scratch database. The test creates and
// drops its own table in the schema the DSN selects.
func TestPutInsertsThenReplacesCiphertext(t *testing.T) {
	dsn := os.Getenv(testDSNEnv)
	if dsn == "" {
		t.Skipf("set %s to run", testDSNEnv)
	}
	ctx := context.Background()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var schema string
	if err := db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil || schema == "" {
		t.Fatalf("DSN must select a database: %v", err)
	}
	table := "`" + schema + "`.`" + tableName + "`"
	if _, err := db.ExecContext(ctx, "CREATE TABLE "+table+" (name VARCHAR(255) PRIMARY KEY, ciphertext BLOB NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(ctx, "DROP TABLE "+table)

	store := &Store{db: db, table: table}
	for _, ciphertext := range []string{"first", "second"} {
		if err := store.Put(ctx, "slack-client-id", []byte(ciphertext)); err != nil {
			t.Fatal(err)
		}
	}
	var got []byte
	if err := db.QueryRowContext(ctx, "SELECT ciphertext FROM "+table+" WHERE name = 'slack-client-id'").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "second" {
		t.Fatalf("ciphertext = %q, want second", got)
	}
}

func TestPutRejectsEmptyInput(t *testing.T) {
	store := &Store{}
	if err := store.Put(context.Background(), "", []byte("x")); err == nil {
		t.Error("empty name accepted")
	}
	if err := store.Put(context.Background(), "n", nil); err == nil {
		t.Error("empty ciphertext accepted")
	}
}
