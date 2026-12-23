package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/joho/godotenv"
)

// Several GoFlow processes may start at the same moment. Each one runs the
// migrations, and none of them may fail because another is running them too.
func TestPostgresOpenAppliesMigrationsConcurrently(t *testing.T) {
	env, err := godotenv.Read(filepath.Join("..", "..", ".env.test"))
	if errors.Is(err, os.ErrNotExist) {
		t.Skip(".env.test is not present")
	}
	if err != nil {
		t.Fatalf("read .env.test: %v", err)
	}
	dsn := strings.TrimSpace(env["GOFLOW_DSN"])
	if dsn == "" {
		t.Fatal(".env.test must define GOFLOW_DSN")
	}

	ctx := context.Background()
	const openers = 5
	stores := make([]*PostgresStore, openers)
	errs := make([]error, openers)
	var wg sync.WaitGroup
	for i := range openers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stores[i], errs[i] = OpenPostgres(ctx, dsn)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("OpenPostgres #%d: %v", i, err)
			continue
		}
		defer stores[i].Close()
	}
	if t.Failed() {
		return
	}

	var exists bool
	if err := stores[0].db.QueryRowContext(ctx,
		`SELECT to_regclass('public.jobs') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Fatal("jobs table does not exist after OpenPostgres")
	}
}
