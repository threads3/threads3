package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/threads3/threads3/assets"
)

func TestAssetSQLStorePostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	t.Cleanup(func() { db.Close() })
	testAssetStore(t, ctx, db, assets.SQLPostgres)
}

func testAssetStore(t *testing.T, ctx context.Context, db *sql.DB, dialect assets.SQLDialect) {
	t.Helper()
	s, err := assets.NewSQLStore(ctx, db, dialect)
	if err != nil {
		t.Fatal(err)
	}
	put := func(data string) assets.Asset {
		return assets.Asset{Kind: "prompt", Name: "system", MediaType: "text/plain", Data: []byte(data), Metadata: map[string]string{"owner": "test"}}
	}
	r1, err := s.Put(ctx, put("one"), "first")
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.Put(ctx, put("two"), "second")
	if err != nil {
		t.Fatal(err)
	}
	if r1.Version != "1" || r2.Version != "2" {
		t.Fatalf("versions = %q %q", r1.Version, r2.Version)
	}
	if err := s.Label(ctx, r1, "prod"); err != nil {
		t.Fatal(err)
	}
	prod, err := s.ResolveLabel(ctx, "prompt", "system", "prod")
	if err != nil || prod != r1 {
		t.Fatalf("prod = %v, %v", prod, err)
	}
	got, err := s.Get(ctx, r1)
	if err != nil || string(got.Data) != "one" || got.Metadata["owner"] != "test" {
		t.Fatalf("get = %#v, %v", got, err)
	}
	h, err := s.History(ctx, "prompt", "system")
	if err != nil || len(h) != 2 || h[0].Ref != r2 || h[1].Ref != r1 {
		t.Fatalf("history = %#v, %v", h, err)
	}
	if _, err := s.Get(ctx, assets.Ref{Kind: "prompt", Name: "system", Version: "2", Digest: r1.Digest}); !errors.Is(err, assets.ErrNotFound) {
		t.Fatalf("digest mismatch err = %v", err)
	}

	errs := make(chan error, 8)
	for i := range 8 {
		go func() {
			_, err := s.Put(ctx, assets.Asset{Kind: "prompt", Name: "concurrent", Data: []byte{byte(i)}}, "put")
			errs <- err
		}()
	}
	for range 8 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	h, err = s.History(ctx, "prompt", "concurrent")
	if err != nil || len(h) != 8 {
		t.Fatalf("concurrent history len = %d, %v", len(h), err)
	}
}
