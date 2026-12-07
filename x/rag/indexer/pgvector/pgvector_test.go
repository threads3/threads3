package pgvector

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

func TestStoreContractPostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		s := &Store{DB: db, Table: "threads3_rag_contract", Collection: fmt.Sprintf("contract_%d", time.Now().UnixNano()), Dim: dim}
		_, _ = db.ExecContext(context.Background(), `DROP TABLE IF EXISTS threads3_rag_contract`)
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}
