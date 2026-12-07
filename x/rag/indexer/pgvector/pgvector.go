// Package pgvector is a PostgreSQL pgvector-backed rag Indexer and Retriever.
package pgvector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Store indexes documents in one PostgreSQL table. DB must use a driver that
// accepts text parameters for pgvector values (pgx and lib/pq both do).
type Store struct {
	DB         *sql.DB
	Table      string // default threads3_rag_documents
	Collection string // default default
	Dim        int
}

func (s *Store) table() string {
	if s.Table == "" {
		return "threads3_rag_documents"
	}
	return s.Table
}
func (s *Store) collection() string {
	if s.Collection == "" {
		return "default"
	}
	return s.Collection
}

var safeTable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// Ensure creates the table, validates its vector dimension and creates an HNSW index
// for dimensions pgvector can index (up to 2000); larger dimensions use exact scans.
func (s *Store) Ensure(ctx context.Context) error {
	if s.DB == nil {
		return errors.New("pgvector: nil database")
	}
	if s.Dim <= 0 || s.Dim > 16000 {
		return fmt.Errorf("pgvector: invalid dimension %d", s.Dim)
	}
	if !safeTable.MatchString(s.table()) {
		return errors.New("pgvector: unsafe table name")
	}
	if _, err := s.DB.ExecContext(ctx, `CREATE EXTENSION IF NOT EXISTS vector`); err != nil {
		return err
	}
	q := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (collection text NOT NULL, id text NOT NULL, document jsonb NOT NULL, embedding vector(%d) NOT NULL, PRIMARY KEY (collection, id))`, quoteIdent(s.table()), s.Dim)
	if _, err := s.DB.ExecContext(ctx, q); err != nil {
		return err
	}
	var typ string
	err := s.DB.QueryRowContext(ctx, `SELECT format_type(a.atttypid,a.atttypmod) FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relname=$1 AND a.attname='embedding'`, s.table()).Scan(&typ)
	if err != nil {
		return err
	}
	if want := fmt.Sprintf("vector(%d)", s.Dim); typ != want {
		return fmt.Errorf("pgvector: table %s embedding type %s, want %s", s.table(), typ, want)
	}
	if s.Dim <= 2000 {
		sum := sha256.Sum256([]byte(s.table()))
		index := "threads3_rag_hnsw_" + hex.EncodeToString(sum[:8])
		q = fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s USING hnsw (embedding vector_cosine_ops)`, quoteIdent(index), quoteIdent(s.table()))
		if _, err := s.DB.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func vectorString(v []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, x := range v {
		if i != 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%g", x)
	}
	b.WriteByte(']')
	return b.String()
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("pgvector: document/vector count mismatch")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := fmt.Sprintf(`INSERT INTO %s (collection,id,document,embedding) VALUES ($1,$2,$3,$4::vector) ON CONFLICT (collection,id) DO UPDATE SET document=excluded.document, embedding=excluded.embedding`, quoteIdent(s.table()))
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("pgvector: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("pgvector: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		raw, err := json.Marshal(d)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, q, s.collection(), d.ID, raw, vectorString(vecs[i])); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	q := fmt.Sprintf(`DELETE FROM %s WHERE collection=$1 AND id=$2`, quoteIdent(s.table()))
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, q, s.collection(), id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Retrieve implements rag.Retriever.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("pgvector: text and hybrid queries are not supported")
	}
	if len(q.Vector) == 0 {
		return nil, errors.New("pgvector: vector query required")
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	where := `collection=$1`
	args := []any{s.collection(), vectorString(q.Vector)}
	if len(q.Filter) != 0 {
		raw, _ := json.Marshal(q.Filter)
		where += ` AND document->'metadata' @> $3::jsonb`
		args = append(args, raw)
	}
	query := fmt.Sprintf(`SELECT document, embedding <=> $2::vector AS distance FROM %s WHERE %s ORDER BY embedding <=> $2::vector LIMIT %d`, quoteIdent(s.table()), where, k)
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hits []xrag.Hit
	for rows.Next() {
		var raw []byte
		var distance float64
		if err := rows.Scan(&raw, &distance); err != nil {
			return nil, err
		}
		var d xrag.Document
		if err := json.Unmarshal(raw, &d); err != nil {
			return nil, err
		}
		hits = append(hits, xrag.Hit{Document: d, Score: 1 - distance})
	}
	return hits, rows.Err()
}

var (
	_ xrag.Indexer   = (*Store)(nil)
	_ xrag.Retriever = (*Store)(nil)
)
