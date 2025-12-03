package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	Database               string = "test"
	DatabaseContainerImage string = "postgres:16-alpine"
	DatabaseUser           string = "user"
	DatabasePassword       string = "password"

	DatabasePoolMaxConcurrency int = 50
)

type DB struct {
	pool *pgxpool.Pool
}

func (db *DB) InitializeTable(ctx context.Context) error {
	queries := []string{
		"CREATE TABLE IF NOT EXISTS main (CONTENT JSONB)",
		"TRUNCATE TABLE main",
		"INSERT INTO main(CONTENT) VALUES ('{}')",
	}

	for _, q := range queries {
		if _, err := db.pool.Exec(ctx, q); err != nil {
			return fmt.Errorf("setup failed '%s': %w", q, err)
		}
	}
	return nil
}

func (db *DB) AppendContent(key, value string) error {
	query := "UPDATE main SET CONTENT = jsonb_insert(content, $1, to_jsonb($2::text))"
	_, err := db.pool.Exec(context.Background(), query, []string{key}, value)

	if err != nil {
		return fmt.Errorf("failed to append content: %w", err)
	}
	return nil
}

func (db *DB) Content() (map[string]string, error) {
	var content string

	query := "SELECT CONTENT FROM main LIMIT 1"
	err := db.pool.QueryRow(context.Background(), query).Scan(&content)
	if err != nil {
		return nil, fmt.Errorf("failed to get content: %w", err)
	}

	var result map[string]string
	if err = json.Unmarshal([]byte(content), &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal content: %w", err)
	}

	return result, nil
}

func NewDB() (*DB, error) {
	container, err := newDBContainer()
	if err != nil {
		return nil, err
	}

	connectionString, err := container.ConnectionString(context.Background(), "sslmode=disable")
	if err != nil {
		return nil, fmt.Errorf("can't get postgresql connection string: %w", err)
	}

	config, err := pgxpool.ParseConfig(connectionString)
	if err != nil {
		return nil, fmt.Errorf("failed to parse pool config: %w", err)
	}

	config.MaxConns = int32(DatabasePoolMaxConcurrency)

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("failed to create pool: %w", err)
	}

	return &DB{pool: pool}, nil
}

func newDBContainer() (*postgres.PostgresContainer, error) {
	container, err := postgres.Run(context.Background(),
		DatabaseContainerImage,
		postgres.WithDatabase(Database),
		postgres.WithUsername(DatabaseUser),
		postgres.WithPassword(DatabasePassword),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(5*time.Second),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to run postgresql container: %w", err)
	}

	return container, err
}
