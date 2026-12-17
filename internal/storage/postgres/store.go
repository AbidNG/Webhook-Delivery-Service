package postgres

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/apple/webhook-delivery-service/internal/crypto"
	"github.com/apple/webhook-delivery-service/internal/domain"
	"github.com/apple/webhook-delivery-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound  = errors.New("record not found")
	ErrConflict  = errors.New("record conflict")
	ErrFenceLost = errors.New("delivery lease or fence token lost")
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MaxConns = 32
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

// RunMigrations applies all embedded SQL migrations sequentially.
func (s *Store) RunMigrations(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	if err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("read embedded migrations: %w", err)
	}

	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)

	for _, name := range files {
		var exists bool
		err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&exists)
		if err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if exists {
			continue
		}

		sqlBytes, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}

		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", name, err)
		}

		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("exec migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", name, err)
		}
	}

	return nil
}

func (s *Store) CreateCustomer(ctx context.Context, name string) (domain.Customer, string, error) {
	rawKey, keyHash, prefix, err := crypto.GenerateAPIKey()
	if err != nil {
		return domain.Customer{}, "", fmt.Errorf("generate api key: %w", err)
	}
	id := crypto.NewID("cust")

	var c domain.Customer
	err = s.pool.QueryRow(ctx, `
		INSERT INTO customers (id, name, api_key_hash, api_key_prefix)
		VALUES ($1, $2, $3, $4)
		RETURNING id, name, api_key_prefix, created_at
	`, id, name, keyHash, prefix).Scan(&c.ID, &c.Name, &c.APIKeyPrefix, &c.CreatedAt)
	if err != nil {
		return domain.Customer{}, "", fmt.Errorf("insert customer: %w", err)
	}
	return c, rawKey, nil
}

func (s *Store) GetCustomerByAPIKey(ctx context.Context, rawKey string) (*domain.Customer, error) {
	hash := crypto.HashAPIKey(rawKey)
	var c domain.Customer
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, api_key_prefix, created_at
		FROM customers
		WHERE api_key_hash = $1
	`, hash).Scan(&c.ID, &c.Name, &c.APIKeyPrefix, &c.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get customer by api key: %w", err)
	}
	return &c, nil
}

func (s *Store) GetCustomerByID(ctx context.Context, id string) (*domain.Customer, error) {
	var c domain.Customer
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, api_key_prefix, created_at
		FROM customers
		WHERE id = $1
	`, id).Scan(&c.ID, &c.Name, &c.APIKeyPrefix, &c.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get customer by id: %w", err)
	}
	return &c, nil
}

func (s *Store) ListCustomers(ctx context.Context) ([]domain.Customer, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, api_key_prefix, created_at
		FROM customers
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list customers: %w", err)
	}
	defer rows.Close()

	var customers []domain.Customer
	for rows.Next() {
		var c domain.Customer
		if err := rows.Scan(&c.ID, &c.Name, &c.APIKeyPrefix, &c.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan customer: %w", err)
		}
		customers = append(customers, c)
	}
	return customers, rows.Err()
}

type CreateEndpointParams struct {
	CustomerID  string
	URL         string
	Description string
	EventTypes  []string
	MaxRetries  int
	TimeoutMS   int
	Secret      string
}

func (s *Store) CreateEndpoint(ctx context.Context, p CreateEndpointParams) (domain.Endpoint, error) {
	secret := p.Secret
	if secret == "" {
		var err error
		secret, err = crypto.GenerateWebhookSecret()
		if err != nil {
			return domain.Endpoint{}, fmt.Errorf("generate secret: %w", err)
		}
	}
	if p.EventTypes == nil {
		p.EventTypes = []string{}
	}
	if p.MaxRetries <= 0 {
		p.MaxRetries = 5
	}
	if p.TimeoutMS <= 0 {
		p.TimeoutMS = 5000
	}

	id := crypto.NewID("ep")
	var ep domain.Endpoint
	err := s.pool.QueryRow(ctx, `
		INSERT INTO endpoints (id, customer_id, url, description, secret, event_types, max_retries, timeout_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, customer_id, url, description, secret, event_types, is_active, max_retries, timeout_ms, next_seq, created_at, updated_at
	`, id, p.CustomerID, p.URL, p.Description, secret, p.EventTypes, p.MaxRetries, p.TimeoutMS).Scan(
		&ep.ID, &ep.CustomerID, &ep.URL, &ep.Description, &ep.Secret, &ep.EventTypes,
		&ep.IsActive, &ep.MaxRetries, &ep.TimeoutMS, &ep.NextSeq, &ep.CreatedAt, &ep.UpdatedAt,
	)
	if err != nil {
		return domain.Endpoint{}, fmt.Errorf("insert endpoint: %w", err)
	}
	return ep, nil
}

func (s *Store) ListEndpoints(ctx context.Context, customerID string) ([]domain.Endpoint, error) {
	query := `
		SELECT id, customer_id, url, description, event_types, is_active, max_retries, timeout_ms, next_seq, created_at, updated_at
		FROM endpoints
	`
	var args []any
	if customerID != "" {
		query += ` WHERE customer_id = $1`
		args = append(args, customerID)
	}
	query += ` ORDER BY created_at DESC`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()

	var endpoints []domain.Endpoint
	for rows.Next() {
		var ep domain.Endpoint
		if err := rows.Scan(
			&ep.ID, &ep.CustomerID, &ep.URL, &ep.Description, &ep.EventTypes,
			&ep.IsActive, &ep.MaxRetries, &ep.TimeoutMS, &ep.NextSeq, &ep.CreatedAt, &ep.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan endpoint: %w", err)
		}
		endpoints = append(endpoints, ep)
	}
	return endpoints, rows.Err()
}

func (s *Store) GetEndpoint(ctx context.Context, customerID, endpointID string) (*domain.Endpoint, error) {
	query := `
		SELECT id, customer_id, url, description, secret, event_types, is_active, max_retries, timeout_ms, next_seq, created_at, updated_at
		FROM endpoints
		WHERE id = $1
	`
	args := []any{endpointID}
	if customerID != "" {
		query += ` AND customer_id = $2`
		args = append(args, customerID)
	}
	var ep domain.Endpoint
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&ep.ID, &ep.CustomerID, &ep.URL, &ep.Description, &ep.Secret, &ep.EventTypes,
		&ep.IsActive, &ep.MaxRetries, &ep.TimeoutMS, &ep.NextSeq, &ep.CreatedAt, &ep.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get endpoint: %w", err)
	}
	return &ep, nil
}

type UpdateEndpointParams struct {
	URL         *string
	Description *string
	EventTypes  []string
	HasEventTypes bool
	IsActive    *bool
	MaxRetries  *int
	TimeoutMS   *int
}

func (s *Store) UpdateEndpoint(ctx context.Context, customerID, endpointID string, p UpdateEndpointParams) (*domain.Endpoint, error) {
	ep, err := s.GetEndpoint(ctx, customerID, endpointID)
	if err != nil {
		return nil, err
	}

	if p.URL != nil {
		ep.URL = *p.URL
	}
	if p.Description != nil {
		ep.Description = *p.Description
	}
	if p.HasEventTypes {
		if p.EventTypes == nil {
			ep.EventTypes = []string{}
		} else {
			ep.EventTypes = p.EventTypes
		}
	}
	if p.IsActive != nil {
		ep.IsActive = *p.IsActive
	}
	if p.MaxRetries != nil && *p.MaxRetries > 0 {
		ep.MaxRetries = *p.MaxRetries
	}
	if p.TimeoutMS != nil && *p.TimeoutMS > 0 {
		ep.TimeoutMS = *p.TimeoutMS
	}

	err = s.pool.QueryRow(ctx, `
		UPDATE endpoints
		SET url = $1, description = $2, event_types = $3, is_active = $4, max_retries = $5, timeout_ms = $6, updated_at = NOW()
		WHERE id = $7 AND customer_id = $8
		RETURNING updated_at
	`, ep.URL, ep.Description, ep.EventTypes, ep.IsActive, ep.MaxRetries, ep.TimeoutMS, ep.ID, ep.CustomerID).Scan(&ep.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("update endpoint: %w", err)
	}
	ep.Secret = ""
	return ep, nil
}

func (s *Store) DeleteEndpoint(ctx context.Context, customerID, endpointID string) error {
	cmd, err := s.pool.Exec(ctx, `DELETE FROM endpoints WHERE id = $1 AND customer_id = $2`, endpointID, customerID)
	if err != nil {
		return fmt.Errorf("delete endpoint: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
