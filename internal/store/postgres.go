package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kushalk47/go-taskqueue/internal/job"
)

// Postgres is the production Store. Leasing uses FOR UPDATE SKIP LOCKED so
// concurrent workers (and server instances) never block on or double-lease
// the same rows.
type Postgres struct{ pool *pgxpool.Pool }

// NewPostgres returns a Store on pool. Run migrate.Up first.
func NewPostgres(pool *pgxpool.Pool) *Postgres { return &Postgres{pool: pool} }

var _ Store = (*Postgres)(nil)

const jobColumns = `id, queue, type, payload, priority, status, attempts, max_attempts, run_at,
	lease_token, lease_expires_at, worker_id, last_error, idempotency_key, trace_context, created_at, updated_at`

func scanJob(row pgx.Row) (*job.Job, error) {
	var (
		j       job.Job
		status  string
		expires *time.Time
		trace   []byte
	)
	err := row.Scan(&j.ID, &j.Queue, &j.Type, &j.Payload, &j.Priority, &status, &j.Attempts, &j.MaxAttempts,
		&j.RunAt, &j.LeaseToken, &expires, &j.WorkerID, &j.LastError, &j.IdempotencyKey, &trace,
		&j.CreatedAt, &j.UpdatedAt)
	if err != nil {
		return nil, err
	}
	j.Status = job.Status(status)
	if expires != nil {
		j.LeaseExpiresAt = *expires
	}
	if len(trace) > 0 {
		var m map[string]string
		if err := json.Unmarshal(trace, &m); err == nil && len(m) > 0 {
			j.TraceContext = m
		}
	}
	return &j, nil
}

func collect(rows pgx.Rows) ([]*job.Job, error) {
	defer rows.Close()
	var out []*job.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Insert implements Store.
func (p *Postgres) Insert(ctx context.Context, j *job.Job) (*job.Job, bool, error) {
	trace, err := json.Marshal(j.TraceContext)
	if err != nil {
		return nil, false, err
	}
	if j.TraceContext == nil {
		trace = []byte("{}")
	}
	payload := j.Payload
	if payload == nil {
		payload = []byte{}
	}
	tag, err := p.pool.Exec(ctx, `
		INSERT INTO jobs (id, queue, type, payload, priority, status, max_attempts, run_at,
		                  idempotency_key, trace_context, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)
		ON CONFLICT (queue, idempotency_key) WHERE idempotency_key <> '' DO NOTHING`,
		j.ID, j.Queue, j.Type, payload, j.Priority, string(j.Status), j.MaxAttempts, j.RunAt,
		j.IdempotencyKey, trace, j.CreatedAt)
	if err != nil {
		return nil, false, err
	}
	if tag.RowsAffected() == 1 {
		stored, err := p.Get(ctx, j.ID)
		return stored, true, err
	}
	stored, err := scanJob(p.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE queue = $1 AND idempotency_key = $2`, j.Queue, j.IdempotencyKey))
	if err != nil {
		return nil, false, err
	}
	return stored, false, nil
}

// Get implements Store.
func (p *Postgres) Get(ctx context.Context, id string) (*job.Job, error) {
	j, err := scanJob(p.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, job.ErrNotFound
	}
	return j, err
}

// Lease implements Store.
func (p *Postgres) Lease(ctx context.Context, lp LeaseParams) ([]*job.Job, error) {
	rows, err := p.pool.Query(ctx, `
		WITH picked AS (
			SELECT id FROM jobs
			WHERE queue = $1 AND status = 'pending' AND run_at <= $2
			ORDER BY priority DESC, run_at, created_at
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = 'leased',
		    attempts = j.attempts + 1,
		    lease_token = gen_random_uuid()::text,
		    lease_expires_at = $4,
		    worker_id = $5,
		    updated_at = $2
		FROM picked
		WHERE j.id = picked.id
		RETURNING `+prefixed("j", jobColumns),
		lp.Queue, lp.Now, lp.Limit, lp.Now.Add(lp.Duration), lp.WorkerID)
	if err != nil {
		return nil, err
	}
	return collect(rows)
}

// Settle implements Store.
func (p *Postgres) Settle(ctx context.Context, s Settlement) error {
	var status string
	var runAt *time.Time
	switch s.Outcome {
	case Succeed:
		status = string(job.Succeeded)
	case Retry:
		status = string(job.Scheduled)
		runAt = &s.RunAt
	case Kill:
		status = string(job.Dead)
	default:
		return job.ErrInvalid
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE jobs
		SET status = $3,
		    run_at = COALESCE($4, run_at),
		    lease_token = CASE WHEN $3 = 'succeeded' THEN lease_token ELSE '' END,
		    lease_expires_at = NULL,
		    last_error = CASE WHEN $5 <> '' THEN $5 ELSE last_error END,
		    updated_at = $6
		WHERE id = $1 AND lease_token = $2 AND status = 'leased'`,
		s.ID, s.Token, status, runAt, s.Error, s.Now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return job.ErrLeaseMismatch
	}
	return nil
}

// ExpiredLeases implements Store.
func (p *Postgres) ExpiredLeases(ctx context.Context, now time.Time, limit int) ([]*job.Job, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs
		WHERE status = 'leased' AND lease_expires_at <= $1
		ORDER BY lease_expires_at LIMIT $2`, now, limit)
	if err != nil {
		return nil, err
	}
	return collect(rows)
}

// ScheduledBefore implements Store.
func (p *Postgres) ScheduledBefore(ctx context.Context, cutoff time.Time, limit int) ([]string, error) {
	rows, err := p.pool.Query(ctx, `SELECT id FROM jobs WHERE status = 'scheduled' AND run_at <= $1
		ORDER BY run_at LIMIT $2`, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// Promote implements Store.
func (p *Postgres) Promote(ctx context.Context, ids []string, now time.Time) ([]string, error) {
	rows, err := p.pool.Query(ctx, `
		UPDATE jobs SET status = 'pending', updated_at = $2
		WHERE id = ANY($1) AND status = 'scheduled' AND run_at <= $2
		RETURNING queue`, ids, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var queues []string
	for rows.Next() {
		var q string
		if err := rows.Scan(&q); err != nil {
			return nil, err
		}
		queues = append(queues, q)
	}
	return queues, rows.Err()
}

// Stats implements Store.
func (p *Postgres) Stats(ctx context.Context) ([]QueueStats, error) {
	rows, err := p.pool.Query(ctx, `SELECT queue, status, count(*) FROM jobs GROUP BY queue, status ORDER BY queue`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []QueueStats
	idx := map[string]int{}
	for rows.Next() {
		var q, status string
		var n int64
		if err := rows.Scan(&q, &status, &n); err != nil {
			return nil, err
		}
		i, ok := idx[q]
		if !ok {
			i = len(out)
			idx[q] = i
			out = append(out, QueueStats{Queue: q})
		}
		switch job.Status(status) {
		case job.Scheduled:
			out[i].Scheduled = n
		case job.Pending:
			out[i].Pending = n
		case job.Leased:
			out[i].Leased = n
		case job.Succeeded:
			out[i].Succeeded = n
		case job.Dead:
			out[i].Dead = n
		}
	}
	return out, rows.Err()
}

// prefixed qualifies a comma-separated column list with a table alias.
func prefixed(alias, cols string) string {
	parts := strings.Split(cols, ",")
	for i, c := range parts {
		parts[i] = alias + "." + strings.TrimSpace(c)
	}
	return strings.Join(parts, ", ")
}
