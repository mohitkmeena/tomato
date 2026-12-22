package payments

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// beginTx starts a transaction over anything satisfying DBTX that can begin.
// *pgxpool.Pool exposes BeginTx; a pgx.Tx is already transactional.
func beginTx(ctx context.Context, db DBTX) (pgx.Tx, error) {
	type txStarter interface {
		BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
	}
	if ts, ok := db.(txStarter); ok {
		return ts.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	}
	return nil, fmt.Errorf("database handle cannot start transactions")
}

func rollback(ctx context.Context, tx pgx.Tx) error {
	return tx.Rollback(ctx)
}

func commit(ctx context.Context, tx pgx.Tx) error {
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}
