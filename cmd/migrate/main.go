// Command migrate applies pending SQL migrations and exits.
//
// The API also runs migrations at startup; this command exists so database
// schema can be advanced (or rolled back) without starting the HTTP server,
// which is what `make migrate-up` / `make migrate-down` do.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/tomato/tomato/internal/config"
	"github.com/tomato/tomato/internal/database"
)

func main() {
	var (
		dir  = flag.String("dir", "migrations", "migrations directory")
		step = flag.Int("steps", 1, "number of migrations to roll back (down only)")
	)
	flag.Parse()

	down := false
	for _, a := range flag.Args() {
		if a == "down" {
			down = true
		}
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(log)

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db, err := database.Connect(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "database connection failed: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	if down {
		if err := downMigrations(ctx, db, *dir, *step); err != nil {
			fmt.Fprintf(os.Stderr, "rollback failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("rolled back %d migration(s)\n", *step)
		return
	}

	if err := db.Migrate(ctx, *dir); err != nil {
		fmt.Fprintf(os.Stderr, "migration failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("migrations applied")
}

func downMigrations(ctx context.Context, db *database.DB, dir string, steps int) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}

	var downs []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".down.sql") {
			downs = append(downs, e.Name())
		}
	}
	// Roll back newest first.
	sort.Sort(sort.Reverse(sort.StringSlice(downs)))

	applied := 0
	for _, name := range downs {
		if applied >= steps {
			break
		}
		version := strings.TrimSuffix(name, ".down.sql")

		var exists bool
		if err := db.Pool.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)`, version,
		).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			continue
		}

		sqlBytes, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}

		if err := db.WithTx(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx,
				`DELETE FROM schema_migrations WHERE version=$1`, version)
			return err
		}); err != nil {
			return err
		}
		applied++
	}
	return nil
}
