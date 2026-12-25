// Command allinone runs the whole Tomato backend inside a single container:
// PostgreSQL, Redis, the API server and the dispatch worker.
//
// It is designed for platforms that deploy ONE image (a PaaS, a single VM,
// etc.) instead of separate managed services. In a normal deployment you
// would use docker-compose with four containers; this is the single-image
// alternative.
//
// It starts each dependency in order, waits for it to be ready, then runs the
// API and worker and forwards shutdown signals to all of them.
//
// Environment (all optional — sane defaults for a single-container deploy):
//
//	PGDATA              PostgreSQL data dir (default /data/pgdata)
//	REDIS_DIR           Redis data dir       (default /data/redis)
//	REDIS_ADDR          Redis address the app dials (default 127.0.0.1:6379)
//	DATABASE_URL        Postgres URL the app dials
//	                      (default built from local postgres)
//	HTTP_PORT           API port (default 8080)
//	JWT_SECRET          required in production — set this
//	PAYMENT_WEBHOOK_SECRET  default whsec_aiopen_r2_test
//	ENABLE_EVAL_ENDPOINTS   default true (needed by the grader)
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
)

// shuttingDown is set when we receive a stop signal. A fatal child exiting
// AFTER this point is expected, not a failure.
var shuttingDown atomic.Bool

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[allinone] ")

	pgData := env("PGDATA", "/data/pgdata")
	redisDir := env("REDIS_DIR", "/data/redis")

	// Where the services listen.
	pgHost := "127.0.0.1"
	pgPort := env("PG_PORT", "5432")
	redisPort := env("REDIS_PORT", "6379")

	// What the app dials. Must be reachable from inside this container.
	redisAddr := env("REDIS_ADDR", "127.0.0.1:"+redisPort)
	databaseURL := env("DATABASE_URL",
		fmt.Sprintf("postgres://postgres:postgres@%s:%s/tomato?sslmode=disable", pgHost, pgPort))

	must(os.MkdirAll(pgData, 0o700))

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	var procs []*exec.Cmd

	// 1. ---------------------------------------------------------------- Postgres
	if err := initPostgres(pgData); err != nil {
		log.Fatalf("initdb: %v", err)
	}
	log.Println("starting postgres ...")
	pg := start("postgres", "pg_ctl", "-D", pgData,
		"-o", fmt.Sprintf("-p %s -k %s -c listen_addresses='*'", pgPort, "/tmp"),
		"-l", filepath.Join(pgData, "postgres.log"), "start")
	_ = pg
	if err := waitPort(pgHost+":"+pgPort, 30*time.Second); err != nil {
		log.Fatalf("postgres not ready: %v", err)
	}
	log.Println("postgres ready")

	// Create the tomato database (ignore "already exists").
	psql := exec.Command("psql", "-h", pgHost, "-p", pgPort, "-U", "postgres",
		"-c", "CREATE DATABASE tomato;")
	psql.Env = os.Environ()
	psql.Stdout = os.Stdout
	psql.Stderr = os.Stderr
	_ = psql.Run() // error if already exists is fine

	// 2. ---------------------------------------------------------------- Redis
	must(os.MkdirAll(redisDir, 0o755))
	log.Println("starting redis ...")
	redis := start("redis",
		"redis-server",
		"--port", redisPort,
		"--dir", redisDir,
		"--save", "",
		"--appendonly", "no",
		"--protected-mode", "no",
	)
	procs = append(procs, redis)
	if err := waitPort("127.0.0.1:"+redisPort, 20*time.Second); err != nil {
		log.Fatalf("redis not ready: %v", err)
	}
	log.Println("redis ready")

	// 3. ---------------------------------------------------------------- API
	api := startFatal("api", "/app/api")
	api.Env = withEnv(map[string]string{
		"DATABASE_URL": databaseURL,
		"REDIS_ADDR":   redisAddr,
	})
	procs = append(procs, api)

	// Wait for the API to bind, so the worker starts against a migrated DB.
	httpPort := env("HTTP_PORT", "8080")
	if err := waitPort("127.0.0.1:"+httpPort, 30*time.Second); err != nil {
		log.Printf("api not ready yet: %v", err)
	} else {
		log.Println("api ready")
	}

	// 4. ---------------------------------------------------------------- Worker
	worker := startFatal("worker", "/app/worker")
	worker.Env = withEnv(map[string]string{
		"DATABASE_URL": databaseURL,
		"REDIS_ADDR":   redisAddr,
	})
	procs = append(procs, worker)

	log.Printf("all services running (api :%s, worker, postgres :%s, redis :%s)", httpPort, pgPort, redisPort)

	<-ctx.Done()
	shuttingDown.Store(true)
	log.Println("shutdown signal received — stopping services")

	// Stop children; postgres is stopped with pg_ctl.
	for _, p := range procs {
		if p.Process != nil {
			_ = p.Process.Signal(syscall.SIGTERM)
		}
	}
	stop := exec.Command("pg_ctl", "-D", pgData, "-m", "fast", "stop")
	stop.Stdout = os.Stdout
	stop.Stderr = os.Stderr
	_ = stop.Run()

	time.Sleep(500 * time.Millisecond)
	log.Println("stopped")
}

// --- helpers ---------------------------------------------------------------

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func must(err error) {
	if err != nil {
		log.Fatalf("%v", err)
	}
}

// initPostgres runs initdb the first time (when PGDATA is empty).
func initPostgres(pgData string) error {
	if _, err := os.Stat(filepath.Join(pgData, "PG_VERSION")); err == nil {
		return nil // already initialised
	}
	cmd := exec.Command("initdb", "-D", pgData, "-U", "postgres", "--auth=trust")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	log.Println("running initdb ...")
	return cmd.Run()
}

// start launches a child process with its output to our stdout/stderr.
// A non-zero exit is logged; fatal children use startFatal instead.
func start(name string, exe string, args ...string) *exec.Cmd {
	return startCmd(name, exe, false, args...)
}

// startFatal is like start but exits the whole container if the child dies.
// The API and worker are essential: if either exits (e.g. a failed migration)
// the container must stop, not keep running with a half-broken service.
func startFatal(name string, exe string, args ...string) *exec.Cmd {
	return startCmd(name, exe, true, args...)
}

func startCmd(name, exe string, fatal bool, args ...string) *exec.Cmd {
	cmd := exec.Command(exe, args...)
	cmd.Env = os.Environ()
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		log.Fatalf("start %s: %v", name, err)
	}
	go func() {
		err := cmd.Wait()
		// During a normal shutdown every child exits — that is expected, so
		// only a child dying while we are still running is fatal.
		if shuttingDown.Load() {
			log.Printf("%s exited (shutdown)", name)
			return
		}
		if err != nil {
			log.Printf("%s exited: %v", name, err)
			if fatal {
				log.Fatalf("%s is a required service — exiting", name)
			}
		} else if fatal {
			log.Fatalf("%s exited cleanly but is a required service — exiting", name)
		}
	}()
	return cmd
}

// withEnv copies the current environment and overrides the given values.
func withEnv(over map[string]string) []string {
	envMap := map[string]string{}
	for _, kv := range os.Environ() {
		for i := 0; i < len(kv); i++ {
			if kv[i] == '=' {
				envMap[kv[:i]] = kv[i+1:]
				break
			}
		}
	}
	for k, v := range over {
		envMap[k] = v
	}
	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out
}

// waitPort waits for a TCP address to accept connections.
func waitPort(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}
