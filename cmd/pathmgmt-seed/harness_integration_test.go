//go:build integration

package main

// The harness of the pathmgmt-seed integration test (ADR 0044): the seed's
// whole value is converging a REAL process-path-management, so the real
// ./cmd/pathmgmt entry point is built once (go build, a package main cannot
// be imported) and run as a subprocess, env-only, against testcontainers
// Postgres and Kafka (cmd/pathmgmt needs both to boot, ADR 0037). Postgres
// and Kafka are started once per package; every test gets its own EMPTY
// database, so every test starts from the fresh cluster the seed exists for.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	containerStartTimeout = 120 * time.Second
	serviceBootTimeout    = 90 * time.Second
	serviceStopTimeout    = 30 * time.Second
	servicePkg            = "github.com/claudioed/process-path-management/cmd/pathmgmt"
)

// shared is what TestMain provisions for the whole package.
var shared struct {
	binary   string // the built ./cmd/pathmgmt
	migDir   string // absolute path of ../../migrations
	pgAdmin  string // DSN of the Postgres container's admin database
	brokers  string
	pg       *tcpostgres.PostgresContainer
	kafka    *tckafka.KafkaContainer
	buildDir string
	dbSerial int
	dbMu     sync.Mutex
}

func TestMain(m *testing.M) {
	code := 1
	if err := setupShared(); err != nil {
		fmt.Fprintln(os.Stderr, "integration setup:", err)
	} else {
		code = m.Run()
	}
	shutdownShared()
	os.Exit(code)
}

func setupShared() error {
	var err error
	if shared.migDir, err = filepath.Abs("../../migrations"); err != nil {
		return err
	}
	if shared.buildDir, err = os.MkdirTemp("", "pathmgmt-seed-it-"); err != nil {
		return err
	}
	shared.binary = filepath.Join(shared.buildDir, "pathmgmt")
	build := exec.Command("go", "build", "-o", shared.binary, servicePkg)
	if out, err := build.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s: %w\n%s", servicePkg, err, out)
	}
	ctx, cancel := context.WithTimeout(context.Background(), containerStartTimeout)
	defer cancel()
	shared.pg, err = tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("postgres"), tcpostgres.WithUsername("seedit"), tcpostgres.WithPassword("seedit"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)))
	if err != nil {
		return fmt.Errorf("start postgres: %w", err)
	}
	if shared.pgAdmin, err = shared.pg.ConnectionString(ctx, "sslmode=disable"); err != nil {
		return fmt.Errorf("postgres dsn: %w", err)
	}
	shared.kafka, err = tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1",
		tckafka.WithClusterID(fmt.Sprintf("pathmgmt-seed-it-%d", time.Now().UnixNano())))
	if err != nil {
		return fmt.Errorf("start kafka: %w", err)
	}
	brokers, err := shared.kafka.Brokers(ctx)
	if err != nil {
		return fmt.Errorf("kafka brokers: %w", err)
	}
	shared.brokers = strings.Join(brokers, ",")
	return nil
}

func shutdownShared() {
	if shared.kafka != nil {
		_ = testcontainers.TerminateContainer(shared.kafka)
	}
	if shared.pg != nil {
		_ = testcontainers.TerminateContainer(shared.pg)
	}
	if shared.buildDir != "" {
		_ = os.RemoveAll(shared.buildDir)
	}
}

// freshDatabase creates an EMPTY database in the shared Postgres (the
// migrations insert no rows, ADR 0044) and returns its DSN.
func freshDatabase(t *testing.T) string {
	t.Helper()
	shared.dbMu.Lock()
	shared.dbSerial++
	name := fmt.Sprintf("seedit_%d", shared.dbSerial)
	shared.dbMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, shared.pgAdmin)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	u, err := url.Parse(shared.pgAdmin)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// freeAddr reserves a loopback port for the service's listener.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// realService is one running ./cmd/pathmgmt subprocess.
type realService struct {
	t      *testing.T
	base   string
	dbURL  string
	cmd    *exec.Cmd
	done   chan error
	output *syncBuffer
}

// syncBuffer collects the subprocess output for a failure message.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startRealService boots the real service on an empty database with nothing
// but the environment a deployment sets, waits for GET /readyz to answer 200,
// and stops it (SIGTERM, the way Kubernetes does) in t.Cleanup.
func startRealService(t *testing.T) *realService {
	t.Helper()
	addr := freeAddr(t)
	s := &realService{t: t, base: "http://" + addr, dbURL: freshDatabase(t), done: make(chan error, 1), output: &syncBuffer{}}
	s.cmd = exec.Command(shared.binary)
	s.cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"),
		"DATABASE_URL=" + s.dbURL,
		"MIGRATIONS_PATH=" + shared.migDir,
		"KAFKA_BROKERS=" + shared.brokers,
		"EVENT_PUBLISHER=kafka",
		"HTTP_ADDR=" + addr,
		"OUTBOX_RELAY_INTERVAL=1s",
		"LOG_LEVEL=warn",
	}
	s.cmd.Stdout, s.cmd.Stderr = s.output, s.output
	if err := s.cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", shared.binary, err)
	}
	go func() { s.done <- s.cmd.Wait() }()
	t.Cleanup(s.stop)

	deadline := time.Now().Add(serviceBootTimeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-s.done:
			s.done <- err
			t.Fatalf("pathmgmt exited while booting: %v\n%s", err, s.output)
		default:
		}
		if status, _ := s.try(http.MethodGet, "/readyz", nil, nil); status == http.StatusOK {
			return s
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("pathmgmt not ready on %s after %s\n%s", addr, serviceBootTimeout, s.output)
	return nil
}

func (s *realService) stop() {
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-s.done:
	case <-time.After(serviceStopTimeout):
		_ = s.cmd.Process.Kill()
		<-s.done
	}
}

// try performs one request; the status is -1 when the connection fails.
func (s *realService) try(method, path string, body []byte, headers map[string]string) (int, []byte) {
	req, err := http.NewRequestWithContext(context.Background(), method, s.base+path, bytes.NewReader(body))
	if err != nil {
		return -1, []byte(err.Error())
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return -1, []byte(err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

// call is try plus the documented status.
func (s *realService) call(method, path string, body []byte, want int) []byte {
	s.t.Helper()
	status, raw := s.try(method, path, body, nil)
	if status != want {
		s.t.Fatalf("%s %s = %d %s, want %d", method, path, status, raw, want)
	}
	return raw
}

// outboxRows counts the service's own outbox rows (ADR 0003): every change
// made through the API enqueues its events there, so a delta of zero proves
// nothing was written.
func (s *realService) outboxRows() int {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, s.dbURL)
	if err != nil {
		s.t.Fatal(err)
	}
	defer pool.Close()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events`).Scan(&n); err != nil {
		s.t.Fatalf("count outbox_events: %v", err)
	}
	return n
}
