package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	requests  int64
	errors    int64
	bytesSent int64
}

func (m *Metrics) AddRequest(bytes int64, failed bool) {
	atomic.AddInt64(&m.requests, 1)
	atomic.AddInt64(&m.bytesSent, bytes)
	if failed {
		atomic.AddInt64(&m.errors, 1)
	}
}

func (m *Metrics) Snapshot() (int64, int64, int64) {
	return atomic.LoadInt64(&m.requests), atomic.LoadInt64(&m.errors), atomic.LoadInt64(&m.bytesSent)
}

type Logger struct {
	mu       sync.Mutex
	Messages []string
	MaxSize  int
}

func NewLogger(maxSize int) *Logger {
	return &Logger{
		Messages: make([]string, 0, maxSize),
		MaxSize:  maxSize,
	}
}

func (l *Logger) Log(msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.Messages) >= l.MaxSize {
		l.Messages = l.Messages[1:]
	}
	l.Messages = append(l.Messages, msg)
}

func (l *Logger) Count() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(len(l.Messages))
}

func (l *Logger) Snapshot() ([]string, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	messages := make([]string, len(l.Messages))
	copy(messages, l.Messages)
	return messages, int64(len(messages))
}

type UserDB struct {
	mu    sync.Mutex
	Users map[int]string
}

func NewUserDB() *UserDB {
	return &UserDB{
		Users: make(map[int]string),
	}
}

func (db *UserDB) Add(id int, name string) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.Users[id] = name
}

func (db *UserDB) Count() int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	return int64(len(db.Users))
}

func (db *UserDB) Snapshot() (map[int]string, int64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	users := make(map[int]string, len(db.Users))
	for k, v := range db.Users {
		users[k] = v
	}
	return users, int64(len(users))
}

type Server struct {
	Metrics *Metrics
	Logger  *Logger
	UserDB  *UserDB
}

type ServerSnapshot struct {
	Requests  int64
	Errors    int64
	BytesSent int64
	LogCount  int64
	UserCount int64
}

func (s *Server) Snapshot() ServerSnapshot {
	req, errs, bytes := s.Metrics.Snapshot()
	return ServerSnapshot{
		Requests:  req,
		Errors:    errs,
		BytesSent: bytes,
		LogCount:  s.Logger.Count(),
		UserCount: s.UserDB.Count(),
	}
}

func worker(id int, srv *Server, wg *sync.WaitGroup, ctx context.Context) {
	defer wg.Done()

	localRand := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)))

	for i := 0; i < 1000; i++ {
		select {
		case <-ctx.Done():
			srv.Logger.Log(fmt.Sprintf("worker=%d stopping early at iteration %d", id, i))
			return
		default:
		}

		bytes := int64(localRand.Intn(10000))
		failed := localRand.Intn(10) == 0

		srv.Metrics.AddRequest(bytes, failed)

		srv.Logger.Log(fmt.Sprintf("worker=%d request=%d", id, i))

		if localRand.Intn(20) == 0 {
			userID := localRand.Intn(1000)
			srv.UserDB.Add(userID, fmt.Sprintf("user-%d", userID))
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Millisecond):
		}
	}
}

func monitor(srv *Server, ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			snap := srv.Snapshot()
			fmt.Println("----- STATUS -----")
			fmt.Println("Requests :", snap.Requests)
			fmt.Println("Errors   :", snap.Errors)
			fmt.Println("Bytes    :", snap.BytesSent)
			fmt.Println("Logs     :", snap.LogCount)
			fmt.Println("Users    :", snap.UserCount)
			fmt.Println()

		case <-ctx.Done():
			fmt.Println("monitor shutting down")
			return
		}
	}
}

func runWorkers(srv *Server, ctx context.Context, workerCount int) {
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker(i, srv, &wg, ctx)
	}

	wg.Wait()
}

func main() {
	metrics := &Metrics{}
	logger := NewLogger(10000)
	userDB := NewUserDB()

	server := &Server{
		Metrics: metrics,
		Logger:  logger,
		UserDB:  userDB,
	}

	ctx, cancel := context.WithCancel(context.Background())

	go monitor(server, ctx)

	runWorkers(server, ctx, 10)

	cancel()

	done := make(chan struct{})
	go func() {
		time.Sleep(200 * time.Millisecond)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
	}

	snap := server.Snapshot()

	fmt.Println("===== FINAL =====")
	fmt.Println("Requests :", snap.Requests)
	fmt.Println("Errors   :", snap.Errors)
	fmt.Println("Bytes    :", snap.BytesSent)
	fmt.Println("Logs     :", snap.LogCount)
	fmt.Println("Users    :", snap.UserCount)

	if snap.LogCount > 0 {
		messages, _ := server.Logger.Snapshot()
		fmt.Printf("Sample messages: %v\n", messages[len(messages)-5:])
	}
}
