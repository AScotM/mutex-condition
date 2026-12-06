package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"
)

type Task struct {
	ID      int
	Created time.Time
}
type Queue struct {
	mu               sync.Mutex
	ready, space     *sync.Cond
	items            []Task
	head, size, peak int
	closed           bool
	waits, rejected  uint64
	waitTime         time.Duration
}

func NewQueue(capacity int) *Queue {
	q := &Queue{items: make([]Task, capacity)}
	q.ready = sync.NewCond(&q.mu)
	q.space = sync.NewCond(&q.mu)
	return q
}
func (q *Queue) Push(t Task, reject bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.size == len(q.items) && !q.closed {
		if reject {
			q.rejected++
			return false
		}
		start := time.Now()
		q.waits++
		q.space.Wait()
		q.waitTime += time.Since(start)
	}
	if q.closed {
		return false
	}
	q.items[(q.head+q.size)%len(q.items)] = t
	q.size++
	if q.size > q.peak {
		q.peak = q.size
	}
	q.ready.Signal()
	return true
}
func (q *Queue) Pop() (Task, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.size == 0 && !q.closed {
		q.ready.Wait()
	}
	if q.size == 0 {
		return Task{}, false
	}
	t := q.items[q.head]
	q.items[q.head] = Task{}
	q.head = (q.head + 1) % len(q.items)
	q.size--
	q.space.Signal()
	return t, true
}
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.ready.Broadcast()
	q.space.Broadcast()
}

type QueueStats struct {
	Depth, Capacity, Peak int
	Waits, Rejected       uint64
	WaitTime              time.Duration
}

func (q *Queue) Snapshot() QueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return QueueStats{q.size, len(q.items), q.peak, q.waits, q.rejected, q.waitTime}
}

type Logger struct {
	mu          sync.Mutex
	items       []string
	next, count int
}

func NewLogger(n int) *Logger { return &Logger{items: make([]string, n)} }
func (l *Logger) Log(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.items) == 0 {
		return
	}
	l.items[l.next] = s
	l.next = (l.next + 1) % len(l.items)
	if l.count < len(l.items) {
		l.count++
	}
}
func (l *Logger) Snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, l.count)
	for i := range out {
		out[i] = l.items[(l.next-l.count+i+len(l.items))%len(l.items)]
	}
	return out
}

type Metrics struct {
	mu                        sync.Mutex
	requests, failures, bytes uint64
	active, peak              int
	hist                      [64]uint64
	total, max                time.Duration
	users                     map[int]string
}
type Snapshot struct {
	Requests, Errors, Bytes  uint64
	Active, Peak, Users      int
	Mean, P50, P95, P99, Max time.Duration
	Queue                    QueueStats
	Goroutines               int
	HeapBytes                uint64
	GC                       uint32
	Elapsed                  time.Duration
	Rate                     float64
}

func (m *Metrics) Begin() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.active++
	if m.active > m.peak {
		m.peak = m.active
	}
}
func bucket(d time.Duration) int {
	n := uint64(d)
	i := 0
	for n > 1 && i < 63 {
		n >>= 1
		i++
	}
	return i
}
func (m *Metrics) Complete(bytes uint64, failed bool, d time.Duration, user int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.active--
	m.requests++
	if failed {
		m.failures++
	} else {
		m.bytes += bytes
	}
	m.hist[bucket(d)]++
	m.total += d
	if d > m.max {
		m.max = d
	}
	if user >= 0 {
		m.users[user] = fmt.Sprintf("user-%d", user)
	}
}
func percentile(h [64]uint64, n uint64, p float64) time.Duration {
	if n == 0 {
		return 0
	}
	target := uint64(float64(n) * p)
	if float64(target) < float64(n)*p {
		target++
	}
	var sum uint64
	for i, v := range h {
		sum += v
		if sum >= target {
			if i >= 62 {
				return time.Duration(1<<63 - 1)
			}
			return time.Duration((uint64(1) << (i + 1)) - 1)
		}
	}
	return 0
}
func (m *Metrics) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Snapshot{Requests: m.requests, Errors: m.failures, Bytes: m.bytes, Active: m.active, Peak: m.peak, Users: len(m.users), Max: m.max}
	if m.requests > 0 {
		s.Mean = m.total / time.Duration(m.requests)
	}
	s.P50 = percentile(m.hist, m.requests, .5)
	s.P95 = percentile(m.hist, m.requests, .95)
	s.P99 = percentile(m.hist, m.requests, .99)
	return s
}

type Config struct {
	Workers, Tasks, Capacity, Logs int
	Delay, Interval                time.Duration
	Seed                           int64
	Reject, Plain                  bool
	JSON, CSV                      string
}

func (c Config) Validate() error {
	if c.Workers < 1 || c.Workers > 256 || c.Tasks < 1 || c.Tasks > 10000000 || c.Capacity < 1 || c.Capacity > 1000000 || c.Logs < 0 || c.Logs > 100000 || c.Delay < 0 || c.Delay > time.Second || c.Interval < 100*time.Millisecond {
		return fmt.Errorf("configuration outside supported limits")
	}
	return nil
}
func worker(id int, c Config, q *Queue, m *Metrics, l *Logger, wg *sync.WaitGroup) {
	defer wg.Done()
	r := rand.New(rand.NewSource(c.Seed + int64(id)))
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		t, ok := q.Pop()
		if !ok {
			return
		}
		m.Begin()
		if c.Delay > 0 {
			timer.Reset(c.Delay)
			<-timer.C
		}
		failed := r.Intn(10) == 0
		user := -1
		if r.Intn(20) == 0 {
			user = r.Intn(1000)
		}
		m.Complete(uint64(r.Intn(10000)), failed, time.Since(t.Created), user)
		if c.Logs > 0 {
			l.Log(fmt.Sprintf("worker=%d task=%d failed=%t", id, t.ID, failed))
		}
	}
}
func collect(m *Metrics, q *Queue, start time.Time) Snapshot {
	s := m.Snapshot()
	s.Queue = q.Snapshot()
	s.Elapsed = time.Since(start)
	s.Rate = float64(s.Requests) / s.Elapsed.Seconds()
	var r runtime.MemStats
	runtime.ReadMemStats(&r)
	s.HeapBytes = r.HeapAlloc
	s.GC = r.NumGC
	s.Goroutines = runtime.NumGoroutine()
	return s
}
func bar(n, d int) string {
	out := ""
	for i := 0; i < 24; i++ {
		if d > 0 && i*d < n*24 {
			out += "█"
		} else {
			out += "░"
		}
	}
	return out
}
func display(s Snapshot, c Config, final bool) {
	accent, reset := "", ""
	if !c.Plain {
		accent = "\x1b[36m"
		reset = "\x1b[0m"
	}
	state := "RUNNING"
	if final {
		state = "FINAL"
	}
	fmt.Printf("\n%sMUTEX CONDITION / %s%s\n", accent, state, reset)
	fmt.Printf("%-24s %12d   %-18s %12.1f\n", "Completed", s.Requests, "Requests/sec", s.Rate)
	fmt.Printf("%-24s %12d   %-18s %12d\n", "Errors", s.Errors, "Bytes sent", s.Bytes)
	fmt.Printf("Queue   %s %d/%d (peak %d)\n", bar(s.Queue.Depth, s.Queue.Capacity), s.Queue.Depth, s.Queue.Capacity, s.Queue.Peak)
	fmt.Printf("Workers %s %d/%d\n", bar(s.Active, c.Workers), s.Active, c.Workers)
	fmt.Printf("Latency mean %s | p50 <= %s | p95 <= %s | p99 <= %s | max %s\n", s.Mean, s.P50, s.P95, s.P99, s.Max)
	fmt.Printf("Backpressure waits %d | wait time %s | rejected %d\n", s.Queue.Waits, s.Queue.WaitTime, s.Queue.Rejected)
	fmt.Printf("Heap %.2f MiB | GC %d | goroutines %d | users %d\n", float64(s.HeapBytes)/1048576, s.GC, s.Goroutines, s.Users)
}
func export(path string, write func(*os.File) error) error {
	f, e := os.Create(path)
	if e != nil {
		return e
	}
	e = write(f)
	ce := f.Close()
	if e != nil {
		return e
	}
	return ce
}
func run(ctx context.Context, c Config) error {
	q := NewQueue(c.Capacity)
	m := &Metrics{users: make(map[int]string)}
	l := NewLogger(c.Logs)
	start := time.Now()
	var workers, monitor sync.WaitGroup
	stop := make(chan struct{})
	monitor.Add(1)
	go func() {
		defer monitor.Done()
		ticker := time.NewTicker(c.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				display(collect(m, q, start), c, false)
			}
		}
	}()
	for i := 0; i < c.Workers; i++ {
		workers.Add(1)
		go worker(i, c, q, m, l, &workers)
	}
	cancelWatch := context.AfterFunc(ctx, q.Close)
	for i := 0; i < c.Tasks; i++ {
		if ctx.Err() != nil {
			break
		}
		q.Push(Task{i, time.Now()}, c.Reject)
	}
	q.Close()
	cancelWatch()
	workers.Wait()
	close(stop)
	monitor.Wait()
	s := collect(m, q, start)
	display(s, c, true)
	logs := l.Snapshot()
	if len(logs) > 5 {
		logs = logs[len(logs)-5:]
	}
	for _, line := range logs {
		fmt.Println(line)
	}
	if c.JSON != "" {
		if e := export(c.JSON, func(f *os.File) error { enc := json.NewEncoder(f); enc.SetIndent("", "  "); return enc.Encode(s) }); e != nil {
			return e
		}
	}
	if c.CSV != "" {
		if e := export(c.CSV, func(f *os.File) error {
			w := csv.NewWriter(f)
			if e := w.Write([]string{"requests", "errors", "bytes", "rate", "p99_ns", "queue_waits", "rejected"}); e != nil {
				return e
			}
			if e := w.Write([]string{strconv.FormatUint(s.Requests, 10), strconv.FormatUint(s.Errors, 10), strconv.FormatUint(s.Bytes, 10), fmt.Sprintf("%.3f", s.Rate), strconv.FormatInt(int64(s.P99), 10), strconv.FormatUint(s.Queue.Waits, 10), strconv.FormatUint(s.Queue.Rejected, 10)}); e != nil {
				return e
			}
			w.Flush()
			return w.Error()
		}); e != nil {
			return e
		}
	}
	return nil
}
func main() {
	var c Config
	flag.IntVar(&c.Workers, "workers", 10, "worker count")
	flag.IntVar(&c.Tasks, "tasks", 10000, "task count")
	flag.IntVar(&c.Capacity, "capacity", 256, "queue capacity")
	flag.IntVar(&c.Logs, "logs", 1024, "log capacity")
	flag.DurationVar(&c.Delay, "delay", time.Millisecond, "simulated service time")
	flag.DurationVar(&c.Interval, "interval", time.Second, "report interval")
	flag.Int64Var(&c.Seed, "seed", 42, "random seed per worker")
	flag.BoolVar(&c.Reject, "reject", false, "reject when queue full")
	flag.BoolVar(&c.Plain, "plain", false, "disable ANSI colors")
	flag.StringVar(&c.JSON, "json", "", "final JSON report")
	flag.StringVar(&c.CSV, "csv", "", "final CSV report")
	flag.Parse()
	if e := c.Validate(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if e := run(ctx, c); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
