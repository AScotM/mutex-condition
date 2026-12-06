package main

import (
	"sync"
	"testing"
	"time"
)

func TestFIFO(t *testing.T) {
	q := NewQueue(2)
	q.Push(Task{ID: 1}, false)
	q.Push(Task{ID: 2}, false)
	if q.Push(Task{}, true) {
		t.Fatal("accepted full queue")
	}
	q.Close()
	for i := 1; i <= 2; i++ {
		v, ok := q.Pop()
		if !ok || v.ID != i {
			t.Fatal(v)
		}
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("not closed")
	}
}
func TestCloseWakes(t *testing.T) {
	q := NewQueue(1)
	q.Push(Task{}, false)
	done := make(chan bool, 1)
	go func() { done <- q.Push(Task{}, false) }()
	q.Close()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("accepted after close")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked")
	}
}
func TestLogger(t *testing.T) {
	l := NewLogger(2)
	l.Log("a")
	l.Log("b")
	l.Log("c")
	s := l.Snapshot()
	if len(s) != 2 || s[0] != "b" || s[1] != "c" {
		t.Fatal(s)
	}
}
func TestMetrics(t *testing.T) {
	m := &Metrics{users: make(map[int]string)}
	var w sync.WaitGroup
	for i := 0; i < 10; i++ {
		w.Add(1)
		go func() {
			defer w.Done()
			for j := 0; j < 100; j++ {
				m.Begin()
				m.Complete(10, false, time.Millisecond, -1)
				s := m.Snapshot()
				if s.Bytes != s.Requests*10 {
					t.Error("inconsistent snapshot")
				}
			}
		}()
	}
	w.Wait()
	if m.Snapshot().Requests != 1000 {
		t.Fatal("lost requests")
	}
}
func TestConcurrentQueue(t *testing.T) {
	q := NewQueue(3)
	done := make(chan int, 1)
	go func() {
		n := 0
		for {
			_, ok := q.Pop()
			if !ok {
				break
			}
			n++
		}
		done <- n
	}()
	for i := 0; i < 1000; i++ {
		if !q.Push(Task{ID: i}, false) {
			t.Fatal("push failed")
		}
	}
	q.Close()
	if <-done != 1000 {
		t.Fatal("lost tasks")
	}
}
