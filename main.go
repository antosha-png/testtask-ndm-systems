package main

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type waiter struct {
	ch chan string
}

type Queue struct {
	mu      sync.Mutex
	q       []string
	waiters []*waiter
}

func NewQueue() *Queue {
	return &Queue{
		q:       make([]string, 0),
		waiters: make([]*waiter, 0),
	}
}

func (q *Queue) Push(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters[0] = nil
		q.waiters = q.waiters[1:]

		w.ch <- msg
		return
	}

	q.q = append(q.q, msg)
}

func (q *Queue) Pop(timeout time.Duration) (string, bool) {
	q.mu.Lock()

	if len(q.q) > 0 {
		msg := q.q[0]
		q.q[0] = ""
		q.q = q.q[1:]
		q.mu.Unlock()

		return msg, true
	}

	if timeout <= 0 {
		q.mu.Unlock()
		return "", false
	}

	w := &waiter{
		ch: make(chan string, 1),
	}

	q.waiters = append(q.waiters, w)
	q.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-w.ch:
		return msg, true

	case <-timer.C:
		q.mu.Lock()
		removed := q.removeWaiter(w)
		q.mu.Unlock()

		if removed {
			return "", false
		}

		return <-w.ch, true
	}
}

func (q *Queue) removeWaiter(w *waiter) bool {
	for i, cur := range q.waiters {
		if cur == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return true
		}
	}

	return false
}

type Broker interface {
	Send(queueName string, msg string)
	Read(queueName string, timeout time.Duration) (string, bool)
}

type BrokerImpl struct {
	mu     sync.Mutex
	queues map[string]*Queue
}

func NewBrokerImpl() *BrokerImpl {
	return &BrokerImpl{
		queues: make(map[string]*Queue),
	}
}

func (b *BrokerImpl) Send(queueName string, msg string) {
	b.getQueue(queueName).Push(msg)
}

func (b *BrokerImpl) Read(queueName string, timeout time.Duration) (string, bool) {
	return b.getQueue(queueName).Pop(timeout)
}

func (b *BrokerImpl) getQueue(name string) *Queue {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[name]
	if !ok {
		q = NewQueue()
		b.queues[name] = q
	}

	return q
}

func main() {
	if len(os.Args) != 2 {
		os.Exit(1)
	}

	port := os.Args[1]
	if _, err := strconv.Atoi(port); err != nil {
		os.Exit(1)
	}

	broker := NewBrokerImpl()

	mux := http.NewServeMux()
	mux.HandleFunc("/", makeHandler(broker))

	if err := http.ListenAndServe(":"+port, mux); err != nil {
		os.Exit(1)
	}
}

func makeHandler(broker Broker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		queueName := strings.TrimPrefix(r.URL.Path, "/")
		if queueName == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		switch r.Method {
		case http.MethodPut:
			handlePut(w, r, broker, queueName)

		case http.MethodGet:
			handleGet(w, r, broker, queueName)

		default:
			w.Header().Set("Allow", "GET, PUT")
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

func handlePut(w http.ResponseWriter, r *http.Request, broker Broker, queueName string) {
	values, ok := r.URL.Query()["v"]
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	broker.Send(queueName, values[0])
	w.WriteHeader(http.StatusOK)
}

func handleGet(w http.ResponseWriter, r *http.Request, broker Broker, queueName string) {
	timeout, ok := parseTimeout(r)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	msg, ok := broker.Read(queueName, timeout)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	_, _ = w.Write([]byte(msg))
}

func parseTimeout(r *http.Request) (time.Duration, bool) {
	values, ok := r.URL.Query()["timeout"]
	if !ok {
		return 0, true
	}

	seconds, err := strconv.Atoi(values[0])
	if err != nil || seconds < 0 {
		return 0, false
	}

	return time.Duration(seconds) * time.Second, true
}
