package worker_pool

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerPool_Submit(t *testing.T) {
	var counter int32
	pool := NewWorkerPool(3)

	for i := 0; i < 10; i++ {
		pool.Submit(func() {
			atomic.AddInt32(&counter, 1)
		})
	}

	pool.StopWait()

	if counter != 10 {
		t.Errorf("ожидалось 10, получили %d", counter)
	}
}

func TestWorkerPool_SubmitWait(t *testing.T) {
	var counter int32
	pool := NewWorkerPool(2)

	pool.SubmitWait(func() {
		atomic.AddInt32(&counter, 1)
	})

	if counter != 1 {
		t.Errorf("ожидалось 1, получили %d", counter)
	}

	pool.Stop()
}

func TestWorkerPool_Stop(t *testing.T) {
	var counter int32
	pool := NewWorkerPool(2)

	for i := 0; i < 100; i++ {
		pool.Submit(func() {
			time.Sleep(10 * time.Millisecond)
			atomic.AddInt32(&counter, 1)
		})
	}

	time.Sleep(20 * time.Millisecond)
	pool.Stop()

	if counter == 0 {
		t.Errorf("ожидалось, что хотя бы несколько задач будут выполнены, получили %d", counter)
	}
}

func TestWorkerPool_StopWait(t *testing.T) {
	var counter int32
	pool := NewWorkerPool(3)

	for i := 0; i < 10; i++ {
		pool.Submit(func() {
			time.Sleep(5 * time.Millisecond)
			atomic.AddInt32(&counter, 1)
		})
	}

	pool.StopWait()

	if counter != 10 {
		t.Errorf("ожидалось 10, получили %d", counter)
	}
}

func TestWorkerPool_SubmitAfterStop(t *testing.T) {
	var counter int32
	pool := NewWorkerPool(2)

	pool.Stop()

	pool.Submit(func() {
		atomic.AddInt32(&counter, 1)
	})

	if counter != 0 {
		t.Errorf("задача не должна была выполниться, получили %d", counter)
	}
}
