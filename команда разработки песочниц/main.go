package main

import (
	"fmt"
	"sync"
	"sync/atomic"
)

type Pool interface {
	Submit(task func()) error
	Stop() error
}

type workerPool struct {
	workersAmount int
	taskQueue     chan func()
	wg            sync.WaitGroup
	isStopped     atomic.Bool
	hook          func()
}

func NewWorkerPool(workersAmount, queueSize int, hook func()) Pool {
	if workersAmount <= 0 {
		fmt.Printf("недопустимое значение количества воркеров, установлено: 1\n")
		workersAmount = 1
	}
	if queueSize < 0 {
		fmt.Printf("недопустимое значение размера очереди, установлено: 0\n")
		queueSize = 0
	}

	wp := &workerPool{
		workersAmount: workersAmount,
		taskQueue:     make(chan func(), queueSize),
		hook:          hook,
	}

	for i := 0; i < workersAmount; i++ {
		go wp.worker()
	}

	return wp
}

func (wp *workerPool) worker() {
	for task := range wp.taskQueue {
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Printf("перехвачена паника: %v\n", r)
				}
				if wp.hook != nil {
					wp.hook()
				}
				wp.wg.Done()
			}()
			task()
		}()
	}
}

func (wp *workerPool) Submit(task func()) error {
	if wp.isStopped.Load() {
		return fmt.Errorf("ошибка добавления задачи: воркер пул остановлен")
	}

	wp.wg.Add(1)
	select {
	case wp.taskQueue <- task:
		return nil
	default:
		wp.wg.Done()
		return fmt.Errorf("ошибка добавления задачи: очередь задач переполнена")
	}
}

func (wp *workerPool) Stop() error {
	if !wp.isStopped.CompareAndSwap(false, true) {
		return fmt.Errorf("ошибка остановки: воркер пул уже остановлен")
	}

	close(wp.taskQueue)
	wp.wg.Wait()
	return nil
}
