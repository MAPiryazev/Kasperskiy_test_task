/*
Команда разработки решений для управления корпоративной защитой
Выполненное задание направлять по ссылке - https://box.kaspersky.com/u/d/dffa4ef2a42c4e7caecc/
Важно! Не забывайте указывать ваши фамилию и имя в названии файла.
Необходимо реализовать WorkerPool и проверить тестами.

package worker_pool

// WorkerPool — структура пула воркеров
type WorkerPool struct {
	// Здесь можно будет хранить очередь задач, каналы и т.д.
}

// NewWorkerPool — создаёт новый пул воркеров
func NewWorkerPool(workersAmount int) *WorkerPool {
	return &WorkerPool{}
}

// Submit — добавить задачу в пул для асинхронного выполнения
func (wp *WorkerPool) Submit(task func()) {
	// Реализация добавления задачи без ожидания
}

// SubmitWait — добавить задачу и дождаться её завершения
func (wp *WorkerPool) SubmitWait(task func()) {
	// Реализация добавления задачи с ожиданием завершения
}

// Stop — остановить пул, дождаться выполнения только тех задач, которые уже запущены
func (wp *WorkerPool) Stop() {
	// Реализация остановки
}

// StopWait — остановить пул, дождаться выполнения всех задач, включая те, которые ещё не начались
func (wp *WorkerPool) StopWait() {
	// Реализация полной остановки с ожиданием завершения всех задач
}

*/

package worker_pool

import (
	"fmt"
	"sync"
	"sync/atomic"
)

type WorkerPool struct {
	workersAmount int
	tasks         chan func()
	wg            sync.WaitGroup
	isStopped     atomic.Bool
	stopWait      atomic.Bool
}

func NewWorkerPool(workersAmount int) *WorkerPool {
	if workersAmount <= 0 {
		workersAmount = 1
		fmt.Printf("недопустимое значение количества воркеров, установлено: %d\n", workersAmount)
	}

	pool := &WorkerPool{
		workersAmount: workersAmount,
		tasks:         make(chan func(), 100),
	}

	for i := 0; i < workersAmount; i++ {
		go pool.worker()
	}

	return pool
}

func (pool *WorkerPool) worker() {
	for task := range pool.tasks {
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Printf("перехвачена паника: %v\n", r)
				}
				pool.wg.Done()
			}()
			task()
		}()
	}
}

func (pool *WorkerPool) Submit(task func()) {
	if pool.isStopped.Load() {
		fmt.Println("воркер пул был остановлен, задача не добавлена")
		return
	}

	pool.wg.Add(1)

	select {
	case pool.tasks <- task:
	default:
		fmt.Println("очередь задач переполнена, задача проигнорирована")
		pool.wg.Done()
	}
}

func (pool *WorkerPool) SubmitWait(task func()) {
	done := make(chan struct{})
	pool.Submit(func() {
		defer close(done)
		task()
	})
	<-done
}

func (pool *WorkerPool) Stop() {
	if !pool.isStopped.CompareAndSwap(false, true) {
		fmt.Println("воркер пул уже остановлен, Stop проигнорирован")
		return
	}
	close(pool.tasks)
	pool.wg.Wait()
}

func (pool *WorkerPool) StopWait() {
	if !pool.stopWait.CompareAndSwap(false, true) {
		fmt.Println("воркер пул уже остановлен, StopWait проигнорирован")
		return
	}

	pool.wg.Wait()
	close(pool.tasks)
}
