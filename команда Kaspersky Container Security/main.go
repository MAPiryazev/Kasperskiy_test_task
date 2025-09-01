package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

type Task struct {
	ID         string     `json:"id"`
	Payload    string     `json:"payload"`
	MaxRetries int        `json:"max_retries"`
	Status     TaskStatus `json:"status"`
	Retries    int        `json:"retries"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

type TaskStatus string

const (
	StatusQueued  TaskStatus = "queued"
	StatusRunning TaskStatus = "running"
	StatusDone    TaskStatus = "done"
	StatusFailed  TaskStatus = "failed"
)

type Config struct {
	Workers   int
	QueueSize int
}

type TaskQueue struct {
	tasks    chan *Task
	mu       sync.RWMutex
	tasksMap map[string]*Task // для быстрого доступа к задачам по ID
}

type TaskProcessor struct {
	config  *Config
	queue   *TaskQueue
	workers int
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func loadConfig() *Config {
	workers := 4
	if w := os.Getenv("WORKERS"); w != "" {
		if parsed, err := strconv.Atoi(w); err == nil {
			workers = parsed
		} else {
			log.Println("Ошибка считывания WORKERS, установлено значение по умолчанию: ", workers)
		}
	}

	queueSize := 64
	if qs := os.Getenv("QUEUE_SIZE"); qs != "" {
		if parsed, err := strconv.Atoi(qs); err == nil {
			queueSize = parsed
		} else {
			log.Println("Ошибка считывания QUEUE_SIZE, установлено значение по умолчанию: ", queueSize)
		}
	}

	return &Config{
		Workers:   workers,
		QueueSize: queueSize,
	}
}

// NewTaskQueue создает новую очередь задач
func NewTaskQueue(size int) *TaskQueue {
	return &TaskQueue{
		tasks:    make(chan *Task, size),
		tasksMap: make(map[string]*Task),
	}
}

// Enqueue добавляет задачу в очередь
func (tq *TaskQueue) Enqueue(task *Task) error {
	tq.mu.Lock()
	defer tq.mu.Unlock()

	// Проверяем, не существует ли уже задача с таким ID
	if _, exists := tq.tasksMap[task.ID]; exists {
		return fmt.Errorf("задача с ID %s уже существует", task.ID)
	}

	// Инициализируем задачу
	task.Status = StatusQueued
	task.CreatedAt = time.Now()
	task.UpdatedAt = time.Now()
	task.Retries = 0

	// Добавляем в map для быстрого доступа
	tq.tasksMap[task.ID] = task

	// Отправляем в канал
	select {
	case tq.tasks <- task:
		return nil
	default:
		// Если очередь переполнена, удаляем из map и возвращаем ошибку
		delete(tq.tasksMap, task.ID)
		return fmt.Errorf("очередь заполнена")
	}
}

// Dequeue извлекает задачу из очереди
func (tq *TaskQueue) Dequeue() *Task {
	select {
	case task := <-tq.tasks:
		return task
	default:
		return nil
	}
}

// UpdateTaskStatus обновляет статус задачи
func (tq *TaskQueue) UpdateTaskStatus(taskID string, status TaskStatus) {
	tq.mu.Lock()
	defer tq.mu.Unlock()

	if task, exists := tq.tasksMap[taskID]; exists {
		task.Status = status
		task.UpdatedAt = time.Now()
	}
}

// GetTask возвращает задачу по ID
func (tq *TaskQueue) GetTask(taskID string) *Task {
	tq.mu.RLock()
	defer tq.mu.RUnlock()

	return tq.tasksMap[taskID]
}

// NewTaskProcessor создает новый обработчик задач
func NewTaskProcessor(config *Config, queue *TaskQueue) *TaskProcessor {
	ctx, cancel := context.WithCancel(context.Background())
	return &TaskProcessor{
		config:  config,
		queue:   queue,
		workers: config.Workers,
		ctx:     ctx,
		cancel:  cancel,
	}
}

// Start запускает обработчик задач
func (tp *TaskProcessor) Start() {
	for i := 0; i < tp.workers; i++ {
		tp.wg.Add(1)
		go tp.worker(i)
	}
	log.Printf("Запущено %d воркеров", tp.workers)
}

// Stop останавливает обработчик задач
func (tp *TaskProcessor) Stop() {
	log.Println("Остановка обработчика задач...")
	tp.cancel()
	tp.wg.Wait()
	log.Println("Обработчик задач остановлен")
}

func (tp *TaskProcessor) worker(id int) {
	defer tp.wg.Done()

	for {
		select {
		case <-tp.ctx.Done():
			log.Printf("Воркер %d останавливается", id)
			return
		default:
			task := tp.queue.Dequeue()
			if task == nil {
				// Если задач нет, ждем немного
				time.Sleep(100 * time.Millisecond)
				continue
			}

			tp.processTask(task, id)
		}
	}
}

// processTask обрабатывает одну задачу
func (tp *TaskProcessor) processTask(task *Task, workerID int) {
	log.Printf("Воркер %d обрабатывает задачу %s", workerID, task.ID)

	// Обновляем статус на running
	tp.queue.UpdateTaskStatus(task.ID, StatusRunning)

	processingTime := time.Duration(100+rand.Intn(401)) * time.Millisecond
	time.Sleep(processingTime)

	if rand.Float64() < 0.2 { // 20% вероятность ошибки
		tp.handleTaskFailure(task, workerID)
		return
	}

	// Успешная обработка
	tp.queue.UpdateTaskStatus(task.ID, StatusDone)
	log.Printf("Воркер %d завершил задачу %s", workerID, task.ID)
}

// handleTaskFailure обрабатывает неудачу задачи с экспоненциальным бэкоффом
func (tp *TaskProcessor) handleTaskFailure(task *Task, workerID int) {
	task.Retries++

	if task.Retries > task.MaxRetries {
		// Превышено максимальное количество попыток
		tp.queue.UpdateTaskStatus(task.ID, StatusFailed)
		log.Printf("Воркер %d: задача %s не выполнена после %d попыток", workerID, task.ID, task.Retries)
		return
	}

	backoffTime := time.Duration(1<<uint(task.Retries)) * time.Second
	jitter := time.Duration(workerID*100) * time.Millisecond
	totalDelay := backoffTime + jitter

	log.Printf("Воркер %d: задача %s не выполнена, повторная попытка через %v (попытка %d/%d)",
		workerID, task.ID, totalDelay, task.Retries, task.MaxRetries)

	// Возвращаем задачу в очередь через некоторое время
	go func() {
		time.Sleep(totalDelay)
		select {
		case tp.queue.tasks <- task:
			tp.queue.UpdateTaskStatus(task.ID, StatusQueued)
		case <-tp.ctx.Done():
			// Приложение завершается, не добавляем задачу обратно
		}
	}()
}

type Server struct {
	queue *TaskQueue
}

// NewServer создает новый HTTP сервер
func NewServer(queue *TaskQueue) *Server {
	return &Server{queue: queue}
}

// ServeHTTP обрабатывает все HTTP запросы
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/enqueue":
		s.handleEnqueue(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		s.handleHealth(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	var task Task
	if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if task.ID == "" {
		http.Error(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	if task.MaxRetries < 0 {
		http.Error(w, "MaxRetries must be non-negative", http.StatusBadRequest)
		return
	}

	if err := s.queue.Enqueue(&task); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{
		"status": "enqueued",
		"id":     task.ID,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "OK",
		"time":   time.Now().Format(time.RFC3339),
	})
}

func main() {
	config := loadConfig()
	log.Printf("Запуск с %d воркерами и размером очереди %d", config.Workers, config.QueueSize)

	queue := NewTaskQueue(config.QueueSize)
	processor := NewTaskProcessor(config, queue)

	processor.Start()

	server := &http.Server{
		Addr:    ":8080",
		Handler: NewServer(queue),
	}

	go func() {
		log.Printf("Запуск HTTP сервера на :8080")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// Ожидаем сигналы для graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	<-sigChan
	log.Println("Получен сигнал завершения, запуск плавного завершения работы...")

	// Останавливаем прием новых соединений
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Ошибка завершения HTTP сервера: %v", err)
	}

	// Останавливаем обработчик задач
	processor.Stop()

	log.Println("Приложение полностью остановлено")
}
