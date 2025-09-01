package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestTaskQueue(t *testing.T) {
	queue := NewTaskQueue(5)

	// Тест добавления задачи
	task := &Task{ID: "test1", Payload: "test", MaxRetries: 3}
	err := queue.Enqueue(task)
	if err != nil {
		t.Errorf("Ошибка добавления: %v", err)
	}

	// Проверяем, что задача добавлена
	if queue.GetTask("test1") == nil {
		t.Error("Задача не найдена")
	}

	// Тест извлечения задачи
	dequeued := queue.Dequeue()
	if dequeued == nil || dequeued.ID != "test1" {
		t.Error("Задача не извлечена правильно")
	}

	// Тест обновления статуса
	queue.UpdateTaskStatus("test1", StatusRunning)
	if queue.GetTask("test1").Status != StatusRunning {
		t.Error("Статус не обновлен")
	}
}

func TestTaskProcessor(t *testing.T) {
	config := &Config{Workers: 2, QueueSize: 5}
	queue := NewTaskQueue(config.QueueSize)
	processor := NewTaskProcessor(config, queue)

	processor.Start()
	time.Sleep(50 * time.Millisecond)
	processor.Stop()
}

func TestServer(t *testing.T) {
	queue := NewTaskQueue(5)
	server := NewServer(queue)

	// Тест добавления задачи через HTTP
	task := Task{ID: "http-test", Payload: "test", MaxRetries: 3}
	body, _ := json.Marshal(task)

	req := httptest.NewRequest("POST", "/enqueue", bytes.NewBuffer(body))
	w := httptest.NewRecorder()
	server.handleEnqueue(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Ожидался код 200, получен %d", w.Code)
	}

	// Тест health check
	req = httptest.NewRequest("GET", "/healthz", nil)
	w = httptest.NewRecorder()
	server.handleHealth(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Health check вернул код %d", w.Code)
	}
}

// Тест конфигурации
func TestLoadConfig(t *testing.T) {
	origWorkers := os.Getenv("WORKERS")
	origQueueSize := os.Getenv("QUEUE_SIZE")
	defer func() {
		if origWorkers != "" {
			os.Setenv("WORKERS", origWorkers)
		} else {
			os.Unsetenv("WORKERS")
		}
		if origQueueSize != "" {
			os.Setenv("QUEUE_SIZE", origQueueSize)
		} else {
			os.Unsetenv("QUEUE_SIZE")
		}
	}()

	// Тест значений по умолчанию
	os.Unsetenv("WORKERS")
	os.Unsetenv("QUEUE_SIZE")
	config := loadConfig()

	if config.Workers != 4 || config.QueueSize != 64 {
		t.Error("Неверные значения по умолчанию")
	}

	// Тест пользовательских значений
	os.Setenv("WORKERS", "8")
	os.Setenv("QUEUE_SIZE", "128")
	config = loadConfig()

	if config.Workers != 8 || config.QueueSize != 128 {
		t.Error("Неверные пользовательские значения")
	}
}
