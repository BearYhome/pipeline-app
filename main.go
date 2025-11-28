package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	bufferSize   = 5
	flushTimeout = 5 * time.Second
)

func init() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	log.SetPrefix("[PIPELINE] ")
}

type RingBuffer struct {
	data  []int
	start int
	end   int
	size  int
	cap   int
}

func NewRingBuffer(capacity int) *RingBuffer {
	log.Printf("RingBuffer создан с ёмкостью %d", capacity)
	return &RingBuffer{
		data: make([]int, capacity),
		cap:  capacity,
	}
}

func (rb *RingBuffer) Add(value int) {
	if rb.size == rb.cap {
		log.Printf("Буфер переполнен → удаляем старое значение: %d", rb.data[rb.start])
		rb.start = (rb.start + 1) % rb.cap
		rb.size--
	}
	rb.data[rb.end] = value
	rb.end = (rb.end + 1) % rb.cap
	rb.size++
	log.Printf("Добавлено в буфер: %d (размер: %d/%d)", value, rb.size, rb.cap)
}

func (rb *RingBuffer) Flush() []int {
	if rb.size == 0 {
		log.Println("Флаш буфера: буфер пуст")
		return nil
	}

	result := make([]int, rb.size)
	for i := 0; i < rb.size; i++ {
		index := (rb.start + i) % rb.cap
		result[i] = rb.data[index]
	}
	log.Printf("Флаш буфера: отправлено %d значений → %v", len(result), result)

	rb.start = 0
	rb.end = 0
	rb.size = 0
	return result
}

func filterNegative(in <-chan int) <-chan int {
	out := make(chan int)
	log.Println("Запущен этап 1: фильтрация отрицательных чисел")

	go func() {
		defer func() {
			log.Println("Этап 1 завершён")
			close(out)
		}()
		for v := range in {
			if v >= 0 {
				log.Printf("Этап 1 → пропущено (неотрицательное): %d", v)
				out <- v
			} else {
				log.Printf("Этап 1 → отброшено (отрицательное): %d", v)
			}
		}
	}()
	return out
}

func filterNotDivBy3(in <-chan int) <-chan int {
	out := make(chan int)
	log.Println("Запущен этап 2: фильтрация чисел, НЕ кратных 3")

	go func() {
		defer func() {
			log.Println("Этап 2 завершён")
			close(out)
		}()
		for v := range in {
			if v == 0 || v%3 != 0 {
				log.Printf("Этап 2 → пропущено (не кратно 3 или 0): %d", v)
				out <- v
			} else {
				log.Printf("Этап 2 → отброшено (кратно 3): %d", v)
			}
		}
	}()
	return out
}

func bufferStage(in <-chan int) <-chan []int {
	out := make(chan []int)
	buffer := NewRingBuffer(bufferSize)

	log.Println("Запущен этап 3: буферизация с таймаутом флаша")

	go func() {
		ticker := time.NewTicker(flushTimeout)
		defer func() {
			ticker.Stop()
			if buffer.size > 0 {
				finalBatch := buffer.Flush()
				if finalBatch != nil {
					out <- finalBatch
				}
			}
			log.Println("Этап 3 завершён (горутина закрыта)")
			close(out)
		}()

		for {
			select {
			case v, ok := <-in:
				if !ok {
					log.Println("Входной канал закрыт → завершаем буферизацию")
					return
				}
				buffer.Add(v)
			case <-ticker.C:
				if buffer.size > 0 {
					out <- buffer.Flush()
				}
			}
		}
	}()
	return out
}

func readFromConsole() <-chan int {
	out := make(chan int)
	scanner := bufio.NewScanner(os.Stdin)

	log.Println("Источник данных: чтение из консоли запущено")

	go func() {
		defer func() {
			log.Println("Чтение из консоли завершено")
			close(out)
		}()
		fmt.Println("Введите целые числа (для завершения — Ctrl+C):")
		for scanner.Scan() {
			text := strings.TrimSpace(scanner.Text())
			if text == "" {
				continue
			}
			if num, err := strconv.Atoi(text); err == nil {
				log.Printf("Ввод принят: %d", num)
				out <- num
			} else {
				log.Printf("Ошибка ввода: '%s' — не число", text)
				fmt.Println("Неверный ввод, введите целое число.")
			}
		}
	}()
	return out
}

func consumer(in <-chan []int) {
	log.Println("Потребитель: начал приём батчей")
	for batch := range in {
		if len(batch) > 0 {
			log.Printf("Потребитель получил батч из %d элементов: %v", len(batch), batch)
			for _, v := range batch {
				fmt.Printf("Получены данные: %d\n", v)
			}
		}
	}
	log.Println("Потребитель завершил работу")
}

func main() {
	log.Println("=== ЗАПУСК ПАЙПЛАЙНА ===")

	source := readFromConsole()
	stage1 := filterNegative(source)
	stage2 := filterNotDivBy3(stage1)
	buffered := bufferStage(stage2)

	consumer(buffered)

	log.Println("=== ПАЙПЛАЙН ЗАВЕРШЁН ===")
}
