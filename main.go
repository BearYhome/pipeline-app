package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	bufferSize   = 5
	flushTimeout = 5 * time.Second
)

type RingBuffer struct {
	data  []int
	start int
	end   int
	size  int
	cap   int
}

func NewRingBuffer(capacity int) *RingBuffer {
	return &RingBuffer{
		data: make([]int, capacity),
		cap:  capacity,
	}
}

func (rb *RingBuffer) Add(value int) {
	if rb.size == rb.cap {
		rb.start = (rb.start + 1) % rb.cap
		rb.size--
	}
	rb.data[rb.end] = value
	rb.end = (rb.end + 1) % rb.cap
	rb.size++
}

func (rb *RingBuffer) Flush() []int {
	result := []int{}
	for i := 0; i < rb.size; i++ {
		index := (rb.start + i) % rb.cap
		result = append(result, rb.data[index])
	}
	rb.start = 0
	rb.end = 0
	rb.size = 0
	return result
}

func filterNegative(in <-chan int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for v := range in {
			if v >= 0 {
				out <- v
			}
		}
	}()
	return out
}

func filterNotDivBy3(in <-chan int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for v := range in {
			if v != 0 && v%3 == 0 {
				out <- v
			}
		}
	}()
	return out
}

func bufferStage(in <-chan int) <-chan []int {
	out := make(chan []int)
	buffer := NewRingBuffer(bufferSize)

	go func() {
		ticker := time.NewTicker(flushTimeout)
		defer func() {
			ticker.Stop()
			if buffer.size > 0 {
				out <- buffer.Flush()
			}
			close(out)
		}()

		for {
			select {
			case v, ok := <-in:
				if !ok {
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

// Источник данных
func readFromConsole() <-chan int {
	out := make(chan int)
	scanner := bufio.NewScanner(os.Stdin)

	go func() {
		defer close(out)
		fmt.Println("Введите целые числа:")
		for scanner.Scan() {
			text := strings.TrimSpace(scanner.Text())
			if num, err := strconv.Atoi(text); err == nil {
				out <- num
			} else {
				fmt.Println("Неверный ввод, введите целое число.")
			}
		}
	}()

	return out
}

func consumer(in <-chan []int) {
	for batch := range in {
		for _, v := range batch {
			fmt.Printf("Получены данные: %d\n", v)
		}
	}
}

func main() {
	source := readFromConsole()
	stage1 := filterNegative(source)
	stage2 := filterNotDivBy3(stage1)
	buffered := bufferStage(stage2)

	consumer(buffered)
}
