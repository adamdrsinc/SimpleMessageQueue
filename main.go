package main

import (
	"fmt"
	"sync"
	"time"
)

type Message struct {
	ID   string
	Body string
}

func producer(queue chan<- Message, wg *sync.WaitGroup) {
	defer wg.Done()

	for i := 0; i < 10; i++ {
		msg := Message{
			ID:   fmt.Sprintf("msg-%d", i),
			Body: fmt.Sprintf("body-%d", i),
		}

		queue <- msg
		fmt.Println("Produced:", msg.ID)
		time.Sleep(time.Second)
	}

	close(queue)
}

func consumer(queue <-chan Message, wg *sync.WaitGroup) {
	defer wg.Done()
	for msg := range queue {
		fmt.Println(fmt.Sprintf("Consumed: %s %s", msg.ID, msg.Body))
	}
}

func main() {
	queue := make(chan Message, 100)

	var wg sync.WaitGroup
	wg.Add(2)

	go producer(queue, &wg)
	go consumer(queue, &wg)

	wg.Wait()
}
