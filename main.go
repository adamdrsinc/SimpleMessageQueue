package main

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

type Message struct {
	ID   string
	Body string
}

type inFlightMsg struct {
	msg      Message
	deadline time.Time
}

type AckQueue struct {
	mutex    sync.Mutex
	pending  []Message
	inFlight map[string]inFlightMsg
	timeout  time.Duration
}

func NewAckQueue(timeout time.Duration) *AckQueue {
	return &AckQueue{
		inFlight: make(map[string]inFlightMsg),
		timeout:  timeout,
	}
}

func (q *AckQueue) Publish(msg Message) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	q.pending = append(q.pending, msg)
}

func (q *AckQueue) Receive() (Message, bool) {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	q.RefreshExpired()

	if len(q.pending) == 0 {
		return Message{}, false
	}

	msg := q.pending[0]
	q.pending = q.pending[1:]
	q.inFlight[msg.ID] = inFlightMsg{msg: msg, deadline: time.Now().Add(q.timeout)}
	return msg, true
}

func (q *AckQueue) Complete(id string) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	delete(q.inFlight, id)
}

func (q *AckQueue) RefreshExpired() {
	now := time.Now()
	for id, fMsg := range q.inFlight {
		if now.After(fMsg.deadline) {
			q.pending = append(q.pending, fMsg.msg)
			delete(q.inFlight, id)
		}
	}
}

func producer(q *AckQueue, wg *sync.WaitGroup) {
	defer wg.Done()

	for inc := range 20 {
		q.Publish(Message{fmt.Sprintf("%d", inc), fmt.Sprintf("Message from ID %d", inc)})
		inc++

		time.Sleep(100 * time.Millisecond)
	}
}

func consumer(q *AckQueue, wg *sync.WaitGroup, done <-chan struct{}) {
	defer wg.Done()

	for {
		select {
		case <-done:
			return
		default:
		}

		msg, ok := q.Receive()
		if !ok {
			continue
		}

		fmt.Println("processing message", msg.ID)

		//Here would go events defining success
		success := coinFlip()

		if success {
			q.Complete(msg.ID)
			fmt.Println("Finished message", msg.ID, msg.Body)
		}
	}
}

func main() {
	queue := NewAckQueue(100)

	wg := &sync.WaitGroup{}
	wg.Add(5)

	go producer(queue, wg)
	go producer(queue, wg)
	go producer(queue, wg)
	go consumer(queue, wg, nil)
	go consumer(queue, wg, nil)

	wg.Wait()
}

func coinFlip() bool {
	randNum := rand.Float32()
	return randNum < 0.8
}
