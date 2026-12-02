package queue

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Необходимо реализовать систему обработки метрик на Go.

// В системе есть 10 воркеров, каждый из которых обрабатывает одну метрику за 30-70 секунд.

// Метрики поступают в систему каждые 5 секунд, то есть в среднем 12 метрик в минуту.
// Для передачи метрик используется небуферизованный канал.

// metrics 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15
// workers 1 2 3 4 5 6 7 8 9 10       1  2  3

var (
	minT              = 30
	maxT              = 70
	workersCount      = 10
	metricsTickerTime = 5 * time.Second
)

type MetricsI interface {
	Do()
}

type Metrics struct {
	ID int
}

func (t *Metrics) Do() {
	fmt.Printf("started processing metrics id:%d\n", t.ID)
	time.Sleep(time.Duration(minT+rand.Intn(maxT-minT+1)) * time.Second)
	fmt.Printf("finished processing metrics id:%d\n", t.ID)
}

func processMetrics() {
	in := make(chan MetricsI)

	//producer
	go func() {
		defer close(in)

		ticker := time.NewTicker(metricsTickerTime)
		defer ticker.Stop()

		for id := range 100 {
			select {
			case <-ticker.C:
				in <- &Metrics{ID: id + 1}
				fmt.Printf("produced metrics id:%d\n", id+1)
			}
		}
	}()

	//workers
	metricsCh := make(chan MetricsI, 1)
	var wg sync.WaitGroup
	for range workersCount {
		wg.Go(func() {
			for m := range metricsCh {
				m.Do()
			}
		})
	}

	//coordinator
	go func() {
		defer close(metricsCh)

		for m := range in {
			//пытаемся положить новую метрику в буферизированный канал
			select {
			case metricsCh <- m:
				continue
			default:
			}

			//если канал уже занят или освободившийся воркер успел перехватить метрику,
			//то мы освобождаем канал или идём дальше, чтобы заполнить новым значением
			select {
			case <-metricsCh:
			default:
			}

			//с помощью предыдущего select мы убедились что канал пустой, поэтому можно
			//спокойно записать в него новое значение, так как других отправителей нет
			metricsCh <- m
		}
	}()

	wg.Wait()
}
