// etl_pipeline.go
//
//
//   genWeb   ─ normalize ─┐
//                         ├─ merge ─ Event ── batch(size + timeout) ─ consume
//   genApp   ─ normalize ─┘

package main

import (
	"context"
	"log"
	"math/rand"
	"strconv"
	"time"
)

// --- Структуры источников: разная форма, близкий смысл ---

type WebEvent struct {
	SessionID string
	URL       string
	TS        int64 // unix seconds
}

type AppEvent struct {
	DeviceID  string
	Screen    string
	EventTime time.Time
}

// --- Общий нормализованный вид ---

type Event struct {
	Source string // web      | app
	UserID string // sessions | device
	Action string // url      | screen
	At     time.Time
}

// --- Генераторы ---

func genWeb(ctx context.Context, every time.Duration) <-chan WebEvent {
	out := make(chan WebEvent)
	go func() {
		defer close(out)
		t := time.NewTicker(every)
		defer t.Stop()
		i := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				i++
				ev := WebEvent{
					SessionID: "web-" + strconv.Itoa(i),
					URL:       "/p/" + strconv.Itoa(rand.Intn(5)),
					TS:        time.Now().Unix(),
				}

				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out
}

func genApp(ctx context.Context, every time.Duration) <-chan AppEvent {
	out := make(chan AppEvent)
	go func() {
		defer close(out)
		t := time.NewTicker(every)
		defer t.Stop()
		i := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				i++
				ev := AppEvent{
					DeviceID:  "dev-" + strconv.Itoa(i),
					Screen:    "screen_" + strconv.Itoa(rand.Intn(5)),
					EventTime: time.Now(),
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out
}

func normalizeWeb(ctx context.Context, in <-chan WebEvent) <-chan Event {
	out := make(chan Event)

	go func() {
		defer close(out)

		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-in:
				if !ok {
					return
				}

				normalized := Event{
					Source: "web",
					UserID: ev.SessionID,
					Action: ev.URL,
					At:     time.Unix(ev.TS, 0),
				}

				select {
				case <-ctx.Done():
					return
				case out <- normalized:
				}
			}
		}
	}()

	return out
}

func normalizeApp(ctx context.Context, in <-chan AppEvent) <-chan Event {
	out := make(chan Event)

	go func() {
		defer close(out)

		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-in:
				if !ok {
					return
				}

				normalized := Event{
					Source: "app",
					UserID: ev.DeviceID,
					Action: ev.Screen,
					At:     ev.EventTime,
				}

				select {
				case <-ctx.Done():
					return
				case out <- normalized:
				}
			}
		}
	}()

	return out
}

func merge(ctx context.Context, web, app <-chan Event) <-chan Event {
	out := make(chan Event)

	go func() {
		defer close(out)

		var event Event
		var ok bool

		for web != nil || app != nil {
			select {
			case <-ctx.Done():
				return
			case event, ok = <-web:
				if !ok {
					web = nil
					continue
				}
			case event, ok = <-app:
				if !ok {
					app = nil
					continue
				}
			}

			select {
			case <-ctx.Done():
				return
			case out <- event:
			}
		}
	}()

	return out
}

func batch(in <-chan Event, size int, timeout time.Duration) <-chan []Event {
	out := make(chan []Event)

	go func() {
		defer close(out)

		var pending []Event
		var timer *time.Timer
		var deadline <-chan time.Time

		flush := func() {
			if len(pending) == 0 {
				return
			}

			timer.Stop()
			deadline = nil

			out <- pending
			pending = nil
		}

		for {
			select {
			case <-deadline:
				flush()
				continue
			default:
			}

			select {
			case ev, ok := <-in:
				if !ok {
					flush()
					return
				}

				if len(pending) == 0 {
					timer = time.NewTimer(timeout)
					deadline = timer.C
				}

				pending = append(pending, ev)
				if len(pending) == size {
					flush()
				}
			case <-deadline:
				flush()
			}
		}
	}()

	return out
}

func RunPipeline(
	ctx context.Context,
	web <-chan WebEvent,
	app <-chan AppEvent,
	size int,
	timeout time.Duration,
) <-chan []Event {
	webEvents := normalizeWeb(ctx, web)
	appEvents := normalizeApp(ctx, app)
	events := merge(ctx, webEvents, appEvents)

	return batch(events, size, timeout)
}

func consume(in <-chan []Event) {
	n := 0
	for b := range in {
		n++
		web, app := 0, 0
		for _, e := range b {
			switch e.Source {
			case "web":
				web++
			case "app":
				app++
			}
		}
		log.Printf("batch #%d: %d событий (web=%d app=%d)", n, len(b), web, app)
	}
	log.Printf("готово, всего батчей: %d", n)
}
