// etl_pipeline.go
//
//
//   genWeb   ─ normalize ─┐
//                         ├─ merge (fan-in) ─ Event ── batch(size + timeout) ─ consume
//   genApp   ─ normalize ─┘

package main

import (
	"context"
	"log"
	"math/rand"
	"strconv"
	"sync"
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
	Source string // web | app
	UserID string // sessions | device
	Action string // url | screen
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
				// Отправку тоже прикрываем ctx, иначе на отмене
				// горутина зависнет на out <- ev, если читателя уже нет.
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

func normalizeWeb(ctx context.Context, web <-chan WebEvent) <-chan Event {

	out := make(chan Event)

	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case w, ok := <-web:
				if ok {
					select {
					case out <- Event{
						Source: "web",
						UserID: w.SessionID,
						Action: w.URL,
						At:     time.Unix(w.TS, 0),
					}:
					case <-ctx.Done():
						return
					}
				} else {
					return
				}
			}
		}
	}()

	return out
}

func normalizeApp(ctx context.Context, app <-chan AppEvent) <-chan Event {
	out := make(chan Event)

	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case a, ok := <-app:
				if ok {
					select {
					case out <- Event{
						Source: "app",
						UserID: a.DeviceID,
						Action: a.Screen,
						At:     a.EventTime,
					}:
					case <-ctx.Done():
						return
					}
				} else {
					return
				}
			}

		}
	}()

	return out
}

func merge(ctx context.Context, inputChannels ...<-chan Event) <-chan Event {
	out := make(chan Event)
	var wg sync.WaitGroup
	for _, ch := range inputChannels {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case e, ok := <-ch:
					if ok {
						select {
						case out <- e:
						case <-ctx.Done():
							return

						}
					} else {
						return
					}
				}
			}
		}()
	}
	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}

func batch(ctx context.Context, in <-chan Event, size int, timeout time.Duration) <-chan []Event {
	out := make(chan []Event)
	s := make([]Event, 0, size)
	go func() {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		defer close(out)
		for {
			select {
			case e, ok := <-in:
				if !ok {
					if len(s) > 0 {
						select {
						case out <- s:
						case <-ctx.Done():
							return
						}
					}
					return
				}
				s = append(s, e)
				if len(s) == size {
					select {
					case out <- s:
					case <-ctx.Done():
						return
					}
					s = make([]Event, 0, size)
					timer.Reset(timeout)
				}
			case <-timer.C:
				if len(s) > 0 {
					select {
					case out <- s:
					case <-ctx.Done():
						return
					}
					s = make([]Event, 0, size)
				}
				timer.Reset(timeout)
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

func RunPipeline(ctx context.Context, web <-chan WebEvent, app <-chan AppEvent, size int, duration time.Duration) <-chan []Event {
	appEvent := normalizeApp(ctx, app)
	webEvent := normalizeWeb(ctx, web)
	mergeEvent := merge(ctx, appEvent, webEvent)
	batches := batch(ctx, mergeEvent, size, duration)
	return batches
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	app := genApp(ctx, time.Second)
	web := genWeb(ctx, time.Second)
	b := RunPipeline(ctx, web, app, 2, time.Hour)
	consume(b)
}
