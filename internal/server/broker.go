package server

import "sync"

// Broker fans out "something changed" signals to SSE subscribers.
//
// Signals carry no payload: subscribers re-fetch the state they care about.
// Each subscriber channel has a buffer of one and sends are non-blocking, so
// a burst of informer events collapses into a single pending signal and a
// slow client can never block the informer's event handler.
type Broker struct {
	mu   sync.Mutex
	subs map[chan struct{}]struct{}
}

// NewBroker returns an empty broker.
func NewBroker() *Broker {
	return &Broker{subs: map[chan struct{}]struct{}{}}
}

// Subscribe registers a subscriber. The returned func unsubscribes.
func (b *Broker) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
	}
}

// Notify signals every subscriber without blocking.
func (b *Broker) Notify() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs {
		select {
		case ch <- struct{}{}:
		default: // a signal is already pending for this subscriber
		}
	}
}

// Subscribers returns the current subscriber count.
func (b *Broker) Subscribers() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs)
}
