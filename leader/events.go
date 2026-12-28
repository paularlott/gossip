package leader

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/logger"
)

type EventType int

const (
	LeaderElectedEvent EventType = iota
	LeaderLostEvent
	BecameLeaderEvent
	SteppedDownEvent
)

func (le EventType) String() string {
	switch le {
	case LeaderElectedEvent:
		return "Leader Elected"
	case LeaderLostEvent:
		return "Leader Lost"
	case BecameLeaderEvent:
		return "Became Leader"
	case SteppedDownEvent:
		return "Stepped Down"
	default:
		return "Unknown"
	}
}

type LeaderEventHandler func(EventType, gossip.NodeID)

type leaderEventHandlers struct {
	logger   logger.Logger
	handlers atomic.Value
	mu       sync.Mutex

	// Events wait here for a goroutine that exists only while there are any.
	// They are queued in the order the state changed, and a slow handler holds
	// up later events but never the election, whose lease would run out.
	queueMu sync.Mutex
	queue   []queuedEvent
	idle    chan struct{} // closed when the queue has been worked off; nil when it is empty
}

type queuedEvent struct {
	event EventType
	id    gossip.NodeID
}

func newLeaderEventHandlers(logger logger.Logger) *leaderEventHandlers {
	handlers := &leaderEventHandlers{
		logger: logger,
	}
	handlers.handlers.Store(make(map[EventType][]LeaderEventHandler))
	return handlers
}

func (h *leaderEventHandlers) add(eventType EventType, handler LeaderEventHandler) {
	h.mu.Lock()
	defer h.mu.Unlock()

	currentHandlers := h.handlers.Load().(map[EventType][]LeaderEventHandler)

	// Create a copy of the handlers map
	newHandlers := make(map[EventType][]LeaderEventHandler)
	for t, handlers := range currentHandlers {
		newHandlers[t] = append([]LeaderEventHandler{}, handlers...)
	}

	// Add the new handler to the appropriate event type
	newHandlers[eventType] = append(newHandlers[eventType], handler)

	// Store the updated map
	h.handlers.Store(newHandlers)
}

// enqueue delivers an event soon, on another goroutine. It never blocks.
func (h *leaderEventHandlers) enqueue(event EventType, id gossip.NodeID) {
	h.queueMu.Lock()
	defer h.queueMu.Unlock()
	h.queue = append(h.queue, queuedEvent{event, id})
	if h.idle == nil {
		h.idle = make(chan struct{})
		go h.deliver()
	}
}

func (h *leaderEventHandlers) deliver() {
	for {
		h.queueMu.Lock()
		if len(h.queue) == 0 {
			close(h.idle)
			h.idle = nil
			h.queueMu.Unlock()
			return
		}
		next := h.queue[0]
		h.queue = h.queue[1:]
		h.queueMu.Unlock()
		h.dispatch(next.event, next.id)
	}
}

// wait blocks until the events queued so far are delivered, but no longer than
// limit.
func (h *leaderEventHandlers) wait(limit time.Duration) {
	h.queueMu.Lock()
	idle := h.idle
	h.queueMu.Unlock()
	if idle == nil {
		return
	}
	select {
	case <-idle:
	case <-time.After(limit):
	}
}

func (h *leaderEventHandlers) dispatch(eventType EventType, leaderID gossip.NodeID) {
	handlers := h.handlers.Load().(map[EventType][]LeaderEventHandler)

	// Get handlers for this event type
	eventHandlers, ok := handlers[eventType]
	if !ok || len(eventHandlers) == 0 {
		return
	}

	// Call each handler with panic recovery
	for _, handler := range eventHandlers {
		func(evtHandler LeaderEventHandler) {
			defer func() {
				if r := recover(); r != nil {
					// Log panic but don't crash the application
					h.logger.Warn("Recovered from panic in leader event handler: %v", r)
				}
			}()
			evtHandler(eventType, leaderID)
		}(handler)
	}
}
