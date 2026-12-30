package queue

import "sync"

// notifier wakes long-polling Lease calls in this process when work arrives.
// Other instances find new work through the poll interval.
type notifier struct {
	mu sync.Mutex
	ch map[string]chan struct{}
}

func newNotifier() *notifier { return &notifier{ch: map[string]chan struct{}{}} }

// wait returns a channel that is closed on the next notify for queue. Grab it
// before checking the store, so a wakeup between check and wait is not lost.
func (n *notifier) wait(queue string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	c, ok := n.ch[queue]
	if !ok {
		c = make(chan struct{})
		n.ch[queue] = c
	}
	return c
}

func (n *notifier) notify(queue string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if c, ok := n.ch[queue]; ok {
		close(c)
		delete(n.ch, queue)
	}
}
