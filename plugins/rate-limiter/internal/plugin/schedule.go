package plugin

import (
	"container/heap"
	"time"
)

// Keep exactly one deadline per live lease. A pending renewal only needs
// an expiry check until its callback supplies a new deadline.
type leaseHeap []*activeLease

func (l *activeLease) due() time.Time {
	if l.pending || l.expiresAt.Before(l.nextRenewAt) {
		return l.expiresAt
	}
	return l.nextRenewAt
}

func (q leaseHeap) Len() int           { return len(q) }
func (q leaseHeap) Less(i, j int) bool { return q[i].due().Before(q[j].due()) }
func (q leaseHeap) Swap(i, j int)      { q[i], q[j] = q[j], q[i]; q[i].index = i; q[j].index = j }
func (q *leaseHeap) Push(x any)        { l := x.(*activeLease); l.index = len(*q); *q = append(*q, l) }
func (q *leaseHeap) Pop() any {
	n := len(*q) - 1
	l := (*q)[n]
	(*q)[n] = nil
	*q = (*q)[:n]
	l.index = -1
	return l
}

func (r *rootContext) removeLease(id string) {
	l := r.activeLeases[id]
	if l == nil {
		return
	}
	delete(r.activeLeases, id)
	heap.Remove(&r.leaseSchedule, l.index)
	interval := renewalInterval(l.config.LeaseTTLMS)
	r.leaseIntervals[interval]--
	if r.leaseIntervals[interval] == 0 {
		delete(r.leaseIntervals, interval)
	}
}
