package requesttokens

import (
	"errors"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/internal/requestbody"
	"sync"
)

// Result is an input estimate, independent of model-reported response usage.
type Result struct {
	Value        *int64
	Reason       string
	RequestModel *string
	RequestBody  []requestbody.Field
}
type Job struct {
	Chunks    [][]byte
	BodyBytes int64
	Reserved  int64
	Complete  func(Result)
}
type Pool struct {
	mu          sync.Mutex
	jobs        chan Job
	queuedBytes int64
	maxBytes    int64
	closed      bool
	done        sync.WaitGroup
	reserve     func(int64) bool
	release     func(int64)
	report      func(Result)
	count       func([]byte) (int64, *string, error)
	selection   *requestbody.Selection
}

func NewPool(workers, requests int, maxBytes int64, reserve func(int64) bool, release func(int64), report func(Result), selection *requestbody.Selection) *Pool {
	p := &Pool{jobs: make(chan Job, requests), maxBytes: maxBytes, reserve: reserve, release: release, report: report, selection: selection}
	p.done.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p
}
func (p *Pool) Submit(j Job) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || j.Reserved > p.maxBytes-p.queuedBytes {
		return false
	}
	select {
	case p.jobs <- j:
		p.queuedBytes += j.Reserved
		return true
	default:
		return false
	}
}
func (p *Pool) worker() {
	defer p.done.Done()
	c, initErr := NewCounter()
	if initErr != nil {
		logging.Failure("tokenizer_initialization_failed", "tokenizer_initialization", initErr, "reason", "encoding_initialization_failed", "encoding", Encoding, "action", "input_estimate_unknown")
	}
	for j := range p.jobs {
		p.mu.Lock()
		p.queuedBytes -= j.Reserved
		closed := p.closed
		p.mu.Unlock()
		// Cover joined input, JSON copies, UTF-32 regex scratch and BPE working
		// arrays before allocating. This is a logical bound, not an RSS guarantee.
		scratch := 32*j.BodyBytes + 65536
		if p.selection != nil {
			scratch += 512 << 10
		}
		var result Result
		reserved := false
		reason := "resource_limit"
		if closed {
			reason = "shutdown"
		} else if initErr != nil && p.selection == nil {
			reason = "tokenizer_error"
		} else if p.reserve(scratch) {
			reserved = true
		}
		if reserved {
			body := make([]byte, 0, int(j.BodyBytes))
			for _, b := range j.Chunks {
				body = append(body, b...)
			}
			var n int64
			var err error
			if p.count != nil {
				n, result.RequestModel, err = p.count(body)
			} else {
				n, result.RequestModel, result.RequestBody, err = c.analyze(body, p.selection)
			}
			clear(body)
			if err == nil {
				result.Value = &n
				reason = "known"
			} else if errors.Is(err, ErrBody) {
				reason = "invalid_body"
			} else {
				reason = "tokenizer_error"
				if initErr == nil {
					logging.Failure("tokenizer_count_failed", "tokenizer_count", err, "encoding", Encoding, "action", "input_estimate_unknown")
				}
			}
			p.release(scratch)
		}
		for _, b := range j.Chunks {
			clear(b)
		}
		p.release(j.Reserved)
		result.Reason = reason
		p.report(result)
		if j.Complete != nil {
			j.Complete(result)
		}
	}
}
func (p *Pool) Stats() (int, int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.jobs), p.queuedBytes
}

// Running work retains its slot and credits; Close never spawns replacements.
func (p *Pool) Close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
	}
	p.mu.Unlock()
	p.done.Wait()
}
