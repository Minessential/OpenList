package notify

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	randv2 "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	log "github.com/sirupsen/logrus"
)

type Options struct {
	QueueSize  int
	Workers    int
	DedupLimit int
	Factory    func(Config) (Provider, error)
	Now        func() time.Time
	Wait       func(context.Context, time.Duration) error
}

type delivery struct {
	event  Event
	config Config
	key    string
	testID string
	ctx    context.Context
}

type dedupEntry struct {
	expires time.Time
	active  bool
}
type testEntry struct {
	result  TestResult
	owner   uint
	created time.Time
}

type Dispatcher struct {
	mu             sync.Mutex
	config         Config
	opts           Options
	queue          chan delivery
	ctx            context.Context
	cancel         context.CancelFunc
	businessCtx    context.Context
	businessCancel context.CancelFunc
	done           chan struct{}
	dedup          map[string]dedupEntry
	tests          map[string]testEntry
	lastDrop       time.Time
}

func NewDispatcher(config Config, opts Options) (*Dispatcher, error) {
	if err := config.Validate(false); err != nil {
		return nil, err
	}
	if opts.QueueSize <= 0 {
		opts.QueueSize = 256
	}
	if opts.Workers <= 0 {
		opts.Workers = 2
	}
	if opts.DedupLimit <= 0 {
		opts.DedupLimit = 4096
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Wait == nil {
		opts.Wait = waitContext
	}
	if opts.Factory == nil {
		opts.Factory = func(c Config) (Provider, error) { return NewAppriseProvider(c.Apprise), nil }
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &Dispatcher{config: config.Clone(), opts: opts, queue: make(chan delivery, opts.QueueSize), ctx: ctx, cancel: cancel, done: make(chan struct{}), dedup: make(map[string]dedupEntry), tests: make(map[string]testEntry)}
	d.businessCtx, d.businessCancel = context.WithCancel(ctx)
	if !config.Enabled {
		d.businessCancel()
	}
	var wg sync.WaitGroup
	for i := 0; i < opts.Workers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); d.worker() }()
	}
	go func() { wg.Wait(); close(d.done) }()
	return d, nil
}

func Start(config Config) error {
	d, err := NewDispatcher(config, Options{})
	if err != nil {
		return err
	}
	serviceMu.Lock()
	old := service
	service = d
	serviceMu.Unlock()
	if old != nil {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		old.Shutdown(ctx)
	}
	return nil
}

func (d *Dispatcher) Configure(config Config) error {
	if err := config.Validate(false); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx.Err() != nil {
		return errors.New("notification_unavailable")
	}
	if !config.Enabled || !d.config.Enabled {
		d.businessCancel()
		d.businessCtx, d.businessCancel = context.WithCancel(d.ctx)
		if !config.Enabled {
			d.businessCancel()
		}
	}
	d.config = config.Clone()
	return nil
}

func (d *Dispatcher) Publish(event Event) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := d.config
	if d.ctx.Err() != nil || !c.Enabled || !c.Events[event.Kind] || event.ObjectID == "" {
		return false
	}
	switch event.Kind {
	case TaskSucceeded, TaskFailed:
		if !slices.Contains(c.TaskTypes, event.TaskType) {
			return false
		}
	case StorageFailed, StorageRecovered:
	default:
		return false
	}
	now := d.opts.Now()
	d.prune(now)
	sum := sha256.Sum256([]byte(string(event.Kind) + "\x00" + event.TaskType + "\x00" + event.ObjectID + "\x00" + event.RunID))
	key := hex.EncodeToString(sum[:])
	if _, ok := d.dedup[key]; ok {
		return false
	}
	if len(d.dedup) >= d.opts.DedupLimit {
		d.drop(now)
		return false
	}
	if event.ID == "" {
		event.ID = rand.Text()
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = now
	}
	job := delivery{event: event, config: c.Clone(), key: key, ctx: d.businessCtx}
	select {
	case d.queue <- job:
		d.dedup[key] = dedupEntry{active: true}
		return true
	default:
		d.drop(now)
		return false
	}
}

func (d *Dispatcher) drop(now time.Time) {
	if d.lastDrop.IsZero() || now.Sub(d.lastDrop) >= time.Minute {
		d.lastDrop = now
		log.Warn("notification queue or dedup cache full; event dropped")
	}
}

func (d *Dispatcher) prune(now time.Time) {
	for key, e := range d.dedup {
		if !e.active && !now.Before(e.expires) {
			delete(d.dedup, key)
		}
	}
	for id, e := range d.tests {
		if now.Sub(e.created) >= 10*time.Minute {
			delete(d.tests, id)
		}
	}
}

func (d *Dispatcher) Test(owner uint) (TestResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx.Err() != nil {
		return TestResult{}, errors.New("notification_unavailable")
	}
	if err := d.config.Validate(true); err != nil {
		return TestResult{}, err
	}
	now := d.opts.Now()
	d.prune(now)
	for _, e := range d.tests {
		if e.owner == owner && (now.Sub(e.created) < 10*time.Second || e.result.Status == "queued" || e.result.Status == "sending") {
			return TestResult{}, errors.New("notification_rate_limited")
		}
	}
	if len(d.tests) >= 128 {
		return TestResult{}, errors.New("notification_busy")
	}
	result := TestResult{ID: rand.Text(), Status: "queued"}
	job := delivery{testID: result.ID, event: Event{ID: result.ID, OccurredAt: now}, config: d.config.Clone(), ctx: d.ctx}
	select {
	case d.queue <- job:
		d.tests[result.ID] = testEntry{result: result, owner: owner, created: now}
		return result, nil
	default:
		return TestResult{}, errors.New("notification_busy")
	}
}

func (d *Dispatcher) TestStatus(id string, owner uint) (TestResult, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.prune(d.opts.Now())
	e, ok := d.tests[id]
	return e.result, ok && e.owner == owner
}

func (d *Dispatcher) setTest(id, status, code string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if e, ok := d.tests[id]; ok {
		e.result.Status = status
		e.result.ErrorCode = code
		d.tests[id] = e
	}
}

func (d *Dispatcher) worker() {
	for {
		select {
		case <-d.ctx.Done():
			return
		case job := <-d.queue:
			d.deliver(job)
		}
	}
}

func (d *Dispatcher) deliver(job delivery) {
	var finalErr error
	defer func() {
		if recover() != nil {
			finalErr = &DeliveryError{Code: "provider_panic"}
		}
		if job.testID != "" {
			if finalErr == nil {
				d.setTest(job.testID, "succeeded", "")
			} else {
				d.setTest(job.testID, "failed", safeErrorCode(finalErr))
			}
		} else {
			d.mu.Lock()
			d.dedup[job.key] = dedupEntry{expires: d.opts.Now().Add(time.Duration(job.config.DedupWindowSeconds) * time.Second)}
			d.mu.Unlock()
		}
		if finalErr != nil && !errors.Is(finalErr, context.Canceled) {
			log.Warnf("notification delivery failed: %s", safeErrorCode(finalErr))
		}
	}()
	if err := job.ctx.Err(); err != nil {
		finalErr = err
		return
	}
	if job.testID != "" {
		d.setTest(job.testID, "sending", "")
	}
	provider, err := d.opts.Factory(job.config.Clone())
	if err != nil {
		finalErr = err
		return
	}
	message := messageFor(job.event, job.testID != "")
	for attempt := 0; attempt <= job.config.MaxRetries; attempt++ {
		if err := job.ctx.Err(); err != nil {
			finalErr = err
			return
		}
		ctx, cancel := context.WithTimeout(job.ctx, time.Duration(job.config.TimeoutSeconds)*time.Second)
		finalErr = provider.Send(ctx, message)
		if ctx.Err() != nil {
			finalErr = ctx.Err()
		}
		cancel()
		if finalErr == nil {
			return
		}
		if job.ctx.Err() != nil {
			finalErr = job.ctx.Err()
			return
		}
		var de *DeliveryError
		retryable := errors.Is(finalErr, context.DeadlineExceeded) || (errors.As(finalErr, &de) && de.Retryable)
		if !retryable || attempt == job.config.MaxRetries {
			return
		}
		delay := time.Second*time.Duration(1<<attempt) + time.Duration(randv2.Int64N(int64(250*time.Millisecond)))
		if err := d.opts.Wait(job.ctx, delay); err != nil {
			finalErr = err
			return
		}
	}
}

func safeErrorCode(err error) string {
	if errors.Is(err, context.Canceled) {
		return "send_canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "send_timeout"
	}
	var de *DeliveryError
	if errors.As(err, &de) {
		switch de.Code {
		case "apprise_transport", "apprise_http_rejected", "apprise_invalid_config", "apprise_invalid_message", "apprise_response_read", "apprise_response_too_large", "apprise_invalid_response":
			return de.Code
		case "provider_panic", "transport_error", "send_timeout", "send_canceled", "apprise_rejected", "invalid_response", "response_too_large", "invalid_notification_config", "invalid_config", "request_failed":
			return de.Code
		}
		if len(de.Code) == 8 && strings.HasPrefix(de.Code, "http_") && de.Code[5] >= '1' && de.Code[5] <= '5' && de.Code[6] >= '0' && de.Code[6] <= '9' && de.Code[7] >= '0' && de.Code[7] <= '9' {
			return de.Code
		}
	}
	return "delivery_failed"
}

func messageFor(e Event, test bool) Message {
	if test {
		return Message{ID: e.ID, Title: "OpenList notification test", Body: fmt.Sprintf("OpenList notification test. Event: %s\nTime: %s", safeText(e.ID), e.OccurredAt.UTC().Format(time.RFC3339)), Type: "info"}
	}
	title := "OpenList: " + string(e.Kind)
	kind := "success"
	if e.Kind == TaskFailed || e.Kind == StorageFailed {
		kind = "failure"
	}
	body := fmt.Sprintf("Event: %s\nObject: %s\nTime: %s", safeText(e.ID), safeText(e.ObjectID), e.OccurredAt.UTC().Format(time.RFC3339))
	if e.TaskType != "" {
		body += "\nTask type: " + safeText(e.TaskType)
	}
	if e.TaskType == "server_download" && (e.Kind == TaskSucceeded || e.Kind == TaskFailed) {
		// Local paths may exceed the short identifier limit (including Windows
		// extended-length paths). Keep ordinary names and paths intact.
		if name := safeDetailText(e.FileName, 1024); name != "" {
			body += "\nFile: " + name
		}
		if target := safeDetailText(e.TargetPath, 32768); target != "" {
			label := "Target path: "
			if e.Kind == TaskSucceeded {
				label = "Saved path: "
			}
			body += "\n" + label + target
		}
	}
	if e.Driver != "" {
		body += "\nDriver: " + safeText(e.Driver)
	}
	if e.Kind == StorageFailed {
		switch e.Category {
		case "addition", "reference", "mount", "panic", "driver_unavailable", "runtime":
			body += "\nCategory: " + e.Category
		default:
			body += "\nCategory: runtime"
		}
	}
	body += "\nRun: " + safeText(e.RunID) + "\nView details in the OpenList administrator interface."
	return Message{ID: e.ID, Title: title, Body: body, Type: kind}
}

func safeText(s string) string {
	r := []rune(s)
	if len(r) > 128 {
		r = r[:128]
	}
	return strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return -1
		}
		return r
	}, string(r))
}

// safeDetailText removes controls, line separators and invisible formatting
// (including bidi overrides), then bounds visible runes plus a truncation marker.
func safeDetailText(s string, limit int) string {
	var b strings.Builder
	count := 0
	for _, r := range s {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || r == '\u2028' || r == '\u2029' {
			continue
		}
		if count == limit {
			b.WriteRune('…')
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func waitContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func (d *Dispatcher) Shutdown(ctx context.Context) {
	d.cancel()
	select {
	case <-d.done:
	case <-ctx.Done():
	}
}
