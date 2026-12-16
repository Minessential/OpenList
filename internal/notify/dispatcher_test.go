package notify

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

type providerFunc func(context.Context, Message) error

func (f providerFunc) Send(c context.Context, m Message) error { return f(c, m) }
func enabledConfig() Config {
	c := DefaultConfig()
	c.Enabled = true
	c.Events[TaskSucceeded] = true
	c.Apprise = AppriseConfig{Endpoint: "http://localhost/notify/", URLs: []string{"json://localhost"}}
	return c
}
func testDispatcher(t *testing.T, c Config, o Options) *Dispatcher {
	t.Helper()
	d, err := NewDispatcher(c, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		d.Shutdown(ctx)
	})
	return d
}
func awaitTest(t *testing.T, d *Dispatcher, id string, owner uint) TestResult {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r, ok := d.TestStatus(id, owner)
		if ok && (r.Status == "succeeded" || r.Status == "failed") {
			return r
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("test result never completed")
	return TestResult{}
}
func receive(t *testing.T, ch <-chan Message) Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(time.Second):
		t.Fatal("notification did not arrive")
		return Message{}
	}
}

func TestDispatcherFiltersEveryTaskTypeAndDeduplicates(t *testing.T) {
	for _, taskType := range TaskTypes {
		t.Run(taskType, func(t *testing.T) {
			ch := make(chan Message, 4)
			c := enabledConfig()
			c.TaskTypes = []string{taskType}
			d := testDispatcher(t, c, Options{Factory: func(Config) (Provider, error) {
				return providerFunc(func(_ context.Context, m Message) error { ch <- m; return nil }), nil
			}})
			e := Event{Kind: TaskSucceeded, ObjectID: "task", TaskType: taskType, RunID: "run1"}
			if !d.Publish(e) || d.Publish(e) {
				t.Fatal("dedup did not reserve the queued event")
			}
			receive(t, ch)
			e.RunID = "run2"
			if !d.Publish(e) {
				t.Fatal("manual retry must be a new event")
			}
			receive(t, ch)
			e.RunID = "run3"
			e.TaskType = "not_selected"
			if d.Publish(e) {
				t.Fatal("unknown task published")
			}
			c.Events[TaskSucceeded] = false
			if err := d.Configure(c); err != nil {
				t.Fatal(err)
			}
			e.TaskType = taskType
			if d.Publish(e) {
				t.Fatal("disabled event published")
			}
		})
	}
}

func TestDispatcherTestUsesSavedSnapshotAndBypassesEventFilters(t *testing.T) {
	c := enabledConfig()
	c.Enabled = false
	c.TaskTypes = nil
	c.Events = nil
	var seen Config
	d := testDispatcher(t, c, Options{Factory: func(snapshot Config) (Provider, error) {
		seen = snapshot
		return providerFunc(func(context.Context, Message) error { return nil }), nil
	}})
	result, err := d.Test(42)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.Test(42); err == nil {
		t.Fatal("missing test rate limit")
	}
	if _, ok := d.TestStatus(result.ID, 43); ok {
		t.Fatal("another owner can see result")
	}
	if r := awaitTest(t, d, result.ID, 42); r.Status != "succeeded" {
		t.Fatal(r)
	}
	if seen.Enabled || seen.Apprise.Endpoint != c.Apprise.Endpoint {
		t.Fatal("wrong test snapshot")
	}
}

func TestDispatcherFiniteRetryAndSafeErrors(t *testing.T) {
	for _, retryable := range []bool{true, false} {
		t.Run(map[bool]string{true: "transient", false: "permanent"}[retryable], func(t *testing.T) {
			var calls atomic.Int32
			c := enabledConfig()
			c.MaxRetries = 2
			d := testDispatcher(t, c, Options{Wait: func(context.Context, time.Duration) error { return nil }, Factory: func(Config) (Provider, error) {
				return providerFunc(func(context.Context, Message) error {
					calls.Add(1)
					return &DeliveryError{Code: "http_503", Retryable: retryable}
				}), nil
			}})
			r, err := d.Test(1)
			if err != nil {
				t.Fatal(err)
			}
			r = awaitTest(t, d, r.ID, 1)
			want := int32(1)
			if retryable {
				want = 3
			}
			if calls.Load() != want || r.Status != "failed" || r.ErrorCode != "http_503" {
				t.Fatalf("calls=%d result=%+v", calls.Load(), r)
			}
		})
	}
	if got := safeErrorCode(errors.New("secret-token-in-upstream-error")); got != "delivery_failed" {
		t.Fatal(got)
	}
	if got := safeErrorCode(&DeliveryError{Code: "secret-token"}); got != "delivery_failed" {
		t.Fatal(got)
	}
}

func TestDispatcherQueueBackpressureAndDisableCancellation(t *testing.T) {
	started := make(chan struct{}, 2)
	blocked := make(chan struct{})
	c := enabledConfig()
	d := testDispatcher(t, c, Options{QueueSize: 1, Workers: 1, Factory: func(Config) (Provider, error) {
		return providerFunc(func(ctx context.Context, _ Message) error {
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-blocked:
				return nil
			}
		}), nil
	}})
	e := Event{Kind: StorageFailed, ObjectID: "storage", RunID: "one"}
	if !d.Publish(e) {
		t.Fatal("initial publish")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker missing")
	}
	e.RunID = "two"
	if !d.Publish(e) {
		t.Fatal("queue reservation")
	}
	e.RunID = "three"
	if d.Publish(e) {
		t.Fatal("unbounded queue")
	}
	d.mu.Lock()
	reserved := len(d.dedup)
	d.mu.Unlock()
	if reserved != 2 {
		t.Fatal("failed enqueue retained dedup reservation")
	}
	c.Enabled = false
	if err := d.Configure(c); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		active := false
		for _, v := range d.dedup {
			active = active || v.active
		}
		d.mu.Unlock()
		if !active {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if len(started) != 0 {
		t.Fatal("disabled queued event reached provider")
	}
	close(blocked)
	if d.Publish(e) {
		t.Fatal("disabled dispatcher accepted business event")
	}
}

func TestDispatcherTimeoutShutdownAndProviderPanic(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		c := enabledConfig()
		c.TimeoutSeconds = 1
		c.MaxRetries = 0
		d := testDispatcher(t, c, Options{Factory: func(Config) (Provider, error) {
			return providerFunc(func(ctx context.Context, _ Message) error { <-ctx.Done(); return ctx.Err() }), nil
		}})
		r, err := d.Test(1)
		if err != nil {
			t.Fatal(err)
		}
		r = awaitTest(t, d, r.ID, 1)
		if r.ErrorCode != "send_timeout" {
			t.Fatal(r)
		}
	})
	t.Run("panic", func(t *testing.T) {
		d := testDispatcher(t, enabledConfig(), Options{Factory: func(Config) (Provider, error) {
			return providerFunc(func(context.Context, Message) error { panic("secret") }), nil
		}})
		r, err := d.Test(1)
		if err != nil {
			t.Fatal(err)
		}
		r = awaitTest(t, d, r.ID, 1)
		if r.ErrorCode != "provider_panic" {
			t.Fatal(r)
		}
	})
	t.Run("shutdown", func(t *testing.T) {
		d := testDispatcher(t, enabledConfig(), Options{Factory: func(Config) (Provider, error) {
			return providerFunc(func(ctx context.Context, _ Message) error { <-ctx.Done(); return ctx.Err() }), nil
		}})
		_, _ = d.Test(1)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		d.Shutdown(ctx)
		select {
		case <-d.done:
		default:
			t.Fatal("worker leaked")
		}
		if _, err := d.Test(2); err == nil {
			t.Fatal("shutdown accepted test")
		}
	})
}

func TestDispatcherConcurrentDuplicatePublication(t *testing.T) {
	var calls atomic.Int32
	d := testDispatcher(t, enabledConfig(), Options{Factory: func(Config) (Provider, error) {
		return providerFunc(func(context.Context, Message) error { calls.Add(1); return nil }), nil
	}})
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if d.Publish(Event{Kind: StorageRecovered, ObjectID: "1", RunID: "incident"}) {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatalf("accepted=%d", accepted.Load())
	}
}

func TestConfigValidationAndSnapshots(t *testing.T) {
	c := enabledConfig()
	copy := c.Clone()
	copy.Events[TaskFailed] = false
	copy.TaskTypes[0] = "bad"
	copy.Apprise.URLs[0] = "modified"
	if !c.Events[TaskFailed] || c.TaskTypes[0] != "upload" || c.Apprise.URLs[0] == "modified" {
		t.Fatal("config is not immutable")
	}
	for _, endpoint := range []string{"file:///notify/", "https://user:pass@host/notify/", "https://host/notify/?secret=yes", "https://host/notify/#secret", "https://host/notify/key"} {
		c.Apprise.Endpoint = endpoint
		if c.Validate(true) == nil {
			t.Fatalf("accepted %s", endpoint)
		}
	}
	c = DefaultConfig()
	if err := c.Validate(false); err != nil {
		t.Fatal(err)
	}
	if c.Validate(true) == nil {
		t.Fatal("incomplete test allowed")
	}
}

func TestServerDownloadMessageDetails(t *testing.T) {
	for _, kind := range []Kind{TaskSucceeded, TaskFailed} {
		label, wrongLabel := "Saved path: ", "Target path: "
		if kind == TaskFailed {
			label, wrongLabel = wrongLabel, label
		}
		for _, tc := range []struct {
			name, file, target, wantFile, wantTarget string
		}{
			{"Chinese and long ordinary path", "中文文件.txt", "/保存/" + strings.Repeat("普通目录/", 100) + "中文文件.txt", "中文文件.txt", "/保存/" + strings.Repeat("普通目录/", 100) + "中文文件.txt"},
			{"controls", "中\x00\n\r\t\x7f\u0085\u202e文.txt", "/保\u2028\u2029\u2066存/文\x1b件.txt", "中文.txt", "/保存/文件.txt"},
			{"limits", strings.Repeat("文", 1024), strings.Repeat("路", 32768), strings.Repeat("文", 1024), strings.Repeat("路", 32768)},
			{"over limits", strings.Repeat("文", 1025), strings.Repeat("路", 32769), strings.Repeat("文", 1024) + "…", strings.Repeat("路", 32768) + "…"},
			{"controls before limit", strings.Repeat("\n", 1025) + "文件.txt", strings.Repeat("\r", 32769) + "/目录/文件.txt", "文件.txt", "/目录/文件.txt"},
			{"empty", "", "", "", ""},
			{"only controls", "\n\u202e", "\r\u0085", "", ""},
		} {
			t.Run(string(kind)+"/"+tc.name, func(t *testing.T) {
				body := messageFor(Event{Kind: kind, TaskType: "server_download", FileName: tc.file, TargetPath: tc.target}, false).Body
				if !utf8.ValidString(body) || strings.Contains(body, wrongLabel) {
					t.Fatalf("invalid body or wrong path label: %q", body)
				}
				want := ""
				if tc.wantFile != "" {
					want += "\nFile: " + tc.wantFile
				}
				if tc.wantTarget != "" {
					want += "\n" + label + tc.wantTarget
				}
				start := strings.Index(body, "\nTask type: server_download") + len("\nTask type: server_download")
				end := strings.Index(body, "\nRun:")
				if got := body[start:end]; got != want {
					t.Fatalf("details differ: got %q, want %q", got, want)
				}
			})
		}
	}
}

func TestOtherMessagesDoNotIncludeDownloadDetails(t *testing.T) {
	for _, kind := range []Kind{TaskSucceeded, TaskFailed, StorageFailed, StorageRecovered} {
		for _, taskType := range append([]string{""}, TaskTypes...) {
			if taskType == "server_download" && (kind == TaskSucceeded || kind == TaskFailed) {
				continue
			}
			body := messageFor(Event{Kind: kind, TaskType: taskType, FileName: "unrelated-file", TargetPath: "/unrelated-path"}, false).Body
			for _, unwanted := range []string{"File:", "Saved path:", "Target path:", "unrelated"} {
				if strings.Contains(body, unwanted) {
					t.Fatalf("%s/%s contains download details: %q", kind, taskType, body)
				}
			}
		}
	}
	testBody := messageFor(Event{TaskType: "server_download", FileName: "unrelated-file", TargetPath: "/unrelated-path"}, true).Body
	if strings.Contains(testBody, "unrelated") {
		t.Fatal("test notification contains download details")
	}
}

func TestDispatcherEventSwitchesAndBoundedRetention(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	now := func() time.Time { return time.Unix(0, clock.Load()) }
	received := make(chan Message, 8)
	c := enabledConfig()
	c.DedupWindowSeconds = 10
	d := testDispatcher(t, c, Options{Now: now, DedupLimit: 1, Factory: func(Config) (Provider, error) {
		return providerFunc(func(_ context.Context, m Message) error { received <- m; return nil }), nil
	}})
	event := Event{Kind: StorageFailed, ObjectID: "1", RunID: "incident"}
	c.Events[StorageFailed] = false
	if err := d.Configure(c); err != nil {
		t.Fatal(err)
	}
	if d.Publish(event) {
		t.Fatal("disabled event accepted")
	}
	c.Events[StorageFailed] = true
	if err := d.Configure(c); err != nil {
		t.Fatal(err)
	}
	if !d.Publish(event) {
		t.Fatal("enabled event rejected")
	}
	receive(t, received)
	deadline := time.Now().Add(time.Second)
	for {
		d.mu.Lock()
		active := false
		for _, entry := range d.dedup {
			active = active || entry.active
		}
		d.mu.Unlock()
		if !active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("delivery did not settle")
		}
		time.Sleep(time.Millisecond)
	}
	second := Event{Kind: StorageRecovered, ObjectID: "1", RunID: "incident"}
	if d.Publish(second) {
		t.Fatal("dedup bound exceeded")
	}
	clock.Add(int64(11 * time.Second))
	if !d.Publish(second) {
		t.Fatal("expired cache entries did not release capacity")
	}
	receive(t, received)
	result, err := d.Test(11)
	if err != nil {
		t.Fatal(err)
	}
	if awaitTest(t, d, result.ID, 11).Status != "succeeded" {
		t.Fatal("test failed")
	}
	clock.Add(int64(11 * time.Minute))
	if _, ok := d.TestStatus(result.ID, 11); ok {
		t.Fatal("test results retained past TTL")
	}
}
