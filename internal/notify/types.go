// Package notify delivers channel-independent business events outside business requests.
package notify

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

type Kind string

const (
	TaskSucceeded    Kind = "task.succeeded"
	TaskFailed       Kind = "task.failed"
	StorageFailed    Kind = "storage.failed"
	StorageRecovered Kind = "storage.recovered"
)

var TaskTypes = []string{"upload", "copy", "move", "offline_download", "server_download", "offline_download_transfer", "decompress", "decompress_upload", "seed_generate", "seed_save"}

// Event is a value snapshot. Never include raw task errors, download URLs or credentials.
type Event struct {
	ID         string
	Kind       Kind
	ObjectID   string
	TaskType   string
	RunID      string
	OccurredAt time.Time
	Driver     string
	Category   string // controlled category, never raw driver text
	FileName   string // optional server download snapshot, never the task name
	TargetPath string // final local destination, not the partial file or source URL
}

type Message struct {
	ID    string
	Title string
	Body  string
	Type  string
}

type Provider interface {
	Send(context.Context, Message) error
}

// DeliveryError deliberately retains no raw response, URL or upstream error.
type DeliveryError struct {
	Code      string
	Retryable bool
}

func (e *DeliveryError) Error() string { return e.Code }

type AppriseConfig struct {
	Endpoint    string   `json:"endpoint"`
	URLs        []string `json:"urls"`
	BearerToken string   `json:"bearer_token"`
}

// Config contains secrets and must never be logged or returned by a management API.
type Config struct {
	Version            int           `json:"version"`
	Enabled            bool          `json:"enabled"`
	Provider           string        `json:"provider"`
	Apprise            AppriseConfig `json:"apprise"`
	Events             map[Kind]bool `json:"events"`
	TaskTypes          []string      `json:"task_types"`
	TimeoutSeconds     int           `json:"timeout_seconds"`
	MaxRetries         int           `json:"max_retries"`
	DedupWindowSeconds int           `json:"dedup_window_seconds"`
}

func DefaultConfig() Config {
	return Config{Version: 1, Provider: "apprise", Events: map[Kind]bool{TaskSucceeded: false, TaskFailed: true, StorageFailed: true, StorageRecovered: true}, TaskTypes: slices.Clone(TaskTypes), TimeoutSeconds: 10, MaxRetries: 2, DedupWindowSeconds: 300}
}

func (c Config) Clone() Config {
	c.TaskTypes = slices.Clone(c.TaskTypes)
	c.Apprise.URLs = slices.Clone(c.Apprise.URLs)
	events := make(map[Kind]bool, len(c.Events))
	for k, v := range c.Events {
		events[k] = v
	}
	c.Events = events
	return c
}

// Validate accepts incomplete disabled drafts unless complete is true (test send).
func (c Config) Validate(complete bool) error {
	invalid := errors.New("invalid_notification_config")
	if c.Version != 1 || c.Provider != "apprise" || c.TimeoutSeconds < 1 || c.TimeoutSeconds > 60 || c.MaxRetries < 0 || c.MaxRetries > 3 || c.DedupWindowSeconds < 10 || c.DedupWindowSeconds > 86400 {
		return invalid
	}
	for k := range c.Events {
		if k != TaskSucceeded && k != TaskFailed && k != StorageFailed && k != StorageRecovered {
			return invalid
		}
	}
	for _, t := range c.TaskTypes {
		if !slices.Contains(TaskTypes, t) {
			return invalid
		}
	}
	if len(c.Apprise.Endpoint) > 2048 || len(c.Apprise.BearerToken) > 4096 || strings.ContainsAny(c.Apprise.BearerToken, "\r\n") || len(c.Apprise.URLs) > 64 {
		return invalid
	}
	if c.Apprise.Endpoint != "" {
		u, err := url.Parse(c.Apprise.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.Contains(c.Apprise.Endpoint, "#") || !strings.HasSuffix(u.Path, "/notify/") {
			return invalid
		}
	}
	for _, s := range c.Apprise.URLs {
		if strings.TrimSpace(s) == "" || len(s) > 8192 || strings.ContainsAny(s, "\r\n") {
			return invalid
		}
	}
	if (complete || c.Enabled) && (c.Apprise.Endpoint == "" || len(c.Apprise.URLs) == 0) {
		return invalid
	}
	return nil
}

type TestResult struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	ErrorCode string `json:"error_code,omitempty"`
}

// Service permits deterministic adapters without coupling business events to a provider.
type Service interface {
	Configure(Config) error
	Publish(Event) bool
	Test(uint) (TestResult, error)
	TestStatus(string, uint) (TestResult, bool)
	Shutdown(context.Context)
}

var serviceMu sync.RWMutex
var service Service

// SetService installs the process dispatcher and returns a restoration function for tests.
func SetService(s Service) func() {
	serviceMu.Lock()
	old := service
	service = s
	serviceMu.Unlock()
	return func() { serviceMu.Lock(); service = old; serviceMu.Unlock() }
}

func current() Service { serviceMu.RLock(); defer serviceMu.RUnlock(); return service }
func Publish(e Event) bool {
	if s := current(); s != nil {
		return s.Publish(e)
	}
	return false
}
func Configure(c Config) error {
	if err := c.Validate(false); err != nil {
		return err
	}
	if s := current(); s != nil {
		return s.Configure(c)
	}
	return nil
}
func Test(owner uint) (TestResult, error) {
	if s := current(); s != nil {
		return s.Test(owner)
	}
	return TestResult{}, errors.New("notification_unavailable")
}
func TestStatus(id string, owner uint) (TestResult, bool) {
	if s := current(); s != nil {
		return s.TestStatus(id, owner)
	}
	return TestResult{}, false
}
func Shutdown(ctx context.Context) {
	if s := current(); s != nil {
		s.Shutdown(ctx)
	}
}
