package handles

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/tache"
)

type concurrentDownloadSource struct {
	driver.Driver
	storage model.Storage
	entered chan struct{}
	calls   atomic.Int32
}

func (s *concurrentDownloadSource) Config() driver.Config      { return driver.Config{NoCache: true} }
func (s *concurrentDownloadSource) GetStorage() *model.Storage { return &s.storage }
func (*concurrentDownloadSource) Get(context.Context, string) (model.Obj, error) {
	return &model.Object{Name: "fixture", Size: 4}, nil
}
func (s *concurrentDownloadSource) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	expiration := time.Duration(0)
	return &model.Link{Expiration: &expiration, RangeReader: stream.RangeReaderFunc(func(ctx context.Context, r http_range.Range) (io.ReadCloser, error) {
		if s.calls.Add(1) == 1 {
			close(s.entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return io.NopCloser(bytes.NewReader([]byte("data")[r.Start : r.Start+r.Length])), nil
	})}, nil
}

type alternateNotificationProvider chan notify.Message

func (p alternateNotificationProvider) Send(ctx context.Context, m notify.Message) error {
	select {
	case p <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Uses the actual HTTP handlers, manager, worker and dispatcher. The injected
// second provider also verifies that task triggers have no Apprise dependency.
func TestServerDownloadConcurrentPauseAndResumeNotification(t *testing.T) {
	previous := conf.Conf
	conf.Conf = conf.DefaultConfig(t.TempDir())
	defer func() { conf.Conf = previous }()
	messages := make(alternateNotificationProvider, 8)
	cfg := notify.DefaultConfig()
	cfg.Enabled = true
	cfg.Apprise.Endpoint = "http://unused.test/notify/"
	cfg.Apprise.URLs = []string{"unused://fixture"}
	cfg.Events[notify.TaskSucceeded] = true
	dispatcher, err := notify.NewDispatcher(cfg, notify.Options{Workers: 1, Factory: func(notify.Config) (notify.Provider, error) { return messages, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer dispatcher.Shutdown(context.Background())
	defer notify.SetService(dispatcher)()
	previousManager := fs.ServerDownloadTaskManager
	manager := tache.NewManager[*fs.ServerDownloadTask](tache.WithWorks(1), tache.WithPersistFunction(func() ([]byte, error) { return []byte("[]"), nil }, func([]byte) error { return nil }), func(o *tache.Options) { o.PersistDebounce = nil })
	fs.ServerDownloadTaskManager = manager
	defer func() { fs.ServerDownloadTaskManager = previousManager }()
	source := &concurrentDownloadSource{entered: make(chan struct{}), storage: model.Storage{MountPath: "/concurrent-notification"}}
	download := &fs.ServerDownloadTask{SrcStorage: source, SrcActualPath: "/fixture", DstLocalPath: filepath.Join(t.TempDir(), "download")}
	manager.Add(download)
	select {
	case <-source.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not enter source")
	}
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				_ = getTaskInfo(download)
				_, _ = json.Marshal(download)
			}
		}
	}()
	defer func() { close(stop); <-readerDone }()
	admin := &model.User{ID: 1, Role: model.ADMIN}
	c, w := notificationContext("POST", "/?tid="+download.GetID(), "", admin)
	pauseServerDownloadTask(c)
	if responseCode(t, w) != 200 {
		t.Fatal(w.Body.String())
	}
	waitFor := func(state tache.State) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for download.GetState() != state || !download.IsExecutionComplete() {
			if time.Now().After(deadline) {
				t.Fatal("worker terminal state timeout")
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor(tache.StateCanceled)
	if !download.IsPaused() {
		t.Fatal("worker overwrote pause")
	}
	select {
	case m := <-messages:
		t.Fatalf("pause emitted notification: %s", m.Title)
	default:
	}
	c, w = notificationContext("POST", "/?tid="+download.GetID(), "", admin)
	resumeServerDownloadTask(c)
	if responseCode(t, w) != 200 {
		t.Fatal(w.Body.String())
	}
	waitFor(tache.StateSucceeded)
	select {
	case m := <-messages:
		if !strings.Contains(m.Body, "server_download") || m.Type != "success" {
			t.Fatalf("unexpected message: %+v", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing resume notification")
	}
	// SetErr(nil) is the worker's last task mutation after its success callback.
	deadline := time.Now().Add(time.Second)
	for download.GetErr() != nil {
		if time.Now().After(deadline) {
			t.Fatal("worker did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case m := <-messages:
		t.Fatalf("duplicate: %s", m.Title)
	default:
	}
}
