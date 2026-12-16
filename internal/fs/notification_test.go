package fs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/tache"
)

type fsNotificationRecorder struct {
	events     []notify.Event
	dispatcher *notify.Dispatcher
}

func (r *fsNotificationRecorder) Publish(e notify.Event) bool {
	r.events = append(r.events, e)
	if r.dispatcher != nil {
		return r.dispatcher.Publish(e)
	}
	return true
}

type fsNotificationProvider chan notify.Message

func (p fsNotificationProvider) Send(_ context.Context, m notify.Message) error {
	p <- m
	return nil
}

const privateDownloadError = "source unavailable: https://user:password@download.invalid/source?signature=private-signature"

func (*fsNotificationRecorder) Configure(notify.Config) error        { return nil }
func (*fsNotificationRecorder) Test(uint) (notify.TestResult, error) { return notify.TestResult{}, nil }
func (*fsNotificationRecorder) TestStatus(string, uint) (notify.TestResult, bool) {
	return notify.TestResult{}, false
}
func (*fsNotificationRecorder) Shutdown(context.Context) {}
func fsRecordNotifications(t *testing.T) *fsNotificationRecorder {
	t.Helper()
	r := &fsNotificationRecorder{}
	t.Cleanup(notify.SetService(r))
	previous := conf.Conf
	conf.Conf = conf.DefaultConfig(t.TempDir())
	t.Cleanup(func() { conf.Conf = previous })
	return r
}

// The fake source executes the real ServerDownloadTask.Run and tache worker.
type notificationSource struct {
	driver.Driver
	storage            model.Storage
	data               []byte
	calls              int
	fail               bool
	interrupt          func()
	succeedImmediately bool
}

func (s *notificationSource) Config() driver.Config      { return driver.Config{NoCache: true} }
func (s *notificationSource) GetStorage() *model.Storage { return &s.storage }
func (s *notificationSource) Get(context.Context, string) (model.Obj, error) {
	return &model.Object{Name: "source.bin", Size: int64(len(s.data))}, nil
}
func (s *notificationSource) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	expiration := time.Duration(0)
	return &model.Link{Expiration: &expiration, RangeReader: stream.RangeReaderFunc(func(ctx context.Context, r http_range.Range) (io.ReadCloser, error) {
		s.calls++
		if s.interrupt != nil {
			s.interrupt()
			return nil, context.Canceled
		}
		if s.fail {
			return nil, errors.New(privateDownloadError)
		}
		if s.calls == 1 && !s.succeedImmediately {
			return io.NopCloser(io.MultiReader(bytes.NewReader(s.data[:3]), failingNotificationReader{})), nil
		}
		return io.NopCloser(bytes.NewReader(s.data[r.Start : r.Start+r.Length])), nil
	})}, nil
}

type failingNotificationReader struct{}

type notificationHooks interface {
	SetCtx(context.Context)
	SetID(string)
	OnSucceeded()
	OnFailed()
}

func TestTaskNotificationAdapterMapping(t *testing.T) {
	for _, tc := range []struct {
		name, taskType string
		makeTask       func() notificationHooks
	}{
		{"upload", "upload", func() notificationHooks { return &UploadTask{storage: &notificationSource{}} }},
		{"copy", "copy", func() notificationHooks { return &FileTransferTask{TaskType: copy} }},
		{"move", "move", func() notificationHooks { return &FileTransferTask{TaskType: move} }},
		{"merge", "copy", func() notificationHooks { return &FileTransferTask{TaskType: merge} }},
		{"decompress", "decompress", func() notificationHooks { return &ArchiveDownloadTask{} }},
		{"decompress_upload", "decompress_upload", func() notificationHooks { return &ArchiveContentUploadTask{} }},
		{"seed_generate", "seed_generate", func() notificationHooks { return &SeedGenerateTask{} }},
		{"server_download", "server_download", func() notificationHooks { return &ServerDownloadTask{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := fsRecordNotifications(t)
			for _, success := range []bool{false, true} {
				task := tc.makeTask()
				task.SetCtx(context.Background())
				task.SetID(tc.name)
				before := len(recorder.events)
				kind := notify.TaskFailed
				if success {
					task.OnSucceeded()
					kind = notify.TaskSucceeded
				} else {
					task.OnFailed()
				}
				if len(recorder.events) != before+1 || recorder.events[before].TaskType != tc.taskType || recorder.events[before].Kind != kind {
					t.Fatal(recorder.events)
				}
			}
		})
	}
}

func (failingNotificationReader) Read([]byte) (int, error) {
	return 0, errors.New(privateDownloadError)
}

func TestServerDownloadNotificationLifecycle(t *testing.T) {
	for _, mode := range []string{"success", "retry_success", "final_failure", "pause_resume", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			recorder := fsRecordNotifications(t)
			messages := make(fsNotificationProvider, 4)
			config := notify.DefaultConfig()
			config.Enabled = true
			config.Events[notify.TaskSucceeded] = true
			config.Apprise = notify.AppriseConfig{Endpoint: "http://localhost/notify/", URLs: []string{"json://localhost"}}
			dispatcher, err := notify.NewDispatcher(config, notify.Options{Factory: func(notify.Config) (notify.Provider, error) {
				return messages, nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer dispatcher.Shutdown(context.Background())
			recorder.dispatcher = dispatcher
			source := &notificationSource{data: []byte("notification download fixture"), storage: model.Storage{MountPath: "/notify-test/" + mode}, succeedImmediately: mode == "success"}
			task := &ServerDownloadTask{SrcStorage: source, SrcPath: "/挂载/资料/下载文件.bin", SrcActualPath: "/source.bin", DstLocalPath: filepath.Join(t.TempDir(), "保存目录", "result.bin")}
			task.SetID(mode)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			task.SetCtx(ctx)
			task.SetCancelFunc(cancel)
			task.SetRetry(0, 1)
			if mode == "final_failure" {
				source.fail = true
			}
			if mode == "pause_resume" || mode == "cancel" {
				source.interrupt = func() {
					if mode == "pause_resume" {
						task.SuppressTaskNotification()
						task.SetPaused(true)
					}
					task.Cancel()
				}
			}
			tache.Worker[*ServerDownloadTask]{}.Execute(task)
			if mode == "cancel" || mode == "pause_resume" {
				if len(recorder.events) != 0 {
					t.Fatal("cancel/pause notified", recorder.events)
				}
				if mode == "cancel" {
					return
				}
				source.interrupt = nil
				task.SetPaused(false)
				ctx2, cancel2 := context.WithCancel(context.Background())
				defer cancel2()
				task.SetCtx(ctx2)
				task.SetCancelFunc(cancel2)
				task.SetRetry(0, 1)
				task.SetState(tache.StateWaitingRetry)
				task.SetErr(nil)
				tache.Worker[*ServerDownloadTask]{}.Execute(task)
			}
			want := notify.TaskSucceeded
			if mode == "final_failure" {
				want = notify.TaskFailed
			}
			if len(recorder.events) != 1 || recorder.events[0].Kind != want || recorder.events[0].TaskType != "server_download" {
				t.Fatalf("events=%+v", recorder.events)
			}
			event := recorder.events[0]
			if event.FileName != "下载文件.bin" || event.TargetPath != task.DstLocalPath {
				t.Fatalf("download details=%+v", event)
			}
			select {
			case message := <-messages:
				label, wrongLabel := "Saved path: ", "Target path: "
				if mode == "final_failure" {
					label, wrongLabel = wrongLabel, label
				}
				if !strings.Contains(message.Body, "\nFile: 下载文件.bin\n"+label+task.DstLocalPath+"\n") || strings.Contains(message.Body, wrongLabel) {
					t.Fatalf("wrong download message: %+v", message)
				}
				for _, secret := range []string{"source unavailable", "download.invalid", "signature", "password", "source.bin", "server download [", ".openlist.part"} {
					if strings.Contains(message.Title+message.Body, secret) {
						t.Fatalf("message contains %q: %+v", secret, message)
					}
				}
			case <-time.After(time.Second):
				t.Fatal("notification message did not arrive")
			}
			if !task.IsExecutionComplete() {
				t.Fatal("final callback left execution pending")
			}
			if mode == "final_failure" {
				task.OnFailed()
			} else {
				task.OnSucceeded()
			}
			if len(recorder.events) != 1 {
				t.Fatal("duplicate callback notified", recorder.events)
			}
			if mode != "final_failure" {
				got, err := os.ReadFile(task.DstLocalPath)
				if err != nil || !bytes.Equal(got, source.data) {
					t.Fatalf("download=%q error=%v", got, err)
				}
			}
			wantCalls := 2
			if mode == "success" {
				wantCalls = 1
			}
			if source.calls != wantCalls {
				t.Fatalf("expected %d source attempts, got %d", wantCalls, source.calls)
			}
		})
	}
}

func TestServerDownloadNotificationDetailsFallbackAndSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name, srcPath, actualPath, targetPath, wantName string
	}{
		{"virtual path", "/挂载/通知.txt", "/internal.bin", filepath.Join("saved", "local.bin"), "通知.txt"},
		{"storage path fallback", "", "/目录/恢复.txt", filepath.Join("saved", "local.bin"), "恢复.txt"},
		{"local path fallback", "", "", filepath.Join("保存目录", "最终.txt"), "最终.txt"},
		{"empty", "", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := fsRecordNotifications(t)
			task := &ServerDownloadTask{SrcPath: tc.srcPath, SrcActualPath: tc.actualPath, DstLocalPath: tc.targetPath}
			task.SetCtx(context.Background())
			task.SetID("snapshot")
			task.SetRetry(0, 1)
			task.OnFailed()
			task.SrcPath, task.SrcActualPath, task.DstLocalPath = "changed", "changed", "changed"
			if len(recorder.events) != 1 || recorder.events[0].FileName != tc.wantName || recorder.events[0].TargetPath != tc.targetPath {
				t.Fatalf("snapshot=%+v", recorder.events)
			}
			encoded, err := json.Marshal(task)
			if err != nil {
				t.Fatal(err)
			}
			var restored ServerDownloadTask
			if err := json.Unmarshal(encoded, &restored); err != nil {
				t.Fatal(err)
			}
			restored.SetCtx(context.Background())
			restored.OnFailed()
			if len(recorder.events) != 1 {
				t.Fatal("historical callback replayed", recorder.events)
			}
			restored.SetRetry(0, 1)
			restored.OnSucceeded()
			if len(recorder.events) != 2 || recorder.events[0].RunID == recorder.events[1].RunID || recorder.events[1].FileName != "changed" || recorder.events[1].TargetPath != "changed" {
				t.Fatal("manual retry did not capture a new snapshot", recorder.events)
			}
		})
	}
}

func TestSeedSaveRegistrationIsSilentAndFinishNotifiesOnce(t *testing.T) {
	recorder := fsRecordNotifications(t)
	old := SeedSaveTaskManager
	SeedSaveTaskManager = tache.NewManager[*SeedSaveTask](tache.WithRunning(false))
	defer func() { SeedSaveTaskManager = old }()
	task := NewSeedSaveTask(context.Background(), nil, "credential-bearing title must not leave task")
	if len(recorder.events) != 0 {
		t.Fatal("temporary succeeded registration notified")
	}
	task.Finish(nil)
	task.Finish(nil)
	if len(recorder.events) != 1 || recorder.events[0].TaskType != "seed_save" || recorder.events[0].Kind != notify.TaskSucceeded {
		t.Fatal(recorder.events)
	}
	failed := NewSeedSaveTask(context.Background(), nil, "failure")
	failed.Finish(errors.New("private source error"))
	canceled := NewSeedSaveTask(context.Background(), nil, "canceled")
	canceled.Cancel()
	canceled.Finish(context.Canceled)
	if len(recorder.events) != 2 || recorder.events[1].Kind != notify.TaskFailed {
		t.Fatal(recorder.events)
	}
}
