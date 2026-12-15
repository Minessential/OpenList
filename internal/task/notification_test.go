package task

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/OpenListTeam/tache"
)

type recordingService struct {
	mu     sync.Mutex
	events []notify.Event
}

func (s *recordingService) Publish(e notify.Event) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
	return true
}
func (s *recordingService) Configure(notify.Config) error        { return nil }
func (s *recordingService) Test(uint) (notify.TestResult, error) { return notify.TestResult{}, nil }
func (s *recordingService) TestStatus(string, uint) (notify.TestResult, bool) {
	return notify.TestResult{}, false
}
func (s *recordingService) Shutdown(context.Context) {}
func installRecorder(t *testing.T) *recordingService {
	t.Helper()
	s := &recordingService{}
	t.Cleanup(notify.SetService(s))
	old := conf.Conf
	conf.Conf = conf.DefaultConfig(t.TempDir())
	t.Cleanup(func() { conf.Conf = old })
	return s
}

type lifecycleTask struct {
	TaskExtension
	runs               int
	failures           int
	done               chan struct{}
	succeedAfterCancel bool
}

func (t *lifecycleTask) Run() error {
	t.runs++
	if t.succeedAfterCancel {
		t.Cancel()
		return nil
	}
	if t.runs <= t.failures {
		return errors.New("transient")
	}
	return nil
}
func (t *lifecycleTask) OnSucceeded() {
	t.NotifyTask("server_download", true)
	if t.done != nil {
		close(t.done)
	}
}
func (t *lifecycleTask) OnFailed() { t.NotifyTask("server_download", false) }
func (t *lifecycleTask) SetState(s tache.State) {
	t.TaskExtension.SetState(s)
	if s == tache.StateFailed && t.done != nil {
		close(t.done)
	}
}

func TestTaskNotificationsUseRealManagerFinalCallbacks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		want     notify.Kind
		runs     int
	}{{"success", 0, notify.TaskSucceeded, 1}, {"retry success", 2, notify.TaskSucceeded, 3}, {"final failure", 9, notify.TaskFailed, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := installRecorder(t)
			task := &lifecycleTask{failures: tc.failures, done: make(chan struct{})}
			manager := tache.NewManager[*lifecycleTask](tache.WithWorks(1), tache.WithMaxRetry(2))
			manager.Add(task)
			select {
			case <-task.done:
			case <-time.After(3 * time.Second):
				t.Fatal("task did not finish")
			}
			recorder.mu.Lock()
			defer recorder.mu.Unlock()
			if len(recorder.events) != 1 || recorder.events[0].Kind != tc.want || task.runs != tc.runs {
				t.Fatalf("events=%+v runs=%d", recorder.events, task.runs)
			}
		})
	}
}

func TestTaskCancellationAndPauseCannotPublishFailureOrSuccess(t *testing.T) {
	recorder := installRecorder(t)
	for _, success := range []bool{true, false} {
		var task TaskExtension
		ctx, cancel := context.WithCancel(context.Background())
		task.SetCtx(ctx)
		task.SetCancelFunc(cancel)
		task.SetID("cancel-test")
		task.SetState(tache.StateRunning)
		task.Cancel()
		task.SetState(tache.StateFailing)
		task.NotifyTask("server_download", success)
	}
	var paused TaskExtension
	var returnedCancellation TaskExtension
	returnedCancellation.SetCtx(context.Background())
	returnedCancellation.SetID("returned-cancellation")
	returnedCancellation.SetErr(context.Canceled)
	returnedCancellation.NotifyTask("upload", false)
	paused.SetCtx(context.Background())
	paused.SetID("pause-test")
	paused.SuppressTaskNotification()
	paused.NotifyTask("server_download", false)
	task := &lifecycleTask{succeedAfterCancel: true}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	task.SetCtx(ctx)
	task.SetCancelFunc(cancel)
	task.SetID("ignored-cancel")
	task.SetRetry(0, 0)
	tache.Worker[*lifecycleTask]{}.Execute(task)
	if len(recorder.events) != 0 {
		t.Fatalf("cancellation generated events: %+v", recorder.events)
	}
}

func TestTaskManualRetryAndPersistence(t *testing.T) {
	recorder := installRecorder(t)
	var task TaskExtension
	task.SetCtx(context.Background())
	task.SetID("persisted")
	task.SetRetry(0, 2)
	task.NotifyTask("copy", false)
	task.NotifyTask("copy", false)
	encoded, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	var restored TaskExtension
	if err = json.Unmarshal(encoded, &restored); err != nil {
		t.Fatal(err)
	}
	restored.SetCtx(context.Background())
	restored.NotifyTask("copy", false)
	if len(recorder.events) != 1 {
		t.Fatalf("historical final event replayed: %d", len(recorder.events))
	}
	restored.SetRetry(0, 2)
	restored.NotifyTask("copy", true)
	if len(recorder.events) != 2 || recorder.events[0].RunID == recorder.events[1].RunID {
		t.Fatal("manual retry reused terminal batch")
	}
}

func TestTaskPauseResumeCreatesNewRunAndDeadlineIsFailure(t *testing.T) {
	recorder := installRecorder(t)
	var task TaskExtension
	task.SetID("resume")
	task.SetCtx(context.Background())
	task.SetRetry(0, 1)
	task.SuppressTaskNotification()
	task.NotifyTask("server_download", false)
	task.SetCtx(context.Background())
	task.SetRetry(0, 1)
	task.NotifyTask("server_download", true)
	if len(recorder.events) != 1 || recorder.events[0].Kind != notify.TaskSucceeded {
		t.Fatal(recorder.events)
	}
	task.SetRetry(0, 0)
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	task.SetCtx(ctx)
	task.NotifyTask("server_download", false)
	if len(recorder.events) != 2 || recorder.events[1].Kind != notify.TaskFailed {
		t.Fatal(recorder.events)
	}
}
