package task

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/notify"
)

// NotificationState persists logical execution identity, not delivery credentials.
// The pointer avoids copying a mutex when task structs are decoded or copied.
type NotificationState struct {
	mu            sync.Mutex
	runID         string
	finished      bool
	canceled      bool
	errorCanceled bool
	ctx           context.Context
}
type notificationJSON struct {
	RunID    string `json:"run_id"`
	Finished bool   `json:"finished"`
	Canceled bool   `json:"canceled"`
}

func (n *NotificationState) MarshalJSON() ([]byte, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return json.Marshal(notificationJSON{n.runID, n.finished, n.canceled})
}
func (n *NotificationState) UnmarshalJSON(data []byte) error {
	var v notificationJSON
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	n.runID = v.RunID
	n.finished = v.Finished
	n.canceled = v.Canceled
	return nil
}

var notificationInitMu sync.Mutex

func (t *TaskExtension) notificationState() *NotificationState {
	notificationInitMu.Lock()
	defer notificationInitMu.Unlock()
	if t.Notification == nil {
		t.Notification = &NotificationState{runID: rand.Text()}
	}
	return t.Notification
}

func (t *TaskExtension) resetNotification(retry int) {
	n := t.notificationState()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.runID == "" || (retry == 0 && (n.finished || n.canceled)) {
		n.runID = rand.Text()
		n.finished = false
		n.canceled = false
	}
}

// SuppressTaskNotification marks cancellation before the underlying task can finish.
func (t *TaskExtension) SuppressTaskNotification() {
	n := t.notificationState()
	n.mu.Lock()
	if !n.finished {
		n.canceled = true
	}
	n.mu.Unlock()
}
func (t *TaskExtension) Cancel() { t.SuppressTaskNotification(); t.Base.Cancel() }

// Keep the cancellation identity before tache serializes the error as text.
// A provider can return context.Canceled without canceling the parent context.
func (t *TaskExtension) SetErr(err error) {
	n := t.notificationState()
	n.mu.Lock()
	n.errorCanceled = errors.Is(err, context.Canceled)
	n.mu.Unlock()
	t.Base.SetErr(err)
}

// NotificationDetails contains optional strings captured by the task's final callback.
// Do not include task names, errors, source URLs or credentials.
type NotificationDetails struct {
	FileName   string
	TargetPath string
}

// NotifyTask is called only by final lifecycle callbacks, never per Run error.
// tache invokes OnFailed during StateFailing even for cancellation.
func (t *TaskExtension) NotifyTask(taskType string, succeeded bool, details ...NotificationDetails) {
	n := t.notificationState()
	n.mu.Lock()
	if n.finished {
		n.mu.Unlock()
		return
	}
	n.finished = true
	ctx := n.ctx
	canceled := n.canceled || (!succeeded && n.errorCanceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled))
	if succeeded && ctx != nil && ctx.Err() != nil {
		canceled = true
	}
	runID := n.runID
	n.mu.Unlock()
	// Persistence is owned by the task manager. Do not wait for it in publication.
	if canceled {
		return
	}
	kind := notify.TaskFailed
	if succeeded {
		kind = notify.TaskSucceeded
	}
	if taskType == "merge" {
		taskType = "copy"
	}
	event := notify.Event{Kind: kind, ObjectID: t.GetID(), TaskType: taskType, RunID: runID, OccurredAt: time.Now()}
	if taskType == "server_download" && len(details) > 0 {
		event.FileName = details[0].FileName
		event.TargetPath = details[0].TargetPath
	}
	notify.Publish(event)
}
