package fs

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/tache"
)

// tache.Base is not synchronized. Keep all download runtime access under one
// lock, and invoke persistence after unlocking because it marshals this task.
// A pointer avoids copying a mutex when persisted tasks are decoded.
type serverDownloadRuntime struct {
	sync.Mutex
	persist         func()
	callbackPending bool
}

func (t *ServerDownloadTask) setCallbackPending(pending bool) {
	r := t.runtimeState()
	r.Lock()
	r.callbackPending = pending
	r.Unlock()
}

// tache temporarily enters StateCanceled before invoking its final callback.
// A resume request must wait for that callback to finish the old notification run.
func (t *ServerDownloadTask) IsExecutionComplete() bool {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return !r.callbackPending
}

var serverDownloadInitMu sync.Mutex

func (t *ServerDownloadTask) runtimeState() *serverDownloadRuntime {
	serverDownloadInitMu.Lock()
	defer serverDownloadInitMu.Unlock()
	if t.runtime == nil {
		t.runtime = &serverDownloadRuntime{}
	}
	return t.runtime
}
func (t *ServerDownloadTask) SetPersist(f func()) {
	r := t.runtimeState()
	r.Lock()
	r.persist = f
	r.Unlock()
}
func (t *ServerDownloadTask) Persist() {
	r := t.runtimeState()
	r.Lock()
	f := r.persist
	r.Unlock()
	if f != nil {
		f()
	}
}
func (t *ServerDownloadTask) MarshalJSON() ([]byte, error) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	type alias ServerDownloadTask
	return json.Marshal((*alias)(t))
}
func (t *ServerDownloadTask) CtxDone() <-chan struct{} { return t.Ctx().Done() }
func (t *ServerDownloadTask) Cancel() {
	t.SuppressTaskNotification()
	r := t.runtimeState()
	r.Lock()
	t.Base.Cancel()
	r.Unlock()
	t.Persist()
}
func (t *ServerDownloadTask) SetPaused(paused bool) {
	if paused {
		t.SuppressTaskNotification()
	}
	r := t.runtimeState()
	r.Lock()
	t.Paused = paused
	t.FailedReason = ""
	if paused {
		t.Status = "paused"
	} else {
		t.Status = "queued for resume"
	}
	r.Unlock()
	t.Persist()
}
func (t *ServerDownloadTask) IsPaused() bool {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.Paused
}
func (t *ServerDownloadTask) setStatus(s string) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	if !t.Paused {
		t.Status = s
	}
}
func (t *ServerDownloadTask) setFailedReason(s string) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	if !t.Paused {
		t.FailedReason = s
	}
}

// DownloadSnapshot contains only the fields that change while a worker runs.
type DownloadSnapshot struct {
	DownloadedBytes, ResumeOffset  int64
	Paused                         bool
	PartialLocalPath, FailedReason string
}

func (t *ServerDownloadTask) DownloadSnapshot() DownloadSnapshot {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return DownloadSnapshot{t.DownloadedBytes, t.ResumeOffset, t.Paused, t.PartialLocalPath, t.FailedReason}
}

func (t *ServerDownloadTask) GetProgress() float64 {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.Base.GetProgress()
}
func (t *ServerDownloadTask) SetProgress(v float64) {
	r := t.runtimeState()
	r.Lock()
	t.Base.SetProgress(v)
	r.Unlock()
	t.Persist()
}

func (t *ServerDownloadTask) GetState() tache.State {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.Base.GetState()
}
func (t *ServerDownloadTask) SetState(v tache.State) {
	r := t.runtimeState()
	r.Lock()
	t.Base.SetState(v)
	r.Unlock()
	t.Persist()
}

func (t *ServerDownloadTask) GetID() string {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.Base.GetID()
}
func (t *ServerDownloadTask) SetID(v string) {
	r := t.runtimeState()
	r.Lock()
	t.Base.SetID(v)
	r.Unlock()
	t.Persist()
}

func (t *ServerDownloadTask) GetErr() error {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.TaskExtension.GetErr()
}
func (t *ServerDownloadTask) SetErr(v error) {
	r := t.runtimeState()
	r.Lock()
	t.TaskExtension.SetErr(v)
	r.Unlock()
	t.Persist()
}

func (t *ServerDownloadTask) GetTotalBytes() int64 {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.TaskExtension.GetTotalBytes()
}
func (t *ServerDownloadTask) SetTotalBytes(v int64) {
	r := t.runtimeState()
	r.Lock()
	t.TaskExtension.SetTotalBytes(v)
	r.Unlock()
}

func (t *ServerDownloadTask) GetCreator() *model.User {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.TaskExtension.GetCreator()
}
func (t *ServerDownloadTask) SetCreator(v *model.User) {
	r := t.runtimeState()
	r.Lock()
	t.TaskExtension.SetCreator(v)
	r.Unlock()
	t.Persist()
}

func (t *ServerDownloadTask) GetStartTime() *time.Time {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	v := t.TaskExtension.GetStartTime()
	if v == nil {
		return nil
	}
	copy := *v
	return &copy
}
func (t *ServerDownloadTask) SetStartTime(v time.Time) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	t.TaskExtension.SetStartTime(v)
}

func (t *ServerDownloadTask) GetEndTime() *time.Time {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	v := t.TaskExtension.GetEndTime()
	if v == nil {
		return nil
	}
	copy := *v
	return &copy
}
func (t *ServerDownloadTask) SetEndTime(v time.Time) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	t.TaskExtension.SetEndTime(v)
}

func (t *ServerDownloadTask) ClearEndTime() {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	t.TaskExtension.ClearEndTime()
}
func (t *ServerDownloadTask) SetCtx(v context.Context) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	t.TaskExtension.SetCtx(v)
}
func (t *ServerDownloadTask) Ctx() context.Context {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.Base.Ctx()
}
func (t *ServerDownloadTask) SetCancelFunc(v context.CancelFunc) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	t.Base.SetCancelFunc(v)
}
func (t *ServerDownloadTask) SetRetry(v, m int) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	t.TaskExtension.SetRetry(v, m)
}
func (t *ServerDownloadTask) GetRetry() (int, int) {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	return t.Base.GetRetry()
}
