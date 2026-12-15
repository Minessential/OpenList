package tool

import (
	"context"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"testing"
)

type notificationRecorder struct{ events []notify.Event }

func (r *notificationRecorder) Publish(e notify.Event) bool {
	r.events = append(r.events, e)
	return true
}
func (*notificationRecorder) Configure(notify.Config) error        { return nil }
func (*notificationRecorder) Test(uint) (notify.TestResult, error) { return notify.TestResult{}, nil }
func (*notificationRecorder) TestStatus(string, uint) (notify.TestResult, bool) {
	return notify.TestResult{}, false
}
func (*notificationRecorder) Shutdown(context.Context) {}

func TestOfflineTaskNotificationAdapterMapping(t *testing.T) {
	r := &notificationRecorder{}
	defer notify.SetService(r)()
	for _, success := range []bool{false, true} {
		d := &DownloadTask{}
		d.SetCtx(context.Background())
		d.SetID("download")
		transfer := &TransferTask{DeletePolicy: DeleteNever}
		transfer.SetCtx(context.Background())
		transfer.SetID("transfer")
		before := len(r.events)
		kind := notify.TaskFailed
		if success {
			d.OnSucceeded()
			transfer.OnSucceeded()
			kind = notify.TaskSucceeded
		} else {
			d.OnFailed()
			transfer.OnFailed()
		}
		if len(r.events) != before+2 || r.events[before].TaskType != "offline_download" || r.events[before+1].TaskType != "offline_download_transfer" || r.events[before].Kind != kind || r.events[before+1].Kind != kind {
			t.Fatal(r.events)
		}
	}
}
