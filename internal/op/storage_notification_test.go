package op

import (
	"context"
	"errors"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
)

type storageEventService struct{ events []notify.Event }

func (*storageEventService) Configure(notify.Config) error { return nil }
func (s *storageEventService) Publish(e notify.Event) bool {
	s.events = append(s.events, e)
	return true
}
func (*storageEventService) Test(uint) (notify.TestResult, error) { return notify.TestResult{}, nil }
func (*storageEventService) TestStatus(string, uint) (notify.TestResult, bool) {
	return notify.TestResult{}, false
}
func (*storageEventService) Shutdown(context.Context) {}
func TestStorageNotificationTransitions(t *testing.T) {
	service := &storageEventService{}
	defer notify.SetService(service)()
	s := model.Storage{ID: 991001, Driver: "fake"}
	clearStorageNotification(s.ID)
	defer clearStorageNotification(s.ID)
	s.Status = WORK
	savedStorageNotification(s)
	s.Status = "SECRET_ERROR"
	savedStorageNotification(s)
	firstRun := service.events[0].RunID
	s.Status = "changed SECRET_ERROR"
	savedStorageNotification(s)
	s.MountPath = "/renamed"
	s.Status = WORK
	savedStorageNotification(s)
	s.Status = "failed"
	savedStorageNotification(s)
	if len(service.events) != 3 || service.events[0].Kind != notify.StorageFailed || service.events[1].Kind != notify.StorageRecovered || service.events[2].Kind != notify.StorageFailed || service.events[2].RunID == firstRun {
		t.Fatalf("transitions: %+v", service.events)
	}
	clearStorageNotification(s.ID)
	seedStorageNotification(s)
	savedStorageNotification(s)
	if len(service.events) != 3 {
		t.Fatal("restart failure replay")
	}
	s.Status = WORK
	savedStorageNotification(s)
	if len(service.events) != 4 {
		t.Fatal("restart recovery missing")
	}
	s.Disabled = true
	savedStorageNotification(s)
	s.Disabled = false
	s.Status = WORK
	savedStorageNotification(s)
	if len(service.events) != 4 {
		t.Fatal("disabled recovery emitted")
	}
}

type notificationDriver struct {
	model.Storage
	driver.Driver
	addition  struct{}
	panicInit bool
	fail      bool
}

func (d *notificationDriver) Config() driver.Config                  { return driver.Config{Name: "notification-fake"} }
func (d *notificationDriver) Drop(context.Context) error             { return nil }
func (d *notificationDriver) GetStorage() *model.Storage             { return &d.Storage }
func (d *notificationDriver) SetStorage(s model.Storage)             { d.Storage = s }
func (d *notificationDriver) GetAddition() driver.Additional         { return &d.addition }
func (*notificationDriver) IsInformationalStatus(status string) bool { return status == "SMS prompt" }
func (d *notificationDriver) Init(context.Context) error {
	d.Status = "transient"
	MustSaveDriverStorage(d)
	if d.panicInit {
		panic("SECRET_PANIC")
	}
	if d.fail {
		return errors.New("SECRET_FAILURE")
	}
	return nil
}
func TestStorageNotificationInitAndMissingDriver(t *testing.T) {
	service := &storageEventService{}
	defer notify.SetService(service)()
	for _, mode := range []string{"normal", "failure", "panic", "addition"} {
		t.Run(mode, func(t *testing.T) {
			s := model.Storage{MountPath: "/notification-test-" + mode, Driver: "notification-fake", Addition: "{}"}
			if err := db.CreateStorage(&s); err != nil {
				t.Fatal(err)
			}
			defer db.DeleteStorageById(s.ID)
			defer clearStorageNotification(s.ID)
			defer storagesMap.Delete(s.MountPath)
			if mode == "addition" {
				s.Addition = "{"
			}
			before := len(service.events)
			d := &notificationDriver{panicInit: mode == "panic", fail: mode == "failure"}
			_ = initStorage(context.Background(), s, d)
			want := 1
			if mode == "normal" {
				want = 0
			}
			if len(service.events)-before != want {
				t.Fatalf("mode %s: %d events", mode, len(service.events)-before)
			}
			if want == 1 {
				category := mode
				if mode == "failure" {
					category = "mount"
				}
				if service.events[before].Category != category {
					t.Fatal("missing safe failure category")
				}
			}
		})
	}
	s := model.Storage{MountPath: "/notification-missing-driver", Driver: "notification-no-such-driver"}
	if err := db.CreateStorage(&s); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteStorageById(s.ID)
	defer clearStorageNotification(s.ID)
	before := len(service.events)
	if LoadStorage(context.Background(), s) == nil || len(service.events) != before+1 {
		t.Fatal("missing driver failure missing")
	}
	clearStorageNotification(s.ID)
	stored, err := db.GetStorageById(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	_ = LoadStorage(context.Background(), *stored)
	if len(service.events) != before+1 {
		t.Fatal("missing driver restart replay")
	}
}

func TestStorageNotificationInformationalStatusAndRestart(t *testing.T) {
	old, existed := driverMap["notification-info"]
	driverMap["notification-info"] = func() driver.Driver { return &notificationDriver{} }
	defer func() {
		if existed {
			driverMap["notification-info"] = old
		} else {
			delete(driverMap, "notification-info")
		}
	}()
	service := &storageEventService{}
	defer notify.SetService(service)()
	s := model.Storage{MountPath: "/notification-info", Driver: "notification-info", Addition: "{}"}
	if err := db.CreateStorage(&s); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteStorageById(s.ID)
	defer clearStorageNotification(s.ID)
	defer storagesMap.Delete(s.MountPath)
	d := &notificationDriver{}
	if err := initStorage(context.Background(), s, d); err != nil {
		t.Fatal(err)
	}
	// Simulate a delayed UI-only status save after Init has returned.
	d.Status = "SMS prompt"
	MustSaveDriverStorage(d)
	if len(service.events) != 0 {
		t.Fatal("informational status emitted failure")
	}
	stored, err := db.GetStorageById(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	clearStorageNotification(s.ID)
	if err := LoadStorage(context.Background(), *stored); err != nil {
		t.Fatal(err)
	}
	if len(service.events) != 0 {
		t.Fatal("informational restart emitted recovery")
	}
	d.Status = "real failure"
	MustSaveDriverStorage(d)
	d.Status = "SMS prompt"
	MustSaveDriverStorage(d)
	if len(service.events) != 1 {
		t.Fatal("informational status changed failure baseline")
	}
	d.Status = WORK
	MustSaveDriverStorage(d)
	if len(service.events) != 2 || service.events[1].Kind != notify.StorageRecovered {
		t.Fatal("real recovery missing")
	}
}

func TestStorageNotificationUpdateRuntimeDisableDelete(t *testing.T) {
	service := &storageEventService{}
	defer notify.SetService(service)()
	s := model.Storage{MountPath: "/notification-update", Driver: "notification-fake", Addition: "{}", Status: "persisted failure"}
	if err := db.CreateStorage(&s); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteStorageById(s.ID)
	defer clearStorageNotification(s.ID)
	defer storagesMap.Delete(s.MountPath)
	defer storagesMap.Delete("/notification-renamed")
	d := &notificationDriver{}
	d.SetStorage(s)
	storagesMap.Store(s.MountPath, d)
	// A client submits work, but the database baseline is failed. Rename keeps ID.
	updated := s
	updated.Status = WORK
	updated.MountPath = "/notification-renamed"
	if err := UpdateStorage(context.Background(), updated); err != nil {
		t.Fatal(err)
	}
	if len(service.events) != 1 || service.events[0].Kind != notify.StorageRecovered {
		t.Fatal("trusted forged client status instead of DB")
	}
	d.Status = "runtime failure"
	MustSaveDriverStorage(d)
	d.Status = "new runtime failure"
	MustSaveDriverStorage(d)
	if len(service.events) != 2 || service.events[1].Kind != notify.StorageFailed {
		t.Fatal("runtime transition")
	}
	if err := DisableStorage(context.Background(), s.ID); err != nil {
		t.Fatal(err)
	}
	if len(service.events) != 2 {
		t.Fatal("disable emitted event")
	}
	if err := DeleteStorageById(context.Background(), s.ID); err != nil {
		t.Fatal(err)
	}
	storageNotifications.Lock()
	_, exists := storageNotifications.states[s.ID]
	storageNotifications.Unlock()
	if exists || len(service.events) != 2 {
		t.Fatal("delete retained tracking")
	}
}
