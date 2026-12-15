package op

import (
	"strconv"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils/random"
	log "github.com/sirupsen/logrus"
)

type storageNotificationState struct {
	known        bool
	failed       bool
	run          string
	initializing int
	pending      *model.Storage
	category     string
}

var storageNotifications = struct {
	sync.Mutex
	states map[uint]*storageNotificationState
}{states: make(map[uint]*storageNotificationState)}

func informationalStorageStatus(s model.Storage) bool {
	newDriver, err := GetDriver(s.Driver)
	if err != nil {
		return false
	}
	classifier, ok := newDriver().(driver.InformationalStatus)
	return ok && classifier.IsInformationalStatus(s.Status)
}

func hasStorageNotification(id uint) bool {
	storageNotifications.Lock()
	defer storageNotifications.Unlock()
	_, ok := storageNotifications.states[id]
	return ok
}

func seedStorageNotificationLocked(s model.Storage) *storageNotificationState {
	state, ok := storageNotifications.states[s.ID]
	if !ok {
		state = &storageNotificationState{}
		if !s.Disabled && s.Status != "" && s.Status != DISABLED && !informationalStorageStatus(s) {
			state.known = true
			state.failed = s.Status != WORK
			if state.failed {
				state.run = random.Token()
			}
		}
		storageNotifications.states[s.ID] = state
	}
	return state
}
func seedStorageNotification(s model.Storage) {
	storageNotifications.Lock()
	defer storageNotifications.Unlock()
	seedStorageNotificationLocked(s)
}
func clearStorageNotification(id uint) {
	storageNotifications.Lock()
	defer storageNotifications.Unlock()
	delete(storageNotifications.states, id)
}
func beginStorageNotification(s model.Storage) func() {
	storageNotifications.Lock()
	state := seedStorageNotificationLocked(s)
	state.initializing++
	storageNotifications.Unlock()
	return func() {
		storageNotifications.Lock()
		defer storageNotifications.Unlock()
		state := storageNotifications.states[s.ID]
		if state == nil {
			return
		}
		state.initializing--
		if state.initializing == 0 && state.pending != nil {
			snapshot := *state.pending
			state.pending = nil
			transitionStorageNotificationLocked(snapshot, state)
		}
	}
}
func savedStorageNotification(s model.Storage, categories ...string) {
	storageNotifications.Lock()
	defer storageNotifications.Unlock()
	if s.ID == 0 {
		return
	}
	if s.Disabled || s.Status == DISABLED {
		delete(storageNotifications.states, s.ID)
		return
	}
	state, ok := storageNotifications.states[s.ID]
	if !ok {
		state = &storageNotificationState{}
		storageNotifications.states[s.ID] = state
	}
	if state.initializing > 0 {
		return // rotating credential writes are not final mount results
	}
	state.category = "runtime"
	if len(categories) > 0 {
		state.category = categories[0]
	}
	transitionStorageNotificationLocked(s, state)
}
func transitionStorageNotificationLocked(s model.Storage, state *storageNotificationState) {
	if s.Disabled || s.Status == DISABLED {
		delete(storageNotifications.states, s.ID)
		return
	}
	if s.Status == "" || (state.category == "runtime" && informationalStorageStatus(s)) {
		return
	}
	failed := s.Status != WORK
	kind := notify.Kind("")
	if failed && (!state.known || !state.failed) {
		kind = notify.StorageFailed
		state.run = random.Token()
	}
	if !failed && state.known && state.failed {
		kind = notify.StorageRecovered
	}
	state.known = true
	state.failed = failed
	if kind != "" {
		// Publish is bounded/nonblocking and receives only a value snapshot. No status,
		// mount address, Addition, Remark or raw driver error can escape this adapter.
		notify.Publish(notify.Event{ID: random.Token(), Kind: kind, ObjectID: strconv.FormatUint(uint64(s.ID), 10), RunID: state.run, OccurredAt: time.Now(), Driver: s.Driver, Category: state.category})
	}
	if !failed {
		state.run = ""
	}
}

// Finish is the only initialization write eligible for a transition. Credential
// saves within Init are persisted normally but cannot become mount outcomes.
func finishStorageNotification(d driver.Driver, category string) {
	if err := saveDriverStorage(d); err != nil {
		log.Errorf("failed save driver storage: %s", err)
		return
	}
	snapshot := *d.GetStorage()
	// Init's result is authoritative even if a delayed display-only save races
	// with its final persistence. Status text is only used for runtime outcomes.
	if category == "success" {
		snapshot.Status = WORK
	}
	storageNotifications.Lock()
	defer storageNotifications.Unlock()
	if state := storageNotifications.states[snapshot.ID]; state != nil {
		state.pending = &snapshot
		state.category = category
	}
}
