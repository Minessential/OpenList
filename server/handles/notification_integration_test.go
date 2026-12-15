package handles

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notificationconfig"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestNotificationSavedConfigToLocalApprise(t *testing.T) {
	previous := conf.Conf
	previousDB := db.GetDb()
	conf.Conf = conf.DefaultConfig(t.TempDir())
	defer func() {
		db.Close()
		conf.Conf = previous
		if previousDB != nil {
			db.Init(previousDB)
		}
	}()
	path := filepath.Join(t.TempDir(), "notification-smoke.db")
	open := func() {
		database, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: logger.Discard})
		if err != nil {
			t.Fatal(err)
		}
		db.Init(database)
	}
	open()
	received := make(chan string, 8)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Title string   `json:"title"`
			Body  string   `json:"body"`
			URLs  []string `json:"urls"`
		}
		if json.NewDecoder(r.Body).Decode(&payload) != nil || r.URL.Path != "/local/notify/" || r.Header.Get("Authorization") != "Bearer TEST_SECRET_TOKEN" || len(payload.URLs) != 1 || payload.URLs[0] != "json://TEST_SECRET_DESTINATION" {
			t.Error("saved credentials or protocol not applied")
		}
		if strings.Contains(payload.Body, "TEST_SECRET") {
			t.Error("credentials in message content")
		}
		received <- payload.Title
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"error":null}`))
	}))
	defer upstream.Close()
	config := notify.DefaultConfig()
	config.Apprise = notify.AppriseConfig{Endpoint: upstream.URL + "/local/notify/", URLs: []string{"json://TEST_SECRET_DESTINATION"}, BearerToken: "TEST_SECRET_TOKEN"}
	config.Events[notify.TaskSucceeded] = true
	config.MaxRetries = 0
	admin := &model.User{ID: 42, Role: model.ADMIN}
	raw, _ := json.Marshal(config)
	restore := notify.SetService(nil)
	defer restore()
	c, w := notificationContext("POST", "/", string(raw), admin)
	SaveNotificationConfig(c)
	if responseCode(t, w) != 200 || strings.Contains(w.Body.String(), "TEST_SECRET") {
		t.Fatal("configuration save failed or exposed credentials")
	}
	// Close/reopen the file database and reconstruct the service, as startup does.
	db.Close()
	open()
	loaded, err := notificationconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	dispatcher, err := notify.NewDispatcher(loaded, notify.Options{})
	if err != nil {
		t.Fatal(err)
	}
	reset := notify.SetService(dispatcher)
	defer reset()
	defer dispatcher.Shutdown(context.Background())
	c, w = notificationContext("GET", "/", "", admin)
	GetNotificationConfig(c)
	if responseCode(t, w) != 200 || strings.Contains(w.Body.String(), "TEST_SECRET") {
		t.Fatal("configuration read exposed credentials")
	}
	c, w = notificationContext("POST", "/", "{}", admin)
	TestNotification(c)
	var result struct {
		Data notify.TestResult `json:"data"`
	}
	if responseCode(t, w) != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil {
		t.Fatal("test not queued")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		c, w = notificationContext("GET", "/?id="+result.Data.ID, "", admin)
		GetNotificationTest(c)
		if json.Unmarshal(w.Body.Bytes(), &result) != nil {
			t.Fatal("invalid status")
		}
		if result.Data.Status == "succeeded" {
			break
		}
		if result.Data.Status == "failed" || time.Now().After(deadline) {
			t.Fatal("local Apprise test did not succeed")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case title := <-received:
		if title != "OpenList notification test" {
			t.Fatal(title)
		}
	default:
		t.Fatal("test success without local request")
	}
	config.Enabled = true
	raw, _ = json.Marshal(config)
	c, w = notificationContext("POST", "/", string(raw), admin)
	SaveNotificationConfig(c)
	if responseCode(t, w) != 200 {
		t.Fatal("enable failed")
	}
	for _, kind := range []notify.Kind{notify.TaskSucceeded, notify.TaskFailed, notify.StorageFailed, notify.StorageRecovered} {
		if !notify.Publish(notify.Event{Kind: kind, ObjectID: "fixture", TaskType: "server_download", RunID: "run"}) {
			t.Fatal("enabled event rejected", kind)
		}
	}
	titles := map[string]bool{}
	for range 4 {
		select {
		case title := <-received:
			titles[title] = true
		case <-time.After(3 * time.Second):
			t.Fatal("business event missing")
		}
	}
	if len(titles) != 4 {
		t.Fatal("event kinds collapsed")
	}
}
