package notificationconfig

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type fakeService struct{ configs []notify.Config }

func (s *fakeService) Configure(c notify.Config) error {
	s.configs = append(s.configs, c.Clone())
	return nil
}
func (*fakeService) Publish(notify.Event) bool            { return true }
func (*fakeService) Test(uint) (notify.TestResult, error) { return notify.TestResult{}, nil }
func (*fakeService) TestStatus(string, uint) (notify.TestResult, bool) {
	return notify.TestResult{}, false
}
func (*fakeService) Shutdown(context.Context) {}
func request(c notify.Config) Request {
	raw, _ := json.Marshal(c)
	var r Request
	_ = json.Unmarshal(raw, &r)
	return r
}
func TestPersistentSecretsAndFailure(t *testing.T) {
	previousConfig, previousDB := conf.Conf, db.GetDb()
	defer func() {
		conf.Conf = previousConfig
		if previousDB != nil {
			db.Init(previousDB)
		}
	}()
	conf.Conf = conf.DefaultConfig(t.TempDir())
	path := filepath.Join(t.TempDir(), "notification.db")
	var logs bytes.Buffer
	open := func() *gorm.DB {
		d, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: logger.New(log.New(&logs, "", 0), logger.Config{LogLevel: logger.Info, SlowThreshold: time.Millisecond})})
		if err != nil {
			t.Fatal(err)
		}
		db.Init(d)
		return d
	}
	d := open()
	service := &fakeService{}
	defer notify.SetService(service)()
	c, err := Load()
	if err != nil || c.Enabled {
		t.Fatalf("default: %v", err)
	}
	c.Apprise.Endpoint = "https://localhost/prefix/notify/"
	c.Apprise.URLs = []string{"json://TEST_SECRET_DESTINATION"}
	c.Apprise.BearerToken = "TEST_SECRET_TOKEN"
	view, err := Save(request(c))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(view)
	if strings.Contains(string(raw), "TEST_SECRET") || !view.Apprise.HasURLs {
		t.Fatalf("redaction: %s", raw)
	}
	for name, mutate := range map[string]func(*notify.Config){
		"version":  func(c *notify.Config) { c.Version = 2 },
		"provider": func(c *notify.Config) { c.Provider = "smtp" },
		"endpoint": func(c *notify.Config) { c.Apprise.Endpoint = "https://localhost/notify/?token=TEST_SECRET" },
		"userinfo": func(c *notify.Config) { c.Apprise.Endpoint = "https://user:TEST_SECRET@localhost/notify/" },
		"token":    func(c *notify.Config) { c.Apprise.BearerToken = "TEST_SECRET\r\n" },
		"urls":     func(c *notify.Config) { c.Apprise.URLs = []string{""} },
		"event":    func(c *notify.Config) { c.Events[notify.Kind("unknown")] = true },
		"task":     func(c *notify.Config) { c.TaskTypes = []string{"unknown"} },
		"retry":    func(c *notify.Config) { c.MaxRetries = 4 },
		"dedup":    func(c *notify.Config) { c.DedupWindowSeconds = 9 },
	} {
		invalid := c.Clone()
		mutate(&invalid)
		count := len(service.configs)
		if _, err = Save(request(invalid)); err != ErrInvalid || len(service.configs) != count {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}
	r := request(c)
	r.Apprise.URLs = nil
	r.Apprise.BearerToken = nil
	if _, err = Save(r); err != nil {
		t.Fatal(err)
	}
	sql, _ := d.DB()
	_ = sql.Close()
	d = open()
	loaded, err := Load()
	if err != nil || loaded.Apprise.BearerToken != c.Apprise.BearerToken || loaded.Apprise.URLs[0] != c.Apprise.URLs[0] {
		t.Fatalf("reopen: %v", err)
	}
	count := len(service.configs)
	r.TimeoutSeconds = 0
	if _, err = Save(r); err != ErrInvalid || len(service.configs) != count {
		t.Fatal("invalid config applied")
	}
	r.TimeoutSeconds = 10
	if err = d.Migrator().DropTable(&model.SettingItem{}); err != nil {
		t.Fatal(err)
	}
	if err = d.AutoMigrate(&model.SettingItem{}); err != nil {
		t.Fatal(err)
	}
	// SQLite trigger forces a write failure that would normally log bound JSON.
	stmt := &gorm.Statement{DB: d}
	if err = stmt.Parse(&model.SettingItem{}); err != nil {
		t.Fatal(err)
	}
	if err = d.Exec("CREATE TRIGGER reject_notification BEFORE INSERT ON " + stmt.Schema.Table + " BEGIN SELECT RAISE(FAIL, 'write rejected'); END").Error; err != nil {
		t.Fatal(err)
	}
	if _, err = Save(request(c)); err != ErrSave || len(service.configs) != count {
		t.Fatalf("write failure: %v", err)
	}
	if strings.Contains(logs.String(), "TEST_SECRET") {
		t.Fatal("secret in SQL logs")
	}
	if err = d.Exec("DROP TRIGGER reject_notification").Error; err != nil {
		t.Fatal(err)
	}
	empty := []string{}
	token := ""
	r.Apprise.URLs = &empty
	r.Apprise.BearerToken = &token
	if _, err = Save(r); err != nil {
		t.Fatal(err)
	}
	loaded, err = Load()
	if err != nil || len(loaded.Apprise.URLs) != 0 || loaded.Apprise.BearerToken != "" {
		t.Fatal("clear failed")
	}
	for _, corrupt := range []string{"{", `{"version":99}`} {
		if err = d.Model(&model.SettingItem{}).Where("key = ?", conf.NotificationConfig).Update("value", corrupt).Error; err != nil {
			t.Fatal(err)
		}
		if cfg, err := Load(); err != ErrInvalid || cfg.Enabled {
			t.Fatal("invalid stored config did not fail closed")
		}
		replacement := request(notify.DefaultConfig())
		if _, err = Save(replacement); err != ErrInvalid {
			t.Fatal("invalid config replaced without explicit reset")
		}
		replacement.ResetInvalid = true
		if _, err = Save(replacement); err != nil {
			t.Fatal(err)
		}
		if cfg, err := Load(); err != nil || cfg.Enabled || len(cfg.Apprise.URLs) != 0 {
			t.Fatal("reset failed")
		}
	}
	sql, _ = d.DB()
	_ = sql.Close()
	replacement := request(notify.DefaultConfig())
	replacement.ResetInvalid = true
	if _, err = Save(replacement); err != ErrRead {
		t.Fatal("reset must not mask database read failures")
	}
}
