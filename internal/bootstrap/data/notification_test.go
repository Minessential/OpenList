package data

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestNotificationRegistrationPreservesPrivateConfig(t *testing.T) {
	previousConfig, previousDB := conf.Conf, db.GetDb()
	defer func() {
		conf.Conf = previousConfig
		if previousDB != nil {
			db.Init(previousDB)
		}
	}()
	conf.Conf = conf.DefaultConfig(t.TempDir())
	d, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "registration.db")), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	db.Init(d)
	sql, _ := d.DB()
	defer sql.Close()
	initial := notificationSetting()
	var config notify.Config
	if json.Unmarshal([]byte(initial.Value), &config) != nil || config.Enabled || config.Version != 1 {
		t.Fatal("unsafe default")
	}
	if err = initNotificationSetting(initial); err != nil {
		t.Fatal(err)
	}
	stored, err := db.GetSettingItemByKey(conf.NotificationConfig)
	if err != nil {
		t.Fatal(err)
	}
	stored.Value = `{"test":"SECRET_PRESERVED"}`
	stored.Flag = model.DEPRECATED
	stored.Group = model.GLOBAL
	if err = db.SaveSettingItem(stored); err != nil {
		t.Fatal(err)
	}
	if err = initNotificationSetting(initial); err != nil {
		t.Fatal(err)
	}
	restored, err := db.GetSettingItemByKey(conf.NotificationConfig)
	if err != nil || restored.Value != stored.Value || restored.Flag != model.PRIVATE || restored.Group != model.SINGLE {
		t.Fatal("registration changed value or privacy")
	}
	found := false
	for _, item := range InitialSettings() {
		if item.Key == conf.NotificationConfig {
			found = true
		}
	}
	if !found {
		t.Fatal("key would be deprecated")
	}
}
