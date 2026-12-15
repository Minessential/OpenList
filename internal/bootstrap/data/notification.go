package data

import (
	"encoding/json"
	"errors"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func notificationSetting() model.SettingItem {
	raw, _ := json.Marshal(notify.DefaultConfig())
	return model.SettingItem{Key: conf.NotificationConfig, Value: string(raw), Type: conf.TypeText, Group: model.SINGLE, Flag: model.PRIVATE}
}

// Keep the secret row out of generic hooks and SQL batch logs during startup.
func initNotificationSetting(item model.SettingItem) error {
	d := db.GetDb().Session(&gorm.Session{Logger: logger.Discard})
	var stored model.SettingItem
	err := d.Where(&model.SettingItem{Key: conf.NotificationConfig}).First(&stored).Error
	if err == nil {
		item.Value = stored.Value
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return errors.New("notification_config_registration_failed")
	}
	if d.Save(&item).Error != nil {
		return errors.New("notification_config_registration_failed")
	}
	return nil
}
