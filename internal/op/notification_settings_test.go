package op

import (
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestNotificationGenericSettingGuards(t *testing.T) {
	item := model.SettingItem{Key: conf.NotificationConfig, Value: "TEST_SECRET", Flag: model.PUBLIC, Group: model.SINGLE}
	if err := SaveSettingItem(&item); err == nil {
		t.Fatal("generic single save allowed")
	}
	if err := SaveSettingItems([]model.SettingItem{item}); err == nil {
		t.Fatal("generic batch save allowed")
	}
	// Even a legacy incorrectly public/deprecated row cannot escape or be deleted.
	if err := db.SaveSettingItem(&item); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteSettingItemByKey(item.Key)
	defer SettingCacheUpdate()
	SettingCacheUpdate()
	items, err := GetPublicSettingItems()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range items {
		if v.Key == conf.NotificationConfig {
			t.Fatal("public row leak")
		}
	}
	if _, exists := GetPublicSettingsMap()[conf.NotificationConfig]; exists {
		t.Fatal("public map leak")
	}
	item.Flag = model.DEPRECATED
	if err := db.SaveSettingItem(&item); err != nil {
		t.Fatal(err)
	}
	if err := DeleteSettingItemByKey(item.Key); err == nil {
		t.Fatal("generic delete allowed")
	}
}
