package op

import (
	"errors"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

// WithoutNotificationConfig filters even incorrectly flagged legacy rows.
func WithoutNotificationConfig(items []model.SettingItem) []model.SettingItem {
	result := make([]model.SettingItem, 0, len(items))
	for _, item := range items {
		if item.Key != conf.NotificationConfig {
			result = append(result, item)
		}
	}
	return result
}

func init() {
	RegisterSettingItemHook(conf.NotificationConfig, func(*model.SettingItem) error {
		return errors.New("notification_config_requires_dedicated_api")
	})
}
