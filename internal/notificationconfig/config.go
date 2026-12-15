// Package notificationconfig owns serialized secret merges and persistence.
package notificationconfig

import (
	"encoding/json"
	"errors"
	"sync"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var mu sync.Mutex
var ErrRead = errors.New("notification_config_read_failed")
var ErrSave = errors.New("notification_config_save_failed")
var ErrInvalid = errors.New("invalid_notification_config")

// Request uses pointers only for secrets: nil retains, empty explicitly clears.
type Request struct {
	ResetInvalid bool   `json:"reset_invalid,omitempty"`
	Version      int    `json:"version"`
	Enabled      bool   `json:"enabled"`
	Provider     string `json:"provider"`
	Apprise      struct {
		Endpoint    string    `json:"endpoint"`
		URLs        *[]string `json:"urls,omitempty"`
		BearerToken *string   `json:"bearer_token,omitempty"`
	} `json:"apprise"`
	Events             map[notify.Kind]bool `json:"events"`
	TaskTypes          []string             `json:"task_types"`
	TimeoutSeconds     int                  `json:"timeout_seconds"`
	MaxRetries         int                  `json:"max_retries"`
	DedupWindowSeconds int                  `json:"dedup_window_seconds"`
}

type View struct {
	NeedsReset         bool                 `json:"needs_reset,omitempty"`
	Version            int                  `json:"version"`
	Enabled            bool                 `json:"enabled"`
	Provider           string               `json:"provider"`
	Apprise            AppriseView          `json:"apprise"`
	Events             map[notify.Kind]bool `json:"events"`
	TaskTypes          []string             `json:"task_types"`
	TimeoutSeconds     int                  `json:"timeout_seconds"`
	MaxRetries         int                  `json:"max_retries"`
	DedupWindowSeconds int                  `json:"dedup_window_seconds"`
}
type AppriseView struct {
	Endpoint       string `json:"endpoint"`
	HasURLs        bool   `json:"has_urls"`
	HasBearerToken bool   `json:"has_bearer_token"`
}

func Redact(c notify.Config) View {
	c = c.Clone()
	if c.TaskTypes == nil {
		c.TaskTypes = []string{}
	}
	return View{false, c.Version, c.Enabled, c.Provider, AppriseView{c.Apprise.Endpoint, len(c.Apprise.URLs) > 0, c.Apprise.BearerToken != ""}, c.Events, c.TaskTypes, c.TimeoutSeconds, c.MaxRetries, c.DedupWindowSeconds}
}
func load() (notify.Config, error) {
	var item model.SettingItem
	// Silence SQL logging for both secret reads and writes (including failed statements).
	d := db.GetDb().Session(&gorm.Session{Logger: logger.Discard})
	err := d.Where(&model.SettingItem{Key: conf.NotificationConfig}).First(&item).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return notify.DefaultConfig(), nil
	}
	if err != nil {
		return notify.DefaultConfig(), ErrRead
	}
	var c notify.Config
	if json.Unmarshal([]byte(item.Value), &c) != nil || c.Validate(false) != nil {
		return notify.DefaultConfig(), ErrInvalid
	}
	return c.Clone(), nil
}

// Load reads the database, not the generic settings cache. On failure its config is disabled.
func Load() (notify.Config, error) { mu.Lock(); defer mu.Unlock(); return load() }
func Save(r Request) (View, error) {
	mu.Lock()
	defer mu.Unlock()
	old, err := load()
	if errors.Is(err, ErrInvalid) && r.ResetInvalid {
		old, err = notify.DefaultConfig(), nil
	}
	if err != nil {
		return View{}, err
	}
	c := notify.Config{Version: r.Version, Enabled: r.Enabled, Provider: r.Provider, Apprise: old.Apprise, Events: r.Events, TaskTypes: r.TaskTypes, TimeoutSeconds: r.TimeoutSeconds, MaxRetries: r.MaxRetries, DedupWindowSeconds: r.DedupWindowSeconds}
	c.Apprise.Endpoint = r.Apprise.Endpoint
	if r.Apprise.URLs != nil {
		c.Apprise.URLs = append([]string(nil), (*r.Apprise.URLs)...)
	}
	if r.Apprise.BearerToken != nil {
		c.Apprise.BearerToken = *r.Apprise.BearerToken
	}
	c = c.Clone()
	if c.Validate(false) != nil {
		return View{}, ErrInvalid
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return View{}, ErrInvalid
	}
	item := model.SettingItem{Key: conf.NotificationConfig, Value: string(raw), Type: conf.TypeText, Group: model.SINGLE, Flag: model.PRIVATE}
	if db.GetDb().Session(&gorm.Session{Logger: logger.Discard}).Save(&item).Error != nil {
		return View{}, ErrSave
	}
	op.SettingCacheUpdate()
	if notify.Configure(c.Clone()) != nil {
		return View{}, errors.New("notification_config_apply_failed")
	}
	return Redact(c), nil
}
