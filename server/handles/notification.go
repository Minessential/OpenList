package handles

import (
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notificationconfig"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
)

func notificationOwner(c *gin.Context) (uint, bool) {
	user, ok := c.Request.Context().Value(conf.UserKey).(*model.User)
	if !ok || user == nil || !user.IsAdmin() {
		common.ErrorStrResp(c, "notification_forbidden", 403)
		return 0, false
	}
	return user.ID, true
}
func GetNotificationConfig(c *gin.Context) {
	if _, ok := notificationOwner(c); !ok {
		return
	}
	config, err := notificationconfig.Load()
	if err == notificationconfig.ErrInvalid {
		view := notificationconfig.Redact(config)
		view.NeedsReset = true
		common.SuccessResp(c, view)
		return
	}
	if err != nil {
		common.ErrorStrResp(c, "notification_config_read_failed", 500)
		return
	}
	common.SuccessResp(c, notificationconfig.Redact(config))
}
func SaveNotificationConfig(c *gin.Context) {
	if _, ok := notificationOwner(c); !ok {
		return
	}
	var req notificationconfig.Request
	if c.ShouldBindJSON(&req) != nil {
		common.ErrorStrResp(c, "invalid_notification_config", 400)
		return
	}
	view, err := notificationconfig.Save(req)
	if err != nil {
		code := 500
		if err == notificationconfig.ErrInvalid {
			code = 400
		}
		common.ErrorStrResp(c, err.Error(), code)
		return
	}
	common.SuccessResp(c, view)
}
func TestNotification(c *gin.Context) {
	owner, ok := notificationOwner(c)
	if !ok {
		return
	}
	// Test uses only the dispatcher's saved snapshot, never request credentials.
	result, err := notify.Test(owner)
	if err != nil {
		// Never echo arbitrary service/provider errors (they could contain credentials).
		message, code := "notification_unavailable", 503
		switch err.Error() {
		case "notification_rate_limited":
			message, code = err.Error(), 429
		case "notification_busy", "notification_unavailable":
			message = err.Error()
		case "invalid_notification_config":
			message, code = err.Error(), 400
		}
		common.ErrorStrResp(c, message, code)
		return
	}
	common.SuccessResp(c, gin.H{"id": result.ID, "status": result.Status})
}
func GetNotificationTest(c *gin.Context) {
	owner, ok := notificationOwner(c)
	if !ok {
		return
	}
	result, found := notify.TestStatus(c.Query("id"), owner)
	if !found {
		common.ErrorStrResp(c, "notification_test_expired", 404)
		return
	}
	common.SuccessResp(c, result)
}
