package handles

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/notify"
	"github.com/gin-gonic/gin"
)

type notificationTestService struct {
	owner     uint
	testError error
}

func (*notificationTestService) Configure(notify.Config) error { return nil }
func (*notificationTestService) Publish(notify.Event) bool     { return true }
func (s *notificationTestService) Test(owner uint) (notify.TestResult, error) {
	s.owner = owner
	if s.testError != nil {
		return notify.TestResult{}, s.testError
	}
	return notify.TestResult{ID: "fake-test", Status: "queued"}, nil
}
func (s *notificationTestService) TestStatus(id string, owner uint) (notify.TestResult, bool) {
	return notify.TestResult{ID: id, Status: "succeeded"}, id == "fake-test" && owner == s.owner
}
func (*notificationTestService) Shutdown(context.Context) {}
func notificationContext(method, path, body string, user *model.User) (*gin.Context, *httptest.ResponseRecorder) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, path, strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	if user != nil {
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), conf.UserKey, user))
	}
	return c, w
}
func responseCode(t *testing.T, w *httptest.ResponseRecorder) int {
	t.Helper()
	var response struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(w.Body.Bytes(), &response) != nil {
		t.Fatal(w.Body.String())
	}
	return response.Code
}
func TestNotificationAuthorizationAndDelegation(t *testing.T) {
	service := &notificationTestService{}
	defer notify.SetService(service)()
	handlers := []gin.HandlerFunc{GetNotificationConfig, SaveNotificationConfig, TestNotification, GetNotificationTest}
	for _, handler := range handlers {
		for _, user := range []*model.User{nil, {ID: 77, Role: model.GENERAL}} {
			c, w := notificationContext("GET", "/", "{}", user)
			handler(c)
			if responseCode(t, w) != 403 {
				t.Fatal(w.Body.String())
			}
		}
	}
	admin := &model.User{ID: 42, Role: model.ADMIN}
	c, w := notificationContext("POST", "/", `{"owner":999,"apprise":{"bearer_token":"IGNORED"}}`, admin)
	TestNotification(c)
	if responseCode(t, w) != 200 || service.owner != 42 || !strings.Contains(w.Body.String(), "queued") {
		t.Fatal(w.Body.String())
	}
	c, w = notificationContext("GET", "/?id=fake-test", "", admin)
	GetNotificationTest(c)
	if responseCode(t, w) != 200 {
		t.Fatal(w.Body.String())
	}
	c, w = notificationContext("GET", "/?id=fake-test", "", &model.User{ID: 43, Role: model.ADMIN})
	GetNotificationTest(c)
	if responseCode(t, w) != 404 {
		t.Fatal(w.Body.String())
	}
}
func TestNotificationGenericSettingsBypass(t *testing.T) {
	for _, path := range []string{"/?key=notification_config", "/?keys=token,notification_config"} {
		c, w := notificationContext("GET", path, "", nil)
		GetSetting(c)
		if responseCode(t, w) != 400 {
			t.Fatal(w.Body.String())
		}
	}
	c, w := notificationContext("POST", "/", `[{"key":"notification_config","value":"TEST_SECRET","flag":0}]`, nil)
	SaveSettings(c)
	if responseCode(t, w) != 400 || strings.Contains(w.Body.String(), "TEST_SECRET") {
		t.Fatal(w.Body.String())
	}
	c, w = notificationContext("POST", "/?key=notification_config", "", nil)
	DeleteSetting(c)
	if responseCode(t, w) != 400 {
		t.Fatal(w.Body.String())
	}
}

type failingNotificationService struct{ notificationTestService }

func (*failingNotificationService) Test(uint) (notify.TestResult, error) {
	return notify.TestResult{}, errors.New("SECRET_UPSTREAM_ERROR")
}
func TestNotificationTestErrorCodes(t *testing.T) {
	for message, code := range map[string]int{"notification_rate_limited": 429, "notification_busy": 503, "notification_unavailable": 503, "invalid_notification_config": 400, "SECRET_UPSTREAM_ERROR": 503} {
		service := &notificationTestService{testError: errors.New(message)}
		restore := notify.SetService(service)
		c, w := notificationContext("POST", "/", "", &model.User{ID: 42, Role: model.ADMIN})
		TestNotification(c)
		restore()
		if responseCode(t, w) != code || strings.Contains(w.Body.String(), "SECRET") {
			t.Fatalf("%s: %s", message, w.Body.String())
		}
	}
}
func TestNotificationTestErrorDoesNotLeak(t *testing.T) {
	defer notify.SetService(&failingNotificationService{})()
	c, w := notificationContext("POST", "/", "", &model.User{ID: 42, Role: model.ADMIN})
	TestNotification(c)
	if strings.Contains(w.Body.String(), "SECRET") || responseCode(t, w) == 200 {
		t.Fatal(w.Body.String())
	}
}
