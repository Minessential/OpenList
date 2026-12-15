package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const appriseTestSecret = "PRIVATE-notification-test-secret"

func appriseTestConfig(endpoint string) AppriseConfig {
	return AppriseConfig{Endpoint: endpoint, URLs: []string{"json://" + appriseTestSecret, "mailto://second-target"}, BearerToken: appriseTestSecret}
}
func appriseAssertError(t *testing.T, err error, code string, retryable bool) {
	t.Helper()
	if err == nil {
		t.Fatal("expected safe delivery error")
	}
	var delivery *DeliveryError
	if !errors.As(err, &delivery) {
		t.Fatalf("unexpected error type %T", err)
	}
	if delivery.Code != code || delivery.Retryable != retryable {
		t.Fatalf("got %q retryable=%v, want %q retryable=%v", delivery.Code, delivery.Retryable, code, retryable)
	}
	var raw *url.Error
	if errors.As(err, &raw) {
		t.Fatal("raw URL error escaped")
	}
	for _, text := range []string{err.Error(), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
		if strings.Contains(text, appriseTestSecret) || strings.Contains(text, "http://") || strings.Contains(text, "json://") {
			t.Fatal("error leaks sensitive content")
		}
	}
}

func TestAppriseProtocolAndSnapshot(t *testing.T) {
	for _, token := range []string{"", appriseTestSecret} {
		t.Run(fmt.Sprint(token != ""), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "POST" || r.URL.RequestURI() != "/proxy/apprise/notify/" {
					t.Errorf("wrong method/path: %s %s", r.Method, r.URL.RequestURI())
				}
				if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "application/json" {
					t.Error("missing JSON headers")
				}
				wantAuth := ""
				if token != "" {
					wantAuth = "Bearer " + token
				}
				if r.Header.Get("Authorization") != wantAuth {
					t.Error("incorrect authorization")
				}
				if token == "" {
					if _, ok := r.Header["Authorization"]; ok {
						t.Error("empty bearer header must be absent")
					}
				}
				var payload map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Error(err)
				}
				expected := map[string]any{"urls": []string{"json://" + appriseTestSecret, "mailto://second-target"}, "title": "title <&>", "body": "body\n第二行", "type": "warning", "format": "text"}
				if len(payload) != len(expected) {
					t.Errorf("unexpected payload keys: %d", len(payload))
				}
				for key, value := range expected {
					want, _ := json.Marshal(value)
					if !bytes.Equal(payload[key], want) {
						t.Errorf("payload mismatch for %s", key)
					}
				}
				io.WriteString(w, `{"error":null,"details":"accepted by Apprise, not terminal receipt"}`)
			}))
			defer server.Close()
			config := appriseTestConfig(server.URL + "/proxy/apprise/notify/")
			config.BearerToken = token
			provider := NewAppriseProvider(config)
			config.URLs[0] = "mutated"
			config.Endpoint = "http://invalid.invalid/notify/"
			config.BearerToken = "mutated"
			if err := provider.Send(context.Background(), Message{ID: "not-a-wire-field", Title: "title <&>", Body: "body\n第二行", Type: "warning"}); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 1 {
				t.Fatalf("want one attempt, got %d", calls.Load())
			}
		})
	}
}

func TestAppriseResponseSemantics(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body, code string
		retry      bool
	}{
		{"success", 200, `{"error":null,"details":[]}`, "", false},
		{"other2xxWithMarker", 201, `{"error":null}`, "", false},
		{"businessFailure", 200, `{"error":"` + appriseTestSecret + `","details":"private"}`, "apprise_rejected", false},
		{"falseIsNotSuccess", 200, `{"error":false}`, "apprise_rejected", false},
		{"missingMarker", 200, `{"success":true}`, "apprise_invalid_response", false},
		{"empty", 204, "", "apprise_invalid_response", false},
		{"html", 200, "<html>" + appriseTestSecret, "apprise_invalid_response", false},
		{"oversizeHTTP", 200, `{"error":null,"details":"` + strings.Repeat("x", appriseResponseLimit) + `"}`, "apprise_response_too_large", false},
		{"trailingJSON", 200, `{"error":null}{}`, "apprise_invalid_response", false},
		{"null", 200, `null`, "apprise_invalid_response", false},
		{"400", 400, appriseTestSecret, "apprise_http_rejected", false},
		{"401", 401, appriseTestSecret, "apprise_http_rejected", false},
		{"403", 403, appriseTestSecret, "apprise_http_rejected", false},
		{"404", 404, appriseTestSecret, "apprise_http_rejected", false},
		{"424partialFailure", 424, `{"error":"one or more notifications could not be sent"}`, "apprise_http_rejected", false},
		{"408", 408, appriseTestSecret, "apprise_http_rejected", true},
		{"429", 429, appriseTestSecret, "apprise_http_rejected", true},
		{"500", 500, appriseTestSecret, "apprise_http_rejected", true},
		{"503", 503, appriseTestSecret, "apprise_http_rejected", true},
		{"599", 599, appriseTestSecret, "apprise_http_rejected", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer server.Close()
			err := NewAppriseProvider(appriseTestConfig(server.URL+"/notify/")).Send(context.Background(), Message{})
			if tt.code == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				appriseAssertError(t, err, tt.code, tt.retry)
			}
			if calls.Load() != 1 {
				t.Fatal("provider must not retry")
			}
		})
	}
}

func TestAppriseRedirectNeverFollowed(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var targetCalls atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				targetCalls.Add(1)
				t.Error("redirect target contacted, credentials could be forwarded")
			}))
			defer target.Close()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", target.URL+"/"+appriseTestSecret)
				w.WriteHeader(status)
			}))
			defer server.Close()
			appriseAssertError(t, NewAppriseProvider(appriseTestConfig(server.URL+"/notify/")).Send(context.Background(), Message{}), "apprise_http_rejected", false)
			if targetCalls.Load() != 0 {
				t.Fatal("redirect was followed")
			}
		})
	}
}

func TestAppriseContext(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel", "beforeSend"} {
		t.Run(mode, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-release }))
			defer server.Close()
			defer close(release)
			provider := NewAppriseProvider(appriseTestConfig(server.URL + "/notify/"))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "deadline" {
				var deadlineCancel context.CancelFunc
				ctx, deadlineCancel = context.WithTimeout(ctx, 50*time.Millisecond)
				defer deadlineCancel()
			}
			result := make(chan error, 1)
			if mode == "beforeSend" {
				cancel()
			}
			go func() { result <- provider.Send(ctx, Message{}) }()
			if mode != "beforeSend" {
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("request never arrived")
				}
				if mode == "cancel" {
					cancel()
				}
			}
			select {
			case err := <-result:
				sentinel, code, retry := error(context.Canceled), "apprise_canceled", false
				if mode == "deadline" {
					sentinel, code, retry = context.DeadlineExceeded, "apprise_timeout", true
				}
				appriseAssertError(t, err, code, retry)
				if !errors.Is(err, sentinel) {
					t.Fatal("lost context identity")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("context did not interrupt Send")
			}
		})
	}
}

func TestAppriseTransportAndTLS(t *testing.T) {
	t.Run("disconnect", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		}))
		defer server.Close()
		appriseAssertError(t, NewAppriseProvider(appriseTestConfig(server.URL+"/notify/")).Send(context.Background(), Message{}), "apprise_transport", true)
	})
	t.Run("certificateVerification", func(t *testing.T) {
		var calls atomic.Int32
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
		server.Config.ErrorLog = log.New(io.Discard, "", 0)
		server.StartTLS()
		defer server.Close()
		appriseAssertError(t, NewAppriseProvider(appriseTestConfig(server.URL+"/notify/")).Send(context.Background(), Message{}), "apprise_transport", true)
		if calls.Load() != 0 {
			t.Fatal("untrusted TLS certificate accepted")
		}
	})
}

type appriseRoundTripFunc func(*http.Request) (*http.Response, error)

func (f appriseRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type appriseTrackedBody struct {
	reader io.Reader
	read   int
	closed bool
}

func (b *appriseTrackedBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read += n
	return n, err
}
func (b *appriseTrackedBody) Close() error { b.closed = true; return nil }

type appriseFailReader struct{}

func (appriseFailReader) Read([]byte) (int, error) { return 0, errors.New(appriseTestSecret) }

func TestAppriseBodyBoundsAndClose(t *testing.T) {
	for _, mode := range []string{"success", "exactLimit", "oversize", "httpError", "readError"} {
		t.Run(mode, func(t *testing.T) {
			reader, status, code, retry := io.Reader(strings.NewReader(`{"error":null}`)), 200, "", false
			switch mode {
			case "exactLimit":
				reader = strings.NewReader(`{"error":null}` + strings.Repeat(" ", appriseResponseLimit-len(`{"error":null}`)))
			case "oversize":
				reader = strings.NewReader(`{"error":null}` + strings.Repeat(" ", 2*appriseResponseLimit))
				code = "apprise_response_too_large"
			case "httpError":
				status = 500
				reader = strings.NewReader(strings.Repeat(appriseTestSecret, 10000))
				code = "apprise_http_rejected"
				retry = true
			case "readError":
				reader = appriseFailReader{}
				code = "apprise_response_read"
				retry = true
			}
			body := &appriseTrackedBody{reader: reader}
			provider := NewAppriseProvider(appriseTestConfig("http://localhost/notify/")).(*appriseProvider)
			provider.client.Transport = appriseRoundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Body: body, Header: make(http.Header)}, nil
			})
			err := provider.Send(context.Background(), Message{})
			if code == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				appriseAssertError(t, err, code, retry)
			}
			if !body.closed {
				t.Fatal("response body not closed")
			}
			if body.read > appriseResponseLimit+1 {
				t.Fatalf("unbounded read: %d", body.read)
			}
			if mode == "oversize" && body.read != appriseResponseLimit+1 {
				t.Fatal("limit not enforced")
			}
		})
	}
}

func TestAppriseDefensiveValidation(t *testing.T) {
	for _, endpoint := range []string{"", "ftp://localhost/notify/", "http://user:" + appriseTestSecret + "@localhost/notify/", "http://localhost/notify/?token=" + appriseTestSecret, "http://localhost/notify/?", "http://localhost/notify/#" + appriseTestSecret, "http://localhost/notify/#", "http://localhost/notify/key", "http://localhost/notify", "http:///notify/", "http://localhost/%zz/notify/"} {
		config := appriseTestConfig(endpoint)
		appriseAssertError(t, NewAppriseProvider(config).Send(context.Background(), Message{}), "apprise_invalid_config", false)
	}
	for _, mutate := range []func(*AppriseConfig){
		func(c *AppriseConfig) { c.URLs = nil }, func(c *AppriseConfig) { c.URLs = []string{" "} },
		func(c *AppriseConfig) { c.BearerToken = "bad\r\n" + appriseTestSecret },
		func(c *AppriseConfig) { c.URLs = []string{"url\n" + appriseTestSecret} },
	} {
		config := appriseTestConfig("http://localhost/notify/")
		mutate(&config)
		appriseAssertError(t, NewAppriseProvider(config).Send(context.Background(), Message{}), "apprise_invalid_config", false)
	}
}

func TestAppriseSafeTransportErrorsAndLogs(t *testing.T) {
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	provider := NewAppriseProvider(appriseTestConfig("http://localhost/notify/")).(*appriseProvider)
	provider.client.Transport = appriseRoundTripFunc(func(*http.Request) (*http.Response, error) {
		log.Print("safe test transport invoked")
		return nil, errors.New(appriseTestSecret)
	})
	err := provider.Send(context.Background(), Message{})
	appriseAssertError(t, err, "apprise_transport", true)
	if strings.Contains(logs.String(), appriseTestSecret) {
		t.Fatal("secret leaked in log")
	}
}
