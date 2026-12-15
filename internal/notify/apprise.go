package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
)

const appriseResponseLimit = 64 * 1024

type appriseProvider struct {
	config AppriseConfig
	client *http.Client
	valid  bool
}

// NewAppriseProvider snapshots credentials and targets. Send uses only its
// context's deadline; retries belong to the dispatcher, not this transport.
func NewAppriseProvider(config AppriseConfig) Provider {
	config.URLs = slices.Clone(config.URLs)
	c := DefaultConfig()
	c.Apprise = config
	return &appriseProvider{
		config: config,
		valid:  c.Validate(true) == nil && !strings.Contains(config.Endpoint, "#"),
		client: &http.Client{
			// A private default transport retains normal TLS certificate verification
			// without sharing mutable transport settings with other HTTP clients.
			Transport:     http.DefaultTransport.(*http.Transport).Clone(),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// appriseContextError retains only a standard context sentinel, never the
// transport's potentially credential-bearing *url.Error or cancellation cause.
type appriseContextError struct {
	delivery *DeliveryError
	sentinel error
}

func (e *appriseContextError) Error() string        { return e.delivery.Error() }
func (e *appriseContextError) Unwrap() error        { return e.delivery }
func (e *appriseContextError) Is(target error) bool { return target == e.sentinel }

func appriseFailure(ctx context.Context, code string, retryable bool) error {
	if err := ctx.Err(); err != nil {
		code = "apprise_canceled"
		if errors.Is(err, context.DeadlineExceeded) {
			code = "apprise_timeout"
		}
		return &appriseContextError{delivery: &DeliveryError{Code: code, Retryable: errors.Is(err, context.DeadlineExceeded)}, sentinel: err}
	}
	return &DeliveryError{Code: code, Retryable: retryable}
}

func (p *appriseProvider) Send(ctx context.Context, message Message) error {
	if !p.valid {
		return &DeliveryError{Code: "apprise_invalid_config"}
	}
	if ctx.Err() != nil {
		return appriseFailure(ctx, "apprise_canceled", false)
	}
	payload, err := json.Marshal(struct {
		URLs   []string `json:"urls"`
		Title  string   `json:"title"`
		Body   string   `json:"body"`
		Type   string   `json:"type"`
		Format string   `json:"format"`
	}{p.config.URLs, message.Title, message.Body, message.Type, "text"})
	if err != nil {
		return &DeliveryError{Code: "apprise_invalid_message"}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, p.config.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return appriseFailure(ctx, "apprise_invalid_config", false)
	}
	request.Header.Set("Content-Type", "application/json")
	// Explicit JSON negotiation is important: upstream's text response contains
	// logs, whereas the JSON response has an explicit error:null success marker.
	request.Header.Set("Accept", "application/json")
	if p.config.BearerToken != "" {
		request.Header.Set("Authorization", "Bearer "+p.config.BearerToken)
	}
	response, err := p.client.Do(request)
	defer p.client.CloseIdleConnections()
	if err != nil {
		return appriseFailure(ctx, "apprise_transport", true)
	}
	defer response.Body.Close()
	status := response.StatusCode
	if status < 200 || status >= 300 {
		retryable := status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || (status >= 500 && status <= 599)
		return appriseFailure(ctx, "apprise_http_rejected", retryable)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, appriseResponseLimit+1))
	if err != nil {
		return appriseFailure(ctx, "apprise_response_read", true)
	}
	if len(body) > appriseResponseLimit {
		return &DeliveryError{Code: "apprise_response_too_large"}
	}
	// Both upstream v1.2.1 and current stateless API return {error:null,
	// details:...} on success, and error:string with HTTP 424 on delivery failure.
	// Fail closed for proxies returning HTML, empty bodies or ambiguous JSON.
	var result map[string]json.RawMessage
	if json.Unmarshal(body, &result) != nil {
		return &DeliveryError{Code: "apprise_invalid_response"}
	}
	marker, present := result["error"]
	if !present {
		return &DeliveryError{Code: "apprise_invalid_response"}
	}
	if !bytes.Equal(bytes.TrimSpace(marker), []byte("null")) {
		return &DeliveryError{Code: "apprise_rejected"}
	}
	return nil
}
