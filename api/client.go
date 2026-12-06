package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/state"
	"wakeamp/topology"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

type remoteError struct {
	Status int
	Text   string
}

func (e remoteError) Error() string {
	return fmt.Sprintf("wakeamp HTTP %d: %s", e.Status, e.Text)
}

func (c *Client) do(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	httpResponse, err := client.Do(request)
	if err != nil {
		return err
	}
	defer httpResponse.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(httpResponse.Body, 8<<20))
	if err != nil {
		return err
	}
	if httpResponse.StatusCode < 200 || httpResponse.StatusCode >= 300 {
		var envelope response
		if json.Unmarshal(raw, &envelope) == nil && envelope.Error != "" {
			return remoteError{Status: httpResponse.StatusCode, Text: envelope.Error}
		}
		return remoteError{Status: httpResponse.StatusCode, Text: strings.TrimSpace(string(raw))}
	}
	if output == nil {
		return nil
	}
	if err := json.Unmarshal(raw, output); err != nil {
		return fmt.Errorf("decode wakeamp response: %w", err)
	}
	return nil
}

func dataInto(envelope response, target any) error {
	raw, err := json.Marshal(envelope.Data)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, target)
}

func (c *Client) Neighbors(ctx context.Context) (neighbor.Snapshot, error) {
	var envelope response
	if err := c.do(ctx, http.MethodGet, "/v1/neighbors", nil, &envelope); err != nil {
		return neighbor.Snapshot{}, err
	}
	var snapshot neighbor.Snapshot
	if err := dataInto(envelope, &snapshot); err != nil {
		return neighbor.Snapshot{}, err
	}
	return snapshot, nil
}

func (c *Client) Links(ctx context.Context) (topology.View, error) {
	var envelope response
	if err := c.do(ctx, http.MethodGet, "/v1/links", nil, &envelope); err != nil {
		return topology.View{}, err
	}
	var view topology.View
	if err := dataInto(envelope, &view); err != nil {
		return topology.View{}, err
	}
	return view, nil
}

func (c *Client) Observe(ctx context.Context, observation packet.Observation) (neighbor.ApplyResult, error) {
	var envelope response
	if err := c.do(ctx, http.MethodPost, "/v1/observations", observation, &envelope); err != nil {
		return neighbor.ApplyResult{}, err
	}
	var result neighbor.ApplyResult
	if err := dataInto(envelope, &result); err != nil {
		return neighbor.ApplyResult{}, err
	}
	return result, nil
}

func (c *Client) Frame(ctx context.Context, frame []byte, options packet.DecodeOptions) (neighbor.ApplyResult, error) {
	input := frameRequest{
		Agent:       options.Agent,
		LocalPort:   options.LocalPort,
		Sequence:    options.Sequence,
		ReceivedAt:  options.ReceivedAt,
		FrameBase64: base64.StdEncoding.EncodeToString(frame),
		StrictOrder: options.StrictOrder,
	}
	var envelope response
	if err := c.do(ctx, http.MethodPost, "/v1/frames", input, &envelope); err != nil {
		return neighbor.ApplyResult{}, err
	}
	var result neighbor.ApplyResult
	if err := dataInto(envelope, &result); err != nil {
		return neighbor.ApplyResult{}, err
	}
	return result, nil
}

func (c *Client) Batch(ctx context.Context, id string, events []state.Event) (neighbor.Snapshot, error) {
	var envelope response
	input := batchRequest{ID: id, Events: events}
	if err := c.do(ctx, http.MethodPost, "/v1/batches", input, &envelope); err != nil {
		return neighbor.Snapshot{}, err
	}
	var snapshot neighbor.Snapshot
	if err := dataInto(envelope, &snapshot); err != nil {
		return neighbor.Snapshot{}, err
	}
	return snapshot, nil
}

func (c *Client) Withdraw(ctx context.Context, agent, localPort, reason string, sequence uint64) (neighbor.Snapshot, error) {
	input := withdrawRequest{
		Agent:     agent,
		LocalPort: localPort,
		Sequence:  sequence,
		Reason:    reason,
	}
	var envelope response
	if err := c.do(ctx, http.MethodPost, "/v1/withdrawals", input, &envelope); err != nil {
		return neighbor.Snapshot{}, err
	}
	var snapshot neighbor.Snapshot
	if err := dataInto(envelope, &snapshot); err != nil {
		return neighbor.Snapshot{}, err
	}
	return snapshot, nil
}

func (c *Client) Advance(ctx context.Context, duration time.Duration) (topology.View, error) {
	var envelope response
	if err := c.do(ctx, http.MethodPost, "/v1/clock/advance", advanceRequest{Duration: duration.String()}, &envelope); err != nil {
		return topology.View{}, err
	}
	var view topology.View
	if err := dataInto(envelope, &view); err != nil {
		return topology.View{}, err
	}
	return view, nil
}

func (c *Client) Diff(ctx context.Context, from uint64) ([]topology.LinkChange, error) {
	path := "/v1/diff?" + url.Values{"from": []string{strconv.FormatUint(from, 10)}}.Encode()
	var envelope response
	if err := c.do(ctx, http.MethodGet, path, nil, &envelope); err != nil {
		return nil, err
	}
	var changes []topology.LinkChange
	if err := dataInto(envelope, &changes); err != nil {
		return nil, err
	}
	return changes, nil
}

func (c *Client) Explain(ctx context.Context, id string) (topology.Explanation, error) {
	path := "/v1/links/" + url.PathEscape(id) + "/explanation"
	var envelope response
	if err := c.do(ctx, http.MethodGet, path, nil, &envelope); err != nil {
		return topology.Explanation{}, err
	}
	var explanation topology.Explanation
	if err := dataInto(envelope, &explanation); err != nil {
		return topology.Explanation{}, err
	}
	return explanation, nil
}

// DeclareChassisRotation journals a generation-gated chassis alias rotation. A
// zero effective generation means "take effect at the current generation".
func (c *Client) DeclareChassisRotation(ctx context.Context, rotation topology.ChassisRotation) ([]topology.ChassisRotation, error) {
	var envelope response
	if err := c.do(ctx, http.MethodPost, "/v1/chassis-rotations", rotation, &envelope); err != nil {
		return nil, err
	}
	var rotations []topology.ChassisRotation
	if err := dataInto(envelope, &rotations); err != nil {
		return nil, err
	}
	return rotations, nil
}

// RevokeChassisRotation stops an existing from->to alias mapping from applying
// to future generations without rewriting historical evidence.
func (c *Client) RevokeChassisRotation(ctx context.Context, from, to packet.Identity, reason string) ([]topology.ChassisRotation, error) {
	input := map[string]any{"from": from, "to": to, "reason": reason}
	var envelope response
	if err := c.do(ctx, http.MethodPost, "/v1/chassis-rotations/revoke", input, &envelope); err != nil {
		return nil, err
	}
	var rotations []topology.ChassisRotation
	if err := dataInto(envelope, &rotations); err != nil {
		return nil, err
	}
	return rotations, nil
}

func (c *Client) ChassisRotations(ctx context.Context) ([]topology.ChassisRotation, error) {
	var envelope response
	if err := c.do(ctx, http.MethodGet, "/v1/chassis-rotations", nil, &envelope); err != nil {
		return nil, err
	}
	var rotations []topology.ChassisRotation
	if err := dataInto(envelope, &rotations); err != nil {
		return nil, err
	}
	return rotations, nil
}
