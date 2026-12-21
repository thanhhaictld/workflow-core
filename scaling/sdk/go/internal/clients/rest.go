package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
)

type REST struct {
	baseURL string
	token   string
	http    *http.Client
}

func NewREST(baseURL, token string, httpClient *http.Client) REST {
	return REST{baseURL: baseURL, token: token, http: httpClient}
}

func (c REST) CloseIdleConnections() { c.http.CloseIdleConnections() }

func (c REST) Post(ctx context.Context, path string, payload any) (int, error) {
	return c.Request(ctx, http.MethodPost, path, payload, nil)
}

func (c REST) Request(ctx context.Context, method, path string, payload, result any) (int, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if result != nil && res.StatusCode == http.StatusOK {
		return res.StatusCode, json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(result)
	}
	_, err = io.Copy(io.Discard, io.LimitReader(res.Body, 65536))
	return res.StatusCode, err
}
