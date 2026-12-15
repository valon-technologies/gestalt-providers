package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/valon-technologies/gestalt/sdk/go"
	"github.com/valon-technologies/gestalt/server/core"
	"github.com/valon-technologies/gestalt/server/services/apps/declarative"
	"github.com/valon-technologies/gestalt/server/services/apps/openapi"
	"github.com/valon-technologies/gestalt/server/services/apps/operationexposure"
)

//go:embed openapi.yaml
var spec []byte

type provider struct {
	api       *declarative.Base
	loginPath string
}

func (p *provider) Configure(ctx context.Context, _ string, _ map[string]any) error {
	// Gestalt loads OpenAPI from a path. The packaged binary carries its own copy.
	f, err := os.CreateTemp("", "gtreasury-*.yaml")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(spec)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	def, err := openapi.LoadDefinition(ctx, "gtreasury", f.Name(), map[string]*operationexposure.OperationOverride{
		"requestToken": {}, "viewFundsTransfers": {}, "viewAccounts": {}, "viewBalances": {},
	})
	if err != nil {
		return err
	}
	p.loginPath = def.Operations["requestToken"].Path
	if p.loginPath == "" || len(def.Operations) != 4 {
		return errors.New("incomplete GTreasury specification")
	}
	delete(def.Operations, "requestToken")
	def.BaseURL = "{origin}"
	runtime, err := declarative.Build(def, declarative.ConnectionDef{})
	if err != nil {
		return err
	}
	p.api = runtime.(*declarative.Base)
	p.api.HTTPClient = &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	// Only retry expired sessions. Never return upstream error bodies to the caller.
	p.api.NoRetry = true
	p.api.CheckResponse = func(int, []byte) error { return nil }
	return nil
}

type connection struct {
	Origin   string `json:"api_base_url"`
	Operator string `json:"operator_id"`
	Key      string `json:"access_key"`
}

func (c *connection) valid() bool {
	u, err := url.Parse(c.Origin)
	if err != nil || u.Scheme != "https" || u.User != nil || !strings.HasSuffix(strings.ToLower(u.Hostname()), ".gtreasury.net") ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") || strings.ContainsAny(c.Origin, "?#") {
		return false
	}
	c.Origin = "https://" + u.Host
	return strings.TrimSpace(c.Operator) != "" && strings.TrimSpace(c.Key) != ""
}

func (p *provider) login(ctx context.Context, c connection) (string, int) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Origin+p.loginPath, nil)
	if err != nil {
		return "", 0
	}
	req.Header.Set("GT-oper-id", c.Operator)
	req.Header.Set("GT-access-key", c.Key)
	req.Header.Set("Content-Type", "application/json")
	res, err := p.api.HTTPClient.Do(req)
	if err != nil {
		return "", 0
	}
	defer res.Body.Close()
	var session struct{ Data string }
	if res.StatusCode/100 != 2 || json.NewDecoder(res.Body).Decode(&session) != nil || strings.TrimSpace(session.Data) == "" {
		return "", res.StatusCode
	}
	return session.Data, res.StatusCode
}

type row map[string]json.RawMessage
type reply = gestalt.Response[map[string]any]

func failure(code int, msg string) reply {
	return reply{Status: code, Body: map[string]any{"error": msg}}
}
func upstream(status int) reply {
	code := 502
	if status == 401 || status == 403 {
		code = status
	}
	r := failure(code, "GTreasury request failed.")
	if status != 0 {
		r.Body["upstreamStatus"] = status
	}
	return r
}

func (p *provider) view(ctx context.Context, req gestalt.Request, op string, body map[string]any) ([]row, reply) {
	var c connection
	if json.Unmarshal([]byte(req.Token), &c) != nil || !c.valid() {
		return nil, failure(401, "Check the GTreasury connection and HTTPS *.gtreasury.net origin.")
	}
	ctx = core.WithConnectionParams(ctx, map[string]string{"origin": c.Origin})
	for attempt := 0; ; attempt++ {
		token, status := p.login(ctx, c)
		if token == "" {
			if attempt == 0 && (status == 401 || status >= 500) {
				select {
				case <-ctx.Done():
					return nil, upstream(0)
				case <-time.After(time.Second):
					continue
				}
			}
			return nil, upstream(status)
		}
		res, err := p.api.Execute(ctx, op, body, token)
		if err != nil {
			return nil, upstream(0)
		}
		if attempt == 0 && res.Status == 401 {
			continue
		}
		if res.Status/100 != 2 {
			return nil, upstream(res.Status)
		}
		var result struct {
			Data   []row
			Errors []json.RawMessage
		}
		if json.Unmarshal(res.Body, &result) != nil || result.Data == nil || len(result.Errors) > 0 {
			return nil, failure(502, "Unexpected GTreasury response.")
		}
		for _, r := range result.Data {
			if r == nil {
				return nil, failure(502, "Invalid record.")
			}
		}
		return result.Data, gestalt.OK(map[string]any{"Data": result.Data})
	}
}
