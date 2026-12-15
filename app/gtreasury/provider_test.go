package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

const creds = `{"api_base_url":"https://test.gtreasury.net:8443","operator_id":"operator","access_key":"secret"}`

type transport func(*http.Request) *http.Response

func (fn transport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r), nil }
func response(code int, s string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(s)), Header: http.Header{"Content-Type": {"application/json"}}}
}

func setup(t *testing.T, fn transport) *provider {
	t.Helper()
	p := &provider{}
	if err := p.Configure(t.Context(), "gtreasury", nil); err != nil {
		t.Fatal(err)
	}
	p.api.HTTPClient.Transport = fn
	return p
}

func call(t *testing.T, p *provider, id string, in map[string]any, token string, want int) string {
	t.Helper()
	r, err := router.Execute(t.Context(), p, id, in, token)
	if err != nil || r.Status != want {
		t.Fatalf("%s: got %+v %v, want %d", id, r, err, want)
	}
	return string(r.Body)
}

func TestReads(t *testing.T) {
	for _, tc := range []struct{ id, path, input, body, output string }{
		{"getPayment", "funds-transfers", `{"paymentId":12}`, `{"IncludePaymentDetail":true,"RecordKey":12,"IncludeHistory":false,"PageSize":1}`, `"Amount":9007199254740993`},
		{"getPaymentStatus", "funds-transfers", `{"paymentId":12}`, `{"IncludePaymentDetail":false,"RecordKey":12,"IncludeHistory":false}`, `"label":"Completed"`},
		{"getPaymentHistory", "funds-transfers", `{"paymentId":12}`, `{"IncludePaymentDetail":false,"RecordKey":12,"IncludeHistory":true}`, `"history":[{"Stamp":"ok"}]`},
		{"searchPayments", "funds-transfers", `{"startDate":"2026-02-01","endDate":"2026-02-02","page":2,"pageSize":20}`, `{"Page":2,"PageSize":20,"StartDate":"2026-02-01","EndDate":"2026-02-02"}`, `"Data":[`},
		{"getAccount", "accounts", `{"accountId":" ABC "}`, `{"AccountID":"ABC"}`, `"Data":[`},
		{"getAccountBalance", "balances", `{"accountId":"ABC","startDate":"2026-02-01","endDate":"2026-02-02"}`, `{"AccountId":"ABC","DateType":"V","BalanceType":"Actual","Page":1,"PageSize":100}`, `"Data":[`},
	} {
		t.Run(tc.id, func(t *testing.T) {
			calls := 0
			p := setup(t, func(r *http.Request) *http.Response {
				calls++
				if r.Method != "POST" || r.URL.Scheme != "https" || r.URL.Host != "test.gtreasury.net:8443" || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "" {
					t.Fatalf("unexpected request %v", r)
				}
				if calls == 1 {
					if r.URL.Path != "/api/v1/auth/request-token" || r.Header.Get("GT-oper-id") != "operator" || r.Header.Get("GT-access-key") != "secret" || r.Header.Get("GT-token") != "" {
						t.Fatal("incorrect login")
					}
					return response(200, `{"Data":"session"}`)
				}
				if r.URL.Path != "/api/v1/"+tc.path+"/view" || r.Header.Get("GT-token") != "session" || r.Header.Get("GT-oper-id") != "" || r.Header.Get("GT-access-key") != "" {
					t.Fatalf("incorrect read %v %v", r.URL, r.Header)
				}
				var got, want row
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(tc.body), &want); err != nil {
					t.Fatal(err)
				}
				if tc.path == "funds-transfers" {
					want["DateType"] = json.RawMessage(`"P"`)
					want["ShowStatus"] = json.RawMessage(`[{"Status":-1},{"Status":0},{"Status":1},{"Status":2},{"Status":3},{"Status":4},{"Status":5},{"Status":7}]`)
				}
				for k, v := range want {
					if string(got[k]) != string(v) {
						t.Errorf("%s: got %s, want %s", k, got[k], v)
					}
				}
				return response(200, `{"Data":[{"RecordKey":12,"StatusInfo":{"Status":4},"HistoryStamps":[{"Stamp":"ok"}],"Amount":9007199254740993}]}`)
			})
			var in map[string]any
			if err := json.Unmarshal([]byte(tc.input), &in); err != nil {
				t.Fatal(err)
			}
			out := call(t, p, tc.id, in, creds, 200)
			if calls != 2 || !strings.Contains(out, tc.output) || ((tc.id == "getPaymentHistory" || tc.id == "getPaymentStatus") && strings.Contains(out, "Amount")) {
				t.Fatal(calls, out)
			}
		})
	}
}
func TestCatalogAndValidation(t *testing.T) {
	ops := router.Catalog().Operations
	if len(ops) != 6 {
		t.Fatal(len(ops))
	}
	for _, op := range ops {
		if !op.ReadOnly || op.Method != "GET" {
			t.Fatal(op)
		}
	}
	p := setup(t, func(*http.Request) *http.Response { t.Fatal("unexpected request"); return nil })
	for _, origin := range []string{"http://test.gtreasury.net", "https://test.gtreasury.net.invalid", "https://user@test.gtreasury.net", "https://test.gtreasury.net/path", "https://test.gtreasury.net?q=1"} {
		call(t, p, "getPayment", map[string]any{"paymentId": 12}, strings.Replace(creds, "https://test.gtreasury.net:8443", origin, 1), 401)
	}
	call(t, p, "requestToken", nil, creds, 404)
	call(t, p, "getPayment", map[string]any{"paymentId": 0}, creds, 400)
	call(t, p, "getAccount", map[string]any{"accountId": " "}, creds, 400)
	for _, in := range []map[string]any{{"startDate": "2026-02-30", "endDate": "2026-03-01"}, {"startDate": "2026-02-20", "endDate": "2026-02-10"}, {"startDate": "2026-02-01", "endDate": "2026-02-02", "pageSize": 501}} {
		call(t, p, "searchPayments", in, creds, 400)
	}
}

func TestSessionRenewal(t *testing.T) {
	for _, last := range []int{200, 401} {
		calls := 0
		p := setup(t, func(r *http.Request) *http.Response {
			calls++
			switch calls {
			case 1:
				return response(200, `{"Data":"old"}`)
			case 2:
				return response(401, "secret")
			case 3:
				return response(200, `{"Data":"new"}`)
			case 4:
				if r.Header.Get("GT-token") != "new" {
					t.Fatal("session did not change")
				}
				return response(last, `{"Data":[]}`)
			default:
				t.Fatal("too many requests")
				return nil
			}
		})
		call(t, p, "getAccount", map[string]any{"accountId": "test"}, creds, last)
		if calls != 4 {
			t.Fatal(calls)
		}
	}
}

func TestPaymentResponses(t *testing.T) {
	for _, tc := range []struct {
		code     int
		data     string
		want     int
		contains string
	}{
		{403, "secret", 403, "failed"},
		{200, `{"Data":[]}`, 404, "not found"},
		{200, `{"Data":[{"RecordKey":13}]}`, 502, "record key"},
		{200, `{"Data":[{"RecordKey":12,"StatusInfo":{"Status":"4"}}]}`, 502, "invalid"},
		{200, `{"Data":[{"RecordKey":12,"StatusInfo":{"Status":42}}]}`, 200, "Unknown"},
		{200, `{"Data":[{"RecordKey":12,"StatusInfo":{"Status":0}}]}`, 200, "Approval needed"},
		{200, `{"Data":[null]}`, 502, "Invalid"},
		{200, `{"Errors":["secret"],"Data":[]}`, 502, "Unexpected"},
		{200, `{"Data":"secret"}`, 502, "Unexpected"},
	} {
		p := setup(t, func(r *http.Request) *http.Response {
			if r.URL.Path == "/api/v1/auth/request-token" {
				return response(200, `{"Data":"secret"}`)
			}
			return response(tc.code, tc.data)
		})
		out := call(t, p, "getPaymentStatus", map[string]any{"paymentId": 12}, creds, tc.want)
		if strings.Contains(out, "secret") || !strings.Contains(out, tc.contains) {
			t.Fatal(out)
		}
	}
}

func TestRejectRedirects(t *testing.T) {
	for _, redirectAt := range []int{1, 2} {
		calls := 0
		p := setup(t, func(r *http.Request) *http.Response {
			calls++
			if calls > redirectAt {
				t.Fatal("followed redirect")
			}
			if calls < redirectAt {
				return response(200, `{"Data":"session"}`)
			}
			res := response(307, "secret")
			res.Header.Set("Location", "https://example.invalid")
			return res
		})
		call(t, p, "getAccount", map[string]any{"accountId": "ABC"}, creds, 502)
	}
}
