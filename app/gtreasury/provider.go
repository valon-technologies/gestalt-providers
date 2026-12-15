package main

import (
	"context"
	"encoding/json"
	"log"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/valon-technologies/gestalt/sdk/go"
)

func main() {
	if err := gestalt.ServeProvider(context.Background(), &provider{}, router); err != nil {
		log.Fatal(err)
	}
}

func read[T any](id, desc string, fn func(*provider, context.Context, T, gestalt.Request) reply) gestalt.Registration[provider] {
	return gestalt.Register(gestalt.Operation[T, map[string]any]{ID: id, Description: desc, Method: "GET", ReadOnly: true},
		func(p *provider, ctx context.Context, in T, req gestalt.Request) (reply, error) {
			return fn(p, ctx, in, req), nil
		})
}

var router = gestalt.MustRouter(
	payment("getPayment", "Read one GTreasury funds transfer with payment details by record key."),
	payment("getPaymentStatus", "Read only the current payment status by GTreasury record key."),
	payment("getPaymentHistory", "Read GTreasury history stamps for one payment by record key."),
	read("searchPayments", "List one page of GTreasury payments by process date across known statuses.", search),
	read("getAccount", "Read GTreasury account information by account ID.", account),
	read("getAccountBalance", "List one page of actual GTreasury balance records by account and value date.", balance),
).WithName("gtreasury")

type paymentInput struct {
	ID int64 `json:"paymentId" description:"Positive GTreasury RecordKey."`
}
type accountInput struct {
	ID string `json:"accountId" description:"GTreasury account ID."`
}
type dates struct {
	Start string `json:"startDate" description:"First date, YYYY-MM-DD."`
	End   string `json:"endDate" description:"Last date, YYYY-MM-DD."`
	Page  *int   `json:"page,omitempty" description:"Page number, starting at 1."`
	Size  *int   `json:"pageSize,omitempty" description:"Rows per page, 1 to 500. Default 100."`
}
type balanceInput struct {
	ID    string `json:"accountId" description:"GTreasury account ID."`
	Start string `json:"startDate" description:"First date, YYYY-MM-DD."`
	End   string `json:"endDate" description:"Last date, YYYY-MM-DD."`
	Page  *int   `json:"page,omitempty" description:"Page number, starting at 1."`
	Size  *int   `json:"pageSize,omitempty" description:"Rows per page, 1 to 500. Default 100."`
}

func (d dates) params() map[string]any {
	_, first := time.Parse(time.DateOnly, d.Start)
	_, last := time.Parse(time.DateOnly, d.End)
	page, size := 1, 100
	if d.Page != nil {
		page = *d.Page
	}
	if d.Size != nil {
		size = *d.Size
	}
	if first != nil || last != nil || d.Start > d.End || page < 1 || size < 1 || size > 500 {
		return nil
	}
	return map[string]any{"StartDate": d.Start, "EndDate": d.End, "Page": page, "PageSize": size}
}

var statuses = map[int]string{-1: "Draft", 0: "Approval needed", 1: "Ready to extract", 2: "Extracted", 3: "Confirmed", 4: "Completed", 5: "Failed", 7: "Void"}

func paymentFilters(body map[string]any) {
	var filters []map[string]int
	for _, code := range slices.Sorted(maps.Keys(statuses)) {
		filters = append(filters, map[string]int{"Status": code})
	}
	body["ShowStatus"] = filters
	body["DateType"] = "P"
	body["IncludePaymentDetail"] = false
}

func payment(id, desc string) gestalt.Registration[provider] {
	return read(id, desc, func(p *provider, ctx context.Context, in paymentInput, req gestalt.Request) reply {
		if in.ID < 1 || in.ID > 1<<53-1 {
			return failure(400, "Invalid record key.")
		}
		body := map[string]any{"StartDate": "1970-01-01", "EndDate": "2099-12-31", "RecordKey": in.ID, "Page": 1, "PageSize": 1}
		paymentFilters(body)
		body["IncludePaymentDetail"] = id == "getPayment"
		body["IncludeHistory"] = id == "getPaymentHistory"
		rows, r := p.view(ctx, req, "viewFundsTransfers", body)
		if r.Status != 200 {
			return r
		}
		if len(rows) == 0 {
			return failure(404, "Payment not found.")
		}
		if len(rows) != 1 || strings.Trim(string(rows[0]["RecordKey"]), "\"") != strconv.FormatInt(in.ID, 10) {
			return failure(502, "Unexpected payment record key.")
		}
		record := rows[0]
		switch id {
		case "getPaymentHistory":
			history := []json.RawMessage{}
			if raw := record["HistoryStamps"]; raw != nil && string(raw) != "null" && json.Unmarshal(raw, &history) != nil {
				return failure(502, "Invalid payment history.")
			}
			return gestalt.OK(map[string]any{"paymentId": in.ID, "history": history})
		case "getPaymentStatus":
			var info struct{ Status *int }
			if json.Unmarshal(record["StatusInfo"], &info) != nil || info.Status == nil {
				return failure(502, "Missing or invalid payment status.")
			}
			label, ok := statuses[*info.Status]
			if !ok {
				label = "Unknown"
			}
			return gestalt.OK(map[string]any{"paymentId": in.ID, "status": *info.Status, "label": label})
		default:
			result := make(map[string]any, len(record))
			for k, v := range record {
				result[k] = v
			}
			return gestalt.OK(result)
		}
	})
}

func search(p *provider, ctx context.Context, in dates, req gestalt.Request) reply {
	body := in.params()
	if body == nil {
		return failure(400, "Check the date range, page and page size.")
	}
	paymentFilters(body)
	_, r := p.view(ctx, req, "viewFundsTransfers", body)
	return r
}

func account(p *provider, ctx context.Context, in accountInput, req gestalt.Request) reply {
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return failure(400, "Specify an account ID.")
	}
	_, r := p.view(ctx, req, "viewAccounts", map[string]any{"AccountID": id})
	return r
}

func balance(p *provider, ctx context.Context, in balanceInput, req gestalt.Request) reply {
	body := dates{in.Start, in.End, in.Page, in.Size}.params()
	if body == nil {
		return failure(400, "Check the date range, page and page size.")
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return failure(400, "Specify an account ID.")
	}
	body["AccountId"], body["BalanceType"], body["DateType"] = id, "Actual", "V"
	_, r := p.view(ctx, req, "viewBalances", body)
	return r
}
