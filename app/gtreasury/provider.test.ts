import { afterEach, expect, test } from "bun:test";
import { request } from "@valon-technologies/gestalt";
import { provider } from "./provider.ts";

const origin = "https://example.gtreasury.net:8443";
const connect = (api_base_url = origin) =>
  request(JSON.stringify({ api_base_url, operator_id: "reader", access_key: "secret" }));
const dates = { startDate: "2026-01-01", endDate: "2026-01-02" };
const auth = () => Response.json({ Data: "session" });
const payment = { RecordKey: 12, StatusInfo: { Status: 0 }, PaymentDetail: "private" };
const original = globalThis.fetch;
afterEach(() => {
  globalThis.fetch = original;
});

function mockGT(...results: Response[]) {
  const calls: Request[] = [];
  globalThis.fetch = Object.assign(
    async (url: RequestInfo | URL, options?: RequestInit) => {
      calls.push(new Request(url, options));
      return results.shift()!;
    },
    { preconnect: original.preconnect },
  );
  return calls;
}

test("limits the catalog to six read operations", () => {
  const ops = provider.staticCatalog().operations;
  expect(ops.map((op) => op.id)).toEqual([
    "getPayment",
    "getPaymentStatus",
    "getPaymentHistory",
    "searchPayments",
    "getAccount",
    "getAccountBalance",
  ]);
  expect(ops.every((op) => op.readOnly && op.method === "GET")).toBe(true);
});

test("isolates credentials and returns only the requested status", async () => {
  const calls = mockGT(auth(), Response.json({ Data: [payment] }));
  const result = await provider.execute("getPaymentStatus", { paymentId: 12 }, connect());
  expect(result.json<unknown>()).toEqual({ paymentId: 12, status: 0, label: "Approval needed" });
  expect(calls.map((r) => r.url)).toEqual([
    origin + "/api/v1/auth/request-token",
    origin + "/api/v1/funds-transfers/view",
  ]);
  expect(calls.every((r) => r.method === "POST" && r.redirect === "error")).toBe(true);
  expect(calls[0].headers.get("GT-access-key")).toBe("secret");
  expect(calls[0].headers.get("GT-oper-id")).toBe("reader");
  expect(calls[1].headers.get("GT-token")).toBe("session");
  expect(calls[1].headers.has("GT-access-key")).toBe(false);
  expect(calls[1].headers.has("GT-oper-id")).toBe(false);
  expect(await calls[1].json()).toMatchObject({ RecordKey: 12, PageSize: 1, IncludePaymentDetail: false });
});

test("refreshes once on a rejected session and retrieves payment detail", async () => {
  const calls = mockGT(
    auth(),
    new Response(null, { status: 401 }),
    Response.json({ Data: "new" }),
    Response.json({ Data: [payment] }),
  );
  expect((await provider.execute("getPayment", { paymentId: 12 }, connect())).json<unknown>()).toEqual(
    payment,
  );
  expect(calls[3].headers.get("GT-token")).toBe("new");
  expect(await calls[3].json()).toMatchObject({ RecordKey: 12, IncludePaymentDetail: true });
});

test("distinguishes missing, mismatched, malformed and unknown statuses", async () => {
  for (const [Data, status] of [
    [[], 404],
    [[{ RecordKey: 13 }], 502],
    [[payment, payment], 502],
    [[{ RecordKey: 12 }], 502],
  ] as const) {
    mockGT(auth(), Response.json({ Data }));
    expect((await provider.execute("getPaymentStatus", { paymentId: 12 }, connect())).status).toBe(status);
  }
  mockGT(auth(), Response.json({ Data: [{ RecordKey: 12, StatusInfo: { Status: 99 } }] }));
  expect((await provider.execute("getPaymentStatus", { paymentId: 12 }, connect())).json<unknown>()).toEqual({
    paymentId: 12,
    status: 99,
    label: "Unknown",
  });
});

test("requests all known statuses and the selected process-date page", async () => {
  const calls = mockGT(auth(), Response.json({ Data: [payment] }));
  const result = await provider.execute("searchPayments", { ...dates, page: 2, pageSize: 10 }, connect());
  expect(result.json<unknown>()).toEqual({ Data: [payment] });
  expect(await calls[1].json()).toEqual({
    StartDate: dates.startDate,
    EndDate: dates.endDate,
    DateType: "P",
    Page: 2,
    PageSize: 10,
    IncludePaymentDetail: false,
    ShowStatus: [-1, 0, 1, 2, 3, 4, 5, 7].map((Status) => ({ Status })),
  });
});

test("uses the vendor account ID casing for each view", async () => {
  const calls = mockGT(auth(), Response.json({ Data: [] }), auth(), Response.json({ Data: [] }));
  await provider.execute("getAccount", { accountId: "A" }, connect());
  await provider.execute("getAccountBalance", { accountId: "A", ...dates }, connect());
  expect(calls[1].url).toEndWith("/accounts/view");
  expect(await calls[1].json()).toEqual({ AccountID: "A" });
  expect(calls[3].url).toEndWith("/balances/view");
  expect(await calls[3].json()).toEqual({
    AccountId: "A",
    DateType: "V",
    BalanceType: "Actual",
    StartDate: dates.startDate,
    EndDate: dates.endDate,
    Page: 1,
    PageSize: 100,
  });
});

test("rejects invalid filters and untrusted origins before calling GTreasury", async () => {
  const calls = mockGT();
  for (const override of [
    { page: 0 },
    { pageSize: 501 },
    { endDate: "2026-02-30" },
    { startDate: "2026-02-01" },
  ]) {
    expect((await provider.execute("searchPayments", { ...dates, ...override }, connect())).status).toBe(400);
  }
  expect((await provider.execute("getPayment", { paymentId: -1 }, connect())).status).toBe(400);
  expect((await provider.execute("getAccount", { accountId: " " }, connect())).status).toBe(400);
  for (const url of [
    "http://example.gtreasury.net",
    "https://example.gtreasury.net.example.com",
    origin + "/other",
  ]) {
    expect((await provider.execute("searchPayments", dates, connect(url))).status).toBe(401);
  }
  expect(calls).toHaveLength(0);
});

test("suppresses vendor errors and rejects malformed data", async () => {
  for (const result of [
    new Response("secret", { status: 403 }),
    Response.json({ Data: [], Errors: ["secret"] }),
    Response.json({ Data: "secret" }),
  ]) {
    mockGT(auth(), result);
    const response = await provider.execute("searchPayments", dates, connect());
    expect(response.ok).toBe(false);
    expect(response.text()).not.toContain("secret");
  }
});

test("returns only payment history and handles missing stamps", async () => {
  const history = [{ Stamp: "2250", ExtendedDescription: "Confirm[ABC]" }];
  for (const HistoryStamps of [history, null, undefined]) {
    const calls = mockGT(auth(), Response.json({ Data: [{ ...payment, HistoryStamps }] }));
    const result = await provider.execute("getPaymentHistory", { paymentId: 12 }, connect());
    expect(result.json<unknown>()).toEqual({ paymentId: 12, history: HistoryStamps ?? [] });
    expect(await calls[1].json()).toMatchObject({ IncludeHistory: true, IncludePaymentDetail: false });
  }
});

test("declares the per-user Connect fields and keeps token exchange private", async () => {
  const manifest = Bun.YAML.parse(await Bun.file(import.meta.dir + "/manifest.yaml").text());
  expect(manifest).toMatchObject({
    spec: {
      connections: {
        default: {
          mode: "subject",
          auth: {
            type: "manual",
            credentials: [
              { name: "api_base_url" },
              { name: "operator_id" },
              { name: "access_key" },
            ],
          },
        },
      },
    },
  });
  const catalog = Bun.YAML.parse(await Bun.file(import.meta.dir + "/catalog.yaml").text());
  expect(catalog).toEqual(JSON.parse(provider.catalogJson()));
  const calls = mockGT();
  expect((await provider.execute("requestToken", {}, connect())).status).toBe(404);
  expect(calls).toHaveLength(0);
});
