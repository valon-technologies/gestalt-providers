import { defineApp, operation, response, s } from "@valon-technologies/gestalt";
import { view } from "./client.ts";

const statuses = new Map([
  [-1, "Draft"],
  [0, "Approval needed"],
  [1, "Ready to extract"],
  [2, "Extracted"],
  [3, "Confirmed"],
  [4, "Completed"],
  [5, "Failed"],
  [7, "Void"],
]);
const paymentFilters = {
  DateType: "P" as const,
  ShowStatus: [...statuses.keys()].map((Status) => ({ Status })),
};
const range = {
  startDate: s.string({ description: "First date, YYYY-MM-DD." }),
  endDate: s.string({ description: "Last date, YYYY-MM-DD." }),
  page: s.optional(s.integer({ description: "Page number, starting at 1." })),
  pageSize: s.optional(s.integer({ description: "Rows per page, 1 to 500. Default 100." })),
};

function windowFor({
  startDate,
  endDate,
  page = 1,
  pageSize = 100,
}: {
  startDate: string;
  endDate: string;
  page?: number;
  pageSize?: number;
}) {
  const valid = (d: string) =>
    /^\d{4}-\d{2}-\d{2}$/.test(d) &&
    Number.isFinite(Date.parse(d)) &&
    new Date(d).toISOString().startsWith(d);
  if (
    !valid(startDate) ||
    !valid(endDate) ||
    startDate > endDate ||
    !Number.isSafeInteger(page) ||
    page < 1 ||
    pageSize < 1 ||
    pageSize > 500
  )
    return;
  return { StartDate: startDate, EndDate: endDate, Page: page, PageSize: pageSize };
}
const invalidRange = () => response(400, { error: "Check the date range, page and page size." });
const accountId = s.string({ description: "GTreasury account ID." });

function payment(id: "getPayment" | "getPaymentStatus" | "getPaymentHistory") {
  const descriptions = {
    getPayment: "Read one GTreasury funds transfer with payment details by record key.",
    getPaymentStatus: "Read only the current payment status by GTreasury record key.",
    getPaymentHistory: "Read GTreasury history stamps for one payment by record key.",
  };
  return operation({
    id,
    description: descriptions[id],
    method: "GET",
    readOnly: true,
    input: s.object({ paymentId: s.integer({ description: "Positive GTreasury RecordKey." }) }),
    handler({ paymentId }, request) {
      if (!Number.isSafeInteger(paymentId) || paymentId < 1)
        return response(400, { error: "Invalid record key." });
      return view(
        request,
        (client) =>
          client.POST("/api/v1/funds-transfers/view", {
            body: {
              ...paymentFilters,
              StartDate: "1970-01-01",
              EndDate: "2099-12-31",
              RecordKey: paymentId,
              IncludePaymentDetail: id === "getPayment",
              IncludeHistory: id === "getPaymentHistory",
              Page: 1,
              PageSize: 1,
            },
          }),
        (rows) => {
          if (!rows.length) return response(404, { error: "Payment not found." });
          if (rows.length !== 1 || String(rows[0].RecordKey) !== String(paymentId))
            return response(502, { error: "Unexpected payment record key." });
          if (id === "getPayment") return rows[0];
          if (id === "getPaymentHistory") {
            const history = rows[0].HistoryStamps ?? [];
            if (!Array.isArray(history)) return response(502, { error: "Invalid payment history." });
            return { paymentId, history };
          }
          const status = (rows[0].StatusInfo as { Status?: unknown } | null)?.Status;
          if (typeof status !== "number" || !Number.isInteger(status))
            return response(502, { error: "Missing or invalid payment status." });
          return { paymentId, status, label: statuses.get(status) ?? "Unknown" };
        },
      );
    },
  });
}

export const provider = defineApp({
  displayName: "GTreasury (Ripple Treasury)",
  description: "Read GTreasury payments, account details, and balances.",
  connectionMode: "subject",
  operations: [
    payment("getPayment"),
    payment("getPaymentStatus"),
    payment("getPaymentHistory"),
    operation({
      id: "searchPayments",
      method: "GET",
      readOnly: true,
      description: "List one page of GTreasury payments by process date across known statuses.",
      input: s.object(range),
      handler(input, request) {
        const dates = windowFor(input);
        if (!dates) return invalidRange();
        return view(request, (client) =>
          client.POST("/api/v1/funds-transfers/view", {
            body: { ...paymentFilters, ...dates, IncludePaymentDetail: false },
          }),
        );
      },
    }),
    operation({
      id: "getAccount",
      method: "GET",
      readOnly: true,
      description: "Read GTreasury account information by account ID.",
      input: s.object({ accountId }),
      handler(input, request) {
        if (!input.accountId.trim()) return response(400, { error: "Specify an account ID." });
        return view(request, (client) =>
          client.POST("/api/v1/accounts/view", { body: { AccountID: input.accountId.trim() } }),
        );
      },
    }),
    operation({
      id: "getAccountBalance",
      method: "GET",
      readOnly: true,
      description: "List one page of actual GTreasury balance records by account and value date.",
      input: s.object({ accountId, ...range }),
      handler(input, request) {
        const dates = windowFor(input);
        if (!dates) return invalidRange();
        if (!input.accountId.trim()) return response(400, { error: "Specify an account ID." });
        return view(request, (client) =>
          client.POST("/api/v1/balances/view", {
            body: {
              ...dates,
              AccountId: input.accountId.trim(),
              BalanceType: "Actual",
              DateType: "V",
            },
          }),
        );
      },
    }),
  ],
});
