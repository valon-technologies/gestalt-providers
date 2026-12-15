# GTreasury (Ripple Treasury)

Use this provider to read payments, account details, and actual balances.
The provider does not support payment creation, approval, or cancellation.

## Connect

Create a subject connection with a read-only GTreasury operator.
Enter the HTTPS API origin, operator ID, and access key in Gestalt.
Use an origin under `gtreasury.net`. Include the port if your administrator specifies one.
Do not include a path, query, or credentials in the origin.

## Operations

| Operation | Inputs | Result |
| --- | --- | --- |
| `getPayment` | `paymentId` | Funds transfer details |
| `getPaymentStatus` | `paymentId` | Current status code and label |
| `getPaymentHistory` | `paymentId` | History stamps |
| `searchPayments` | `startDate`, `endDate` | Payments by process date |
| `getAccount` | `accountId` | Account records |
| `getAccountBalance` | `accountId`, `startDate`, `endDate` | Actual balance records by value date |

Use the numeric GTreasury record key for `paymentId`.
Use dates in YYYY-MM-DD format.
For date ranges, specify `page` and `pageSize` to select a page.
The default page contains up to 100 records. The maximum page size is 500.

## OpenAPI and authentication

[The OpenAPI document](openapi.yaml) describes the four upstream requests that this integration uses.
The provider uses `openapi-fetch` with types that `openapi-typescript` generates from the document.
GTreasury requires two custom headers for the session exchange.
The adapter sends the access key only to the token endpoint.
It uses the session token for read requests and retries once if GTreasury rejects the session.
The Gestalt catalog excludes the token endpoint.

## Development

Run `bun install --frozen-lockfile` in this directory.
After you change the OpenAPI document, run `bun run generate`.
Run `bun run check` to verify the generated types and run the provider tests.
