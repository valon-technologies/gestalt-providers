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
The Go provider uses Gestalt’s OpenAPI loader and declarative runtime for the three read endpoints.
It maps six tools to those endpoints.
The payment tools select different fields from the same funds transfer response.
GTreasury requires two custom headers for the session exchange.
The adapter sends the access key only to the token endpoint.
It uses the session token for read requests and retries once if GTreasury rejects the session.
The Gestalt catalog excludes the token endpoint.

## Development

Check out the Gestalt repository next to this repository.
Use the revision in `.github/gestalt-ref`.
Run `go test ./...` in this directory.
Run `GESTALT_APP_WRITE_CATALOG=catalog.yaml go run .` after you change the tool definitions.

## Icon

The icon uses the mark from the [Ripple Treasury logo](https://cdn.prod.website-files.com/69a58994a3daefc00194d75d/6abd421ab81d023e2f37c16d_ripple-treasury-logo-for-schema.svg).
