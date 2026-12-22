# Google Calendar

Read and manage Google calendars and events.

## Configuration

Reference this provider in your Gestalt configuration:

```yaml
apps:
  google_calendar:
    source: github.com/valon-technologies/gestalt-providers/app/google_calendar
    version: ...
```

See [Getting Started](https://gestaltd.ai/getting-started) and
[Configuration](https://gestaltd.ai/configuration).

## Capabilities

Declarative provider built on the Google Calendar OpenAPI specification. Exposes
operations to list calendars, create secondary calendars, inspect and manage
sharing rules, and list, create, update, delete and quick-add events.

Authenticates with Google OAuth 2.0.

## Configuration Reference

Use this provider from a Gestalt configuration entry like:

```yaml
apps:
  google_calendar:
    source: github.com/valon-technologies/gestalt-providers/app/google_calendar
    version: ...
    config:
      clientId: ${GOOGLE_CALENDAR_CLIENT_ID}
      clientSecret: ${GOOGLE_CALENDAR_CLIENT_SECRET}
```

Provider config fields:

- `clientId` (required): Google OAuth client ID for Google Calendar.
- `clientSecret` (required): Google OAuth client secret for Google Calendar.

Connections and authentication:

- `default` uses OAuth 2.0.
  - Requested scopes: `https://www.googleapis.com/auth/calendar`.

Operation surfaces: OpenAPI.

Representative operations include:

- `events.list`
- `events.quickAdd`
- `calendarList.list`
- `calendarList.get`
- `calendars.insert`
- `acl.list`
- `acl.insert`
- `acl.update`
- `events.get`
- `events.insert`
- `events.update`
- `events.delete`

## Usage Examples

Hosted apps call this provider with `app.invoke`. Pass `runAs` or `credentialMode` in the invoke options when an operation needs a service-account identity or managed credentials instead of the caller's OAuth token.

Example `events.list` call:

```ts
await app.invoke("google_calendar", "events.list", { calendarId: "primary", maxResults: 10 });
```

Example `events.quickAdd` call:

```ts
await app.invoke("google_calendar", "events.quickAdd", { calendarId: "primary", text: "Team sync tomorrow at 10am" });
```

### Create a secondary calendar and grant domain read access

Use the intended [data owner's Google connection](https://developers.google.com/workspace/calendar/api/v3/reference/calendars/insert)
for all calls. Persist the returned ID before changing permissions so a retry can
resume sharing without creating another calendar. The caller supplies the domain.

```ts
const { id: calendarId } = await app.invoke("google_calendar", "calendars.insert", {
  summary: "Team schedule",
});
const scope = { type: "domain", value: "example.com" };
const params = { calendarId, scope, role: "reader", sendNotifications: false };
await app.invoke("google_calendar", "acl.insert", params);
```

Before inserting a rule, check `acl.list` for existing grants, following
`nextPageToken` with `pageToken`. If a domain rule already exists, use
`acl.update` with its `ruleId` and the desired rule fields. Verify sharing
before publishing events. Workspace policy can restrict the effective access.
[Sharing](https://developers.google.com/workspace/calendar/api/concepts/sharing)
and subscribing are separate actions.

## Documentation
- [Provider Development](https://gestaltd.ai/providers)
- [Manifest Reference](https://gestaltd.ai/reference/plugin-manifests)
