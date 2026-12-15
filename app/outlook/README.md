# Microsoft Outlook

Gestalt app for Outlook with two ways to connect. A user connects through
**one** of them; both act only on the signed-in user's own account.

| Connection | Surface | Covers | Needs |
| --- | --- | --- | --- |
| `default` (Microsoft Graph) | REST, `openapi.yaml` | Mail, calendar, contacts, OneDrive and SharePoint files, profile | Any work or school Microsoft 365 tenant |
| `MCP` (Agent 365 Mail MCP) | MCP | Mail tools from Microsoft's Work IQ Mail server | Agent 365 / Frontier tenant and a Copilot license |

Pick Microsoft Graph unless the tenant is enrolled in Agent 365 and you want
Microsoft's own mail tools. The two connections use separate tokens, because a
Microsoft Entra token is valid for one resource only. Both use the same Entra
app registration and the same `clientId` and `clientSecret`.

## Microsoft Graph connection

Curated Graph `v1.0` operations in `openapi.yaml`:

- profile: `get_me`
- mail: list, search, get, create draft, update, send, reply, reply all,
  forward, move, delete, attachments, mail folders
- calendar: calendars, events, calendar view, create, update, delete, accept,
  tentatively accept, decline, free/busy schedule
- contacts: list, get, create, update, delete
- files: OneDrive root, search, shared with me, drive items, folder children,
  download, overwrite, sharing links, SharePoint site and library discovery

Delegated scopes: `offline_access`, `User.Read`, `Mail.ReadWrite`, `Mail.Send`,
`Calendars.ReadWrite`, `Contacts.ReadWrite`, `Files.ReadWrite.All`,
`Sites.Read.All`. For SharePoint lists and pages, use the `sharepoint` app.

## Agent 365 Mail MCP connection

### Endpoint

```text
https://agent365.svc.cloud.microsoft/agents/servers/mcp_MailTools
```

The endpoint is tenant-agnostic: the user's organization is taken from their
access token, so one app definition serves users from any Microsoft Entra
tenant.

### Requirements

- A work or school Microsoft Entra tenant enabled for Agent 365 / Frontier.
  Personal Outlook.com accounts are not supported.
- A Microsoft 365 Copilot license for each connecting user.
- The server is in preview; tool names and schemas may change.

## Authentication

Both connections: users sign in with delegated OAuth 2.0 against the multi-tenant
`organizations` Microsoft Entra endpoint. Microsoft Entra does not support
dynamic client registration, so the deployment provides one app registration:

1. Register an app in Microsoft Entra with **Supported account types** set to
   *Accounts in any organizational directory (multitenant)*, and add a web
   redirect URI for your Gestalt deployment.
2. Under **API permissions**, add the delegated permissions for each connection
   you will offer: the Microsoft Graph scopes above, and for MCP the
   **Agent 365 Tools** permission `McpServers.Mail.All`. See
   [ENTRA_SETUP.md](ENTRA_SETUP.md).
3. Create a client secret and supply the client ID and secret as app config.

Each customer tenant's administrator must consent to the app (or allow user
consent for it) before their users can connect. Every tool acts only on the
connected user's mailbox.

## Configuration

```yaml
apps:
  outlook:
    source: github.com/valon-technologies/gestalt-providers/app/outlook
    version: 0.0.1-alpha.1
    config:
      clientId: <entra-client-id>
      clientSecret: <entra-client-secret>
```

See [Getting Started](https://gestaltd.ai/getting-started) and [Configuration](https://gestaltd.ai/configuration).
