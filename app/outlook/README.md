# Microsoft Outlook

Read-only Gestalt app for Outlook mail through Microsoft Graph `v1.0`. Every
operation acts only on the signed-in user's own mailbox. It works with work or
school Microsoft 365 accounts; personal Outlook.com accounts are not supported.

## Operations

| Operation | Use |
| --- | --- |
| `get_me` | Signed-in user's profile |
| `list_messages` | List or search messages |
| `get_message` | One message, including its body |
| `list_message_attachments`, `get_message_attachment` | Attachments; files return base64 `contentBytes` |
| `list_mail_folders`, `get_mail_folder` | Mail folders |
| `list_folder_messages` | Messages in one folder, for example `inbox` |

Graph query options are exposed with a `dollar_` prefix, for example
`dollar_top`, `dollar_search`, and `dollar_select`:

```bash
gestalt app invoke outlook list_messages -p dollar_top=5 -p dollar_select=subject,from
```

## Authentication

Users sign in with delegated OAuth 2.0 against the multi-tenant `organizations`
Microsoft Entra endpoint. The scopes are `offline_access`, `User.Read`, and
`Mail.Read`.

Microsoft Entra does not support dynamic client registration, so each deployment
provides one app registration. See [ENTRA_SETUP.md](ENTRA_SETUP.md).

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

## Local development without an app registration

You can connect with a pasted Microsoft Graph access token instead of OAuth.
The token is short-lived and is not refreshed, so use this only on your own
machine. Bind `default` to a manual connection in your local config:

```yaml
connections:
  outlook-local-token:
    mode: subject
    auth:
      type: manual
      credentials:
        - name: token
          label: Microsoft Graph access token
apps:
  outlook:
    connections:
      default:
        ref: outlook-local-token
    config:
      clientId: unused
      clientSecret: unused
```

1. Sign in to [Graph Explorer](https://developer.microsoft.com/graph/graph-explorer)
   and run `GET /me/messages`. If it returns 403, the account still needs
   `Mail.Read` consent.
2. Copy the token from the **Access token** tab.
3. Run `gestalt app connect outlook` and paste the token at the prompt.

See [Getting Started](https://gestaltd.ai/getting-started) and [Configuration](https://gestaltd.ai/configuration).
