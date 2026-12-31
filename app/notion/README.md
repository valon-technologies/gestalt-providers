# Notion

Current Notion REST operations plus the official Notion MCP tool surface.

## Configuration

Reference this provider in your Gestalt configuration:

```yaml
apps:
  notion:
    source: github.com/valon-technologies/gestalt-providers/app/notion
    version: ...
```

See [Getting Started](https://gestaltd.ai/getting-started) and
[Configuration](https://gestaltd.ai/configuration).

## Capabilities

Declarative provider with both an OpenAPI surface and an
[MCP](https://modelcontextprotocol.io/) surface. The OpenAPI surface exposes
Notion REST API operations, while the MCP surface connects to the official
Notion MCP server for tool-based interactions.

REST operations authenticate with Notion OAuth, a manually supplied internal
integration secret, or a personal access token (PAT) selected per invocation.
MCP tools authenticate with Notion MCP OAuth.

## Configuration Reference

Use this provider from a Gestalt configuration entry like:

```yaml
apps:
  notion:
    source: github.com/valon-technologies/gestalt-providers/app/notion
    version: ...
```

This provider does not define provider-level config fields in its config schema. Configure credentials through the connection described below.

Connections and authentication:

- `OAuth` uses OAuth 2.0; mode `subject`.
- `ApiKey` uses manual credentials; mode `subject`.
  - Credential fields: `token`.
  - `token`: Create an internal integration at [notion.so/profile/integrations](https://www.notion.so/profile/integrations) and copy its secret, then share the relevant pages or databases with the integration
- `PAT` uses bearer auth; mode `subject`.
  - Credential fields: `token`.
  - `token`: Create a PAT in the [Notion Developer portal](https://www.notion.so/developers/tokens) with the Notion API capability; the token acts as you (uses your workspace membership and page permissions, no bot page-sharing), expires one year after creation, and cannot call `users.list` (see [PAT permissions](https://developers.notion.com/guides/get-started/personal-access-tokens#permissions-and-content-access)). Pass `connection: PAT` (or select the PAT instance in the CLI) when invoking REST operations.
- `MCP` uses MCP OAuth; mode `subject`.

Managed request headers:

- `Notion-Version: 2026-03-11`

Operation surfaces: OpenAPI, MCP.

Representative operations include:

- `search`
- `pages.create`
- `pages.retrieve`
- `pages.update`
- `pages.properties.retrieve`
- `pages.retrieveMarkdown`
- `pages.updateMarkdown`
- `blocks.retrieve`

- REST operations use the managed `Notion-Version` header and accept any declared REST connection (`OAuth`, `ApiKey`, or `PAT`) via per-invoke `connection` selection. MCP tools use the separate MCP OAuth connection.

## Usage Examples

Hosted apps call this provider with `app.invoke`. Pass `runAs` or `credentialMode` in the invoke options when an operation needs a service-account identity or managed credentials instead of the caller's OAuth token.

Example `search` call:

```bash
gestalt invoke notion --connection PAT --instance default search -p query=Roadmap
```

```ts
await app.invoke("notion", "search", { query: "Roadmap" }, { connection: "PAT" });
```

## Direct video uploads

Requires a Gestalt server with declarative multipart upload support. This is a
REST capability; the separate official Notion MCP connection is unchanged.
Use an existing `OAuth`, `ApiKey`, or `PAT` REST connection with permission to
insert content on the destination page. No Notion token is passed by the helper;
Gestalt resolves the caller's stored connection and enforces its normal access
policy.

Run the local-file helper from this repository (requires `uv`):

```bash
uv run app/notion/upload_video.py ./demo.mp4 \
  --base-url https://your-gestalt-server.example \
  --page-id YOUR_NOTION_PAGE_ID \
  --connection OAuth --instance default
```

Set `GESTALT_API_KEY` to your own Gestalt API key in your local environment before
running the command. The helper sends local bytes directly through Gestalt to
Notion; it does not publish the video or create a public/signed download URL.

- `fileUploads.create` starts the upload and returns its `id`.
- `fileUploads.send` sends a file or part as `multipart/form-data`. Supply
  `file_upload_id` as a text field and `file` as the binary file field. Supply
  `part_number` for multi-part uploads. Select the REST connection with the
  `_connection` and `_instance` query parameters, as for JSON invocations.
- `fileUploads.complete` finalizes only multi-part uploads after all parts succeed.
- `fileUploads.retrieve` returns the current status and expiry.
- Once status is `uploaded`, `blocks.children.append` attaches a `video` block
  whose `video.type` is `file_upload` and whose `video.file_upload.id` is the
  upload ID.

The helper uses one request for videos up to 20 MiB and sequential 10 MiB parts
for larger videos. Notion permits 5-20 MiB parts except for the final part, which
may be smaller. Workspace limits still apply (up to 5 GiB for paid workspaces).
Attach the upload within one hour of creation. A send/complete failure stops the
helper without attaching an incomplete video; it does not retry mutations.

JSON invocations can also pass a binary file as an object with `filename`,
`content_type`, and standard padded `content_base64`. The existing JSON request
size limit still applies, so use multipart HTTP requests for video-sized data.

References: [small files](https://developers.notion.com/guides/data-apis/uploading-small-files),
[large files](https://developers.notion.com/guides/data-apis/sending-larger-files).

## Documentation
- [Provider Development](https://gestaltd.ai/providers)
- [Manifest Reference](https://gestaltd.ai/reference/plugin-manifests)
