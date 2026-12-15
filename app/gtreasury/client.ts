import { response, type Request } from "@valon-technologies/gestalt";
import createClient from "openapi-fetch";
import type { paths } from "./api";

type Row = Record<string, unknown>;
type Client = ReturnType<typeof createClient<paths>>;
type Result = { response: Response; data?: { Data: Row[]; Errors?: unknown[] } };

function connection(token: string) {
  try {
    const { api_base_url, operator_id, access_key } = JSON.parse(token);
    if (![operator_id, access_key].every((v) => typeof v === "string" && v.trim())) return;
    const url = new URL(api_base_url);
    if (
      url.protocol !== "https:" ||
      !url.hostname.endsWith(".gtreasury.net") ||
      url.username ||
      url.password ||
      url.pathname !== "/" ||
      url.search ||
      url.hash
    )
      return;
    return { origin: url.origin, operator: operator_id, key: access_key };
  } catch {
    return;
  }
}

function failure(status: number) {
  return response(status === 401 || status === 403 ? status : 502, {
    error: "GTreasury request failed.",
    upstreamStatus: status,
  });
}

// Keep the access key on the authentication request. Never expose the token as an operation result.
export async function view(
  request: Request,
  read: (client: Client) => Promise<Result>,
  project: (rows: Row[]) => unknown = (rows) => ({ Data: rows }),
) {
  const credentials = connection(request.token);
  if (!credentials)
    return response(401, { error: "Check the GTreasury connection and HTTPS *.gtreasury.net origin." });
  const client = (headers: Record<string, string>) =>
    createClient<paths>({
      baseUrl: credentials.origin,
      redirect: "error",
      signal: AbortSignal.timeout(30000),
      headers: { "Content-Type": "application/json", ...headers },
    });
  try {
    for (let attempt = 0; attempt < 2; attempt++) {
      const auth = await client({
        "GT-oper-id": credentials.operator,
        "GT-access-key": credentials.key,
      }).POST("/api/v1/auth/request-token");
      if (!auth.response.ok) {
        if (!attempt && (auth.response.status === 401 || auth.response.status >= 500)) {
          await Bun.sleep(1000);
          continue;
        }
        return failure(auth.response.status);
      }
      const token = auth.data?.Data;
      if (typeof token !== "string" || !token.trim()) break;
      const result = await read(client({ "GT-token": token }));
      if (!attempt && result.response.status === 401) continue;
      if (!result.response.ok) return failure(result.response.status);
      const { Data, Errors } = result.data ?? {};
      if (
        (Errors && (!Array.isArray(Errors) || Errors.length)) ||
        !Array.isArray(Data) ||
        Data.some((row) => !row || typeof row !== "object" || Array.isArray(row))
      )
        break;
      return project(Data);
    }
  } catch {
    // Network errors and upstream bodies can contain sensitive information.
    return response(502, { error: "Could not read the GTreasury response." });
  }
  return response(502, { error: "Unexpected GTreasury response." });
}
