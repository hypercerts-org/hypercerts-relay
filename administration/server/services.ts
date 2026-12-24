import {
  ApiError,
  type ArchiveKey,
  type ArchiveKeyInput,
  type CreatedArchiveKey,
  type Command,
  type Job,
  type Acquisition,
  type JobDiagnostics,
  type JobLastFailure,
  type JobStateFilter,
  type Policy,
  type CoverageSource,
  type RepositoryDetailsPage,
} from "./contracts.ts";

// Commands applied by Relay or Jetstream. Collection directory crawls are
// applied by CollectionCrawls instead.
export type ServiceCommand = Exclude<Command, { kind: "collection_crawl" }>;
export interface ServiceConfig {
  url: string;
  token: string;
}
export class Services {
  constructor(
    private readonly relay: ServiceConfig,
    private readonly jetstream: ServiceConfig,
    options: { railwayPrivateNetwork?: boolean } = {},
  ) {
    for (const config of [relay, jetstream]) {
      const url = new URL(config.url);
      if (
        !allowedControlTransport(url, options.railwayPrivateNetwork ?? false) ||
        url.username ||
        url.password ||
        url.pathname !== "/" ||
        url.search ||
        url.hash
      )
        throw new Error(
          "Control services require HTTPS (or loopback / Railway private HTTP) without credentials, path or query",
        );
      config.url = url.origin;
    }
  }
  async call<T>(
    service: "relay" | "jetstream",
    path: string,
    method = "GET",
    body?: unknown,
    id?: string,
    timeout = 25000,
  ): Promise<T> {
    const config = service === "relay" ? this.relay : this.jetstream;
    let response: Response;
    try {
      response = await fetch(`${config.url}/hypercerts/v1${path}`, {
        method,
        headers: {
          Authorization: `Bearer ${config.token}`,
          "Content-Type": "application/json",
          ...(id ? { "Idempotency-Key": id } : {}),
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(timeout),
        redirect: "error",
      });
    } catch {
      throw new ApiError(503, `${service}_unavailable`);
    }
    return controlResponse<T>(response, service, path);
  }
  policy() {
    return this.call<Policy>("jetstream", "/policy");
  }
  archiveKeys() {
    return this.call<{ keys: ArchiveKey[] }>("jetstream", "/archive-keys");
  }
  createArchiveKey(input: ArchiveKeyInput) {
    return this.call<CreatedArchiveKey>(
      "jetstream",
      "/archive-keys",
      "POST",
      input,
    );
  }
  revokeArchiveKey(id: string) {
    return this.call<null>(
      "jetstream",
      `/archive-keys/${encodeURIComponent(id)}`,
      "DELETE",
    );
  }
  async jobs(after = "", pds = "", state: JobStateFilter | "" = "") {
    const stateQuery = state ? `&state=${encodeURIComponent(state)}` : "";
    const page = await this.call<{ jobs: Job[]; nextCursor?: string }>("jetstream", `/jobs?limit=50&after=${encodeURIComponent(after)}&pds=${encodeURIComponent(pds)}${stateQuery}`);
    return { ...page, jobs: page.jobs.map(normalizeJob) };
  }
  async repositoryDetails(id: string, after = "", limit = 100) {
    const query = new URLSearchParams({ limit: String(limit) }); if (after) query.set("after", after);
    const page = await this.call<RepositoryDetailsPage>("jetstream", `/jobs/${encodeURIComponent(id)}/repositories?${query}`);
    return { ...page, job: normalizeJob(page.job), repositories: page.repositories.map((repository) => ({ ...repository, failedAt: recordedTimestamp(repository.failedAt) })) };
  }
  async coverage(after = "", pds = "") {
    const page = await this.call<CoveragePage>("jetstream", `/coverage?limit=50&after=${encodeURIComponent(after)}&pds=${encodeURIComponent(pds)}`);
    return { ...page, items: page.items.map(normalizeCoverageDiagnostics) };
  }
  async coverageFor(pds: string[]) {
    const chunks = [] as string[][];
    for (let i = 0; i < pds.length; i += 20) chunks.push(pds.slice(i, i + 20));
    const pages = await Promise.all(
      chunks.map((origins) => {
        const query = new URLSearchParams({
          limit: String(origins.length),
          summary: "1",
        });
        for (const origin of origins) query.append("pds", origin);
        return this.call<CoveragePage>(
          "jetstream",
          `/coverage?${query}`,
          "GET",
          undefined,
          undefined,
          3000,
        );
      }),
    );
    if (pages.length === 0) return { items: [] };
    return { ...pages[0], items: pages.flatMap((page) => page.items.map(normalizeCoverageDiagnostics)) };
  }
  sources(after = "") {
    return this.call<Record<string, unknown>>(
      "relay",
      `/sources?after=${encodeURIComponent(after)}`,
    );
  }
  async apply(
    command: ServiceCommand,
    id: string,
    progress: (value: unknown) => void = () => {},
  ): Promise<unknown> {
    switch (command.kind) {
      case "account_quota":
        return this.applyQuotaRecovery(command, id);
      case "source":
        return this.applySource(command, progress);
      case "collections": {
        const policy = await this.policy();
        if (
          JSON.stringify(policy.collections) ===
          JSON.stringify(command.collections)
        )
          return policy;
        return this.call("jetstream", "/policy", "PUT", {
          expectedRevision: command.expectedRevision,
          collections: command.collections,
        });
      }
      case "job":
        return this.call("jetstream", "/jobs", "POST", {
          pds: command.pds,
          reason: command.reason,
          requestId: id,
          // Only a repository-recovery job carries a DID scope; the schema is
          // strict, so the field must be omitted entirely for other reasons.
          ...(command.reason === "repository_recovery" && command.dids
            ? { dids: command.dids }
            : {}),
        });
      case "job_action": {
        return this.call(
          "jetstream",
          `/jobs/${command.id}/${command.action}`,
          "POST",
          {},
          id,
        );
      }
      case "limit":
        return this.call("relay", "/limits", "PUT", {
          scope: command.scope,
          eventsPerSecond: command.eventsPerSecond,
        });
    }
  }
  private async applyQuotaRecovery(
    command: Extract<Command, { kind: "account_quota" }>,
    id: string,
  ) {
    const relay = await this.call<RelaySourceView>(
      "relay",
      "/source/quota",
      "PUT",
      {
        pds: command.pds,
        expectedLimit: command.expectedLimit,
        accountLimit: command.accountLimit,
      },
    );
    const handoff = relay.Handoff;
    if (handoff) {
      return {
        relay,
        jetstream: {
          pending: true,
          revision: handoff.sourceRevision,
          state: handoff.state,
        },
      };
    }
    if (relay.Validation?.Status === "passed") {
      await this.call("jetstream", "/jobs", "POST", {
        pds: command.pds,
        reason: "quota_recovery",
        requestId: id,
      });
    }
    // Use Jetstream's stored source lifecycle as the authority for legacy
    // requests; quota mutations do not advance Relay's source coordinate.
    return relay;
  }
  private async applySource(
    command: Extract<Command, { kind: "source" }>,
    progress: (value: unknown) => void,
  ) {
    const relay = await this.call<RelaySourceView>("relay", "/source", "PUT", {
      pds: command.pds,
      state: command.state,
    });
    const handoff = relay.Handoff;
    const jetstream = handoff
      ? {
          pending: true,
          revision: handoff.sourceRevision,
          state: handoff.state,
        }
      : { pending: false, enabled: command.state === "enabled" };
    progress({ relay, jetstream });
    return { relay, jetstream };
  }
}

async function controlResponse<T>(
  response: Response,
  service: "relay" | "jetstream",
  path: string,
): Promise<T> {
  if (!response.ok) throw await controlError(response, service, path);
  if (response.status === 204) return null as T;
  return readControlBody<T>(response);
}

async function controlError(
  response: Response,
  service: "relay" | "jetstream",
  path: string,
): Promise<ApiError> {
  const archiveError =
    service === "jetstream" && path.startsWith("/archive-keys")
      ? await remoteArchiveError(response)
      : null;
  const repositoryDetailsError =
    service === "jetstream" && /^\/jobs\/[a-f0-9]{32}\/repositories(?:\?|$)/.test(path)
      ? await remoteRepositoryDetailsError(response)
      : null;
  return new ApiError(
    response.status >= 500 ? 503 : response.status,
    archiveError ?? repositoryDetailsError ?? `${service}_rejected_${response.status}`,
  );
}

export async function readControlBody<T>(response: Response): Promise<T> {
  const reader = response.body!.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > 2_000_000)
        throw new ApiError(502, "service_response_too_large");
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
  }
  return JSON.parse(Buffer.concat(chunks).toString()) as T;
}

interface RelaySourceView {
  Revision: number;
  Validation?: { Status: string };
  Handoff?: { sourceRevision: number; state: string } | null;
}

interface CoveragePage {
  schemaVersion: 1;
  scope: "enabled_sources_current_policy";
  policy: Policy;
  aggregate: { scope: "enabled_sources_current_policy"; policy: Policy; enabledSources: number; state: "unknown" | "incomplete" | "complete" };
  items: (CoverageSource & { diagnostics?: JobDiagnostics; lastFailure?: JobLastFailure; lastProgressAt?: string })[];
  nextCursor?: string;
}

const jobFailureCategories: readonly JobLastFailure["category"][] = [
  "timeout",
  "cancel",
  "body_read",
  "http",
  "transport",
  "unknown",
];
const zeroTimestamp = Date.parse("0001-01-01T00:00:00.000Z");

function recordedTimestamp(value: unknown): string | undefined {
  if (typeof value !== "string" || !value.endsWith("Z")) return undefined;
  const milliseconds = Date.parse(value);
  if (!Number.isFinite(milliseconds) || milliseconds === zeroTimestamp)
    return undefined;
  return value;
}

function parseJobLastFailure(value: unknown): JobLastFailure | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value))
    return undefined;
  const failure = value as Record<string, unknown>;
  const failedAt = recordedTimestamp(failure.failedAt);
  if (
    typeof failure.category !== "string" ||
    !jobFailureCategories.includes(failure.category as JobLastFailure["category"]) ||
    failure.stage !== "listRepos" ||
    !failedAt
  )
    return undefined;
  const httpStatus = failure.httpStatus;
  return {
    category: failure.category as JobLastFailure["category"],
    stage: "listRepos",
    failedAt,
    ...(typeof httpStatus === "number" &&
    Number.isInteger(httpStatus) &&
    httpStatus >= 100 &&
    httpStatus <= 599
      ? { httpStatus }
      : {}),
  };
}

function normalizeJobDiagnostics<T extends {
  lastProgressAt?: string;
  lastFailure?: unknown;
}>(value: T): T {
  const failure = parseJobLastFailure(value.lastFailure);
  return {
    ...value,
    lastProgressAt: recordedTimestamp(value.lastProgressAt),
    ...(failure ? { lastFailure: failure } : { lastFailure: undefined }),
  } as T;
}

// Jetstream serializes an unrecorded creation time as the zero timestamp; the
// administration API omits it instead.
function normalizeJob(job: Job): Job {
  return {
    ...normalizeJobDiagnostics(job),
    createdAt: recordedTimestamp(job.createdAt),
    ...(job.acquisition
      ? { acquisition: normalizeAcquisition(job.acquisition) }
      : {}),
  };
}

function normalizeCoverageDiagnostics<T extends CoverageSource & {
  lastProgressAt?: string;
  lastFailure?: unknown;
}>(value: T): T {
  const normalized = { ...normalizeJobDiagnostics(value) } as T;
  const createdAt = recordedTimestamp(value.createdAt);
  if (createdAt) normalized.createdAt = createdAt;
  else delete normalized.createdAt;
  if (!value.acquisition) return normalized;
  return {
    ...normalized,
    acquisition: normalizeAcquisition(value.acquisition),
  };
}

function normalizeAcquisition(acquisition: Acquisition): Acquisition {
  const { diagnostics } = acquisition;
  return {
    ...acquisition,
    diagnostics: {
      ...diagnostics,
      lastProgressAt: recordedTimestamp(diagnostics.lastProgressAt) ?? null,
      retryAt: recordedTimestamp(diagnostics.retryAt),
      pdsCooldownUntil: recordedTimestamp(diagnostics.pdsCooldownUntil),
    },
  };
}

async function readBoundedRemoteErrorBody(response: Response): Promise<unknown | null> {
  const reader = response.body?.getReader();
  if (!reader) return null;
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > 8192) return null;
      chunks.push(value);
    }
    return JSON.parse(Buffer.concat(chunks).toString()) as unknown;
  } catch {
    return null;
  } finally {
    try {
      await reader.cancel();
    } catch {
      // A failed body read still falls back to the generic upstream error.
    }
  }
}

async function remoteRepositoryDetailsError(
  response: Response,
): Promise<string | null> {
  let expected: string;
  if (response.status === 410) {
    expected = "repository_snapshot_expired";
  } else if (response.status === 413) {
    expected = "repository_snapshot_too_large";
  } else {
    return null;
  }
  const body = await readBoundedRemoteErrorBody(response);
  return typeof body === "object" && body !== null && "error" in body && body.error === expected
    ? expected
    : null;
}

async function remoteArchiveError(response: Response): Promise<string | null> {
  const body = await readBoundedRemoteErrorBody(response);
  if (typeof body !== "object" || body === null || !("error" in body)) return null;
  const code = body.error;
  return typeof code === "string" && [
    "invalid_json",
    "invalid_input",
    "not_found",
    "persistence_error",
  ].includes(code)
    ? code
    : null;
}

export function allowedControlTransport(
  url: URL,
  railwayPrivateNetwork: boolean,
) {
  if (url.protocol === "https:") return true;
  if (url.protocol !== "http:") return false;
  if (["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)) return true;
  return (
    railwayPrivateNetwork &&
    /^[a-z0-9-]+\.railway\.internal$/.test(url.hostname)
  );
}
