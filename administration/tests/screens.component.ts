import { test, expect, vi, afterEach } from "vitest";
import {
  render,
  screen,
  fireEvent,
  cleanup,
  within,
} from "@testing-library/svelte";
import Sources from "../src/Sources.svelte";
import Collections from "../src/Collections.svelte";
import Operations from "../src/Operations.svelte";
import Limits from "../src/Limits.svelte";
import AccountQuota from "../src/AccountQuota.svelte";
import type {
  CoverageSource,
  Job,
  JobDiagnostics,
  JobStateFilter,
} from "../server/contracts.ts";
import type { Source } from "../src/api";

type RepositoryJobOverrides = Partial<
  Omit<Job, "id" | "pds" | "diagnostics">
> & { diagnostics?: Partial<JobDiagnostics> };

function repositoryJob(
  id: string,
  pds: string,
  overrides: RepositoryJobOverrides = {},
): Job {
  const { diagnostics, ...jobOverrides } = overrides;
  return {
    id,
    pds,
    policy: { revision: 2, collections: ["app.bsky.feed.post"] },
    reason: "backfill",
    state: "incomplete",
    completedRepos: 0,
    totalRepos: 2,
    totalReposKnown: true,
    attempts: 1,
    createdAt: "2026-09-09T00:00:00.000Z",
    coverage: "current_state",
    ...jobOverrides,
    diagnostics: {
      execution: "stopped",
      unresolvedRepos: 2,
      retryingRepos: 0,
      maxRepositoryAttempts: 3,
      ...diagnostics,
    },
  };
}

function renderJobs(
  jobs: Job[],
  filters: { pdsFilter?: string; stateFilter?: JobStateFilter | "" } = {},
) {
  return render(Operations, {
    screen: "jobs",
    submit: vi.fn(),
    action: vi.fn(),
    jobs,
    ...filters,
  });
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

type CoverageItemFixture = Omit<CoverageSource, "reason"> & {
  reason?: string | null;
};

function sourceRow(hostname: string, overrides: Partial<Source> = {}): Source {
  return {
    HostID: 1,
    Hostname: hostname,
    NoSSL: false,
    DesiredState: "enabled",
    RuntimeState: "connected",
    Revision: 1,
    RecoveryRequired: false,
    LastDurableCursor: 12,
    Validation: { Status: "passed", Reason: "" },
    AccountQuota: { Count: 0, Limit: 100 },
    ...overrides,
  };
}

function coverageItem(
  matchingJob: boolean,
  overrides: Partial<CoverageItemFixture> = {},
): CoverageItemFixture {
  return {
    pds: "https://outside.example",
    sourceRevision: 1,
    matchingJob,
    acquisition: {
      state: "complete",
      progressScope: "job_inventory",
      counts: {
        initialInventory: 13895,
        scanned: 13895,
        matching: 2,
        noMatch: 13893,
        unresolved: 0,
        attributableRecords: 43,
      },
      diagnostics: { lastProgressAt: null, attempts: 1 },
    },
    history: { state: "unknown" },
    live: { state: "unknown" },
    policy: { revision: 2, collections: ["app.bsky.feed.post"] },
    ...(matchingJob
      ? {
          jobId: "job-1",
          state: "complete",
          completedRepos: 43,
          totalRepos: 13895,
          totalReposKnown: true,
          createdAt: "2026-09-09T00:00:00.000Z",
          lastProgressAt: "2026-09-09T00:00:30.000Z",
          reason: null,
          coverage: "current_state",
          diagnostics: {
            execution: "complete" as const,
            unresolvedRepos: 0,
            retryingRepos: 0,
            maxRepositoryAttempts: 3,
          },
        }
      : {}),
    ...overrides,
  };
}

function sourceCoverageFetcher(source: Source, item: CoverageItemFixture) {
  return vi.fn((url: string) =>
    Promise.resolve(
      url.includes("/coverage")
        ? {
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                schemaVersion: 1,
                scope: "enabled_sources_current_policy",
                policy: { revision: 2, collections: ["app.bsky.feed.post"] },
                aggregate: {
                  scope: "enabled_sources_current_policy",
                  policy: {
                    revision: 2,
                    collections: ["app.bsky.feed.post"],
                  },
                  enabledSources: 1,
                  state: "complete",
                },
                items: [item],
              }),
          }
        : { ok: true, status: 200, json: () => Promise.resolve(source) },
    ),
  );
}

async function loadSourceDetail(source: Source, item: CoverageItemFixture) {
  const fetcher = sourceCoverageFetcher(source, item);
  vi.stubGlobal("fetch", fetcher);
  render(Sources, { rows: [], submit: vi.fn() });
  await fireEvent.input(screen.getByLabelText("Filter to PDS"), {
    target: { value: `https://${source.Hostname}` },
  });
  await fireEvent.click(screen.getByRole("button", { name: "Filter" }));
  expect((await screen.findAllByText("connected")).length).toBeGreaterThan(0);
  expect(
    (await screen.findAllByText((13895).toLocaleString())).length,
  ).toBeGreaterThan(0);
  return fetcher;
}
afterEach(cleanup);
test.each([
  ["pending", ["Cancel job"]],
  ["running", ["Cancel job"]],
  ["incomplete", ["Retry job"]],
  ["failed", ["Retry job"]],
  ["canceled", ["Retry job"]],
  ["complete", []],
])("%s jobs offer only the applicable job action", (state, expected) => {
  renderJobs([repositoryJob("job", "https://pds.example", { state })]);
  const actions = screen
    .getAllByRole("button")
    .map((button) => button.textContent?.trim())
    .filter((name) => name === "Cancel job" || name === "Retry job");
  expect(actions).toEqual(expected);
});
test("legacy jobs without saved inventory cannot open repository details", () => {
  renderJobs([
    repositoryJob("legacy-job", "https://legacy.example", {
      diagnostics: { unresolvedRepos: undefined },
    }),
  ]);
  const button = screen.getByRole("button", {
    name: "Repository list unavailable",
  }) as HTMLButtonElement;
  expect(button.disabled).toBe(true);
});
test("quota drafts survive observations and reject stale or invalid changes", async () => {
  const source = {
    HostID: 1,
    Hostname: "quota.example",
    NoSSL: false,
    DesiredState: "enabled",
    RuntimeState: "connected",
    Revision: 1,
    RecoveryRequired: true,
    LastDurableCursor: 12,
    Validation: { Status: "passed", Reason: "" },
    AccountQuota: { Count: 10, Limit: 100 },
  };
  const submit = vi.fn().mockResolvedValue(undefined);
  const view = render(AccountQuota, { source, submit });
  const input = screen.getByLabelText("Account limit") as HTMLInputElement;
  await fireEvent.input(input, { target: { value: "-1" } });
  await fireEvent.submit(input.form!);
  expect(submit).not.toHaveBeenCalled();
  expect(document.activeElement).toBe(input);
  await fireEvent.input(input, { target: { value: "250" } });
  await view.rerender({
    source: { ...source, AccountQuota: { Count: 11, Limit: 100 } },
  });
  expect(input.value).toBe("250");
  await fireEvent.submit(input.form!);
  expect(submit).toHaveBeenCalledWith({
    kind: "account_quota",
    pds: "https://quota.example",
    expectedLimit: 100,
    accountLimit: 250,
  });
  await view.rerender({
    source: { ...source, AccountQuota: { Count: 11, Limit: 250 } },
  });
  expect(
    screen.queryByRole("button", { name: "Use current limit" }),
  ).toBeNull();
  await fireEvent.input(input, { target: { value: "300" } });
  await fireEvent.submit(input.form!);
  expect(submit).toHaveBeenLastCalledWith({
    kind: "account_quota",
    pds: "https://quota.example",
    expectedLimit: 250,
    accountLimit: 300,
  });
  submit.mockClear();
  await view.rerender({
    source: { ...source, AccountQuota: { Count: 11, Limit: 150 } },
  });
  expect(input.value).toBe("300");
  await fireEvent.submit(input.form!);
  expect(submit).not.toHaveBeenCalled();
  await fireEvent.click(
    screen.getByRole("button", { name: "Use current limit" }),
  );
  expect(input.value).toBe("150");
});
test("source form submits a backend command without inventing an applied state", async () => {
  const submit = vi.fn().mockResolvedValue(undefined);
  render(Sources, { rows: [], submit });
  await fireEvent.input(screen.getByLabelText("PDS origin"), {
    target: { value: "pds.example" },
  });
  await fireEvent.click(screen.getByRole("button", { name: "Add source" }));
  expect(submit).toHaveBeenCalledWith({
    kind: "source",
    pds: "pds.example",
    state: "enabled",
  });
  expect(screen.queryByText("applied")).toBeNull();
});
test("collection drafts support removal and an explicit empty policy", async () => {
  const submit = vi.fn().mockResolvedValue(undefined);
  render(Collections, {
    policy: { revision: 4, collections: ["app.bsky.feed.post"] },
    submit,
  });
  await fireEvent.click(
    screen.getByRole("button", { name: "Remove app.bsky.feed.post" }),
  );
  await fireEvent.click(
    screen.getByRole("button", { name: "Request policy change" }),
  );
  expect(submit).toHaveBeenCalledWith({
    kind: "collections",
    expectedRevision: 4,
    collections: [],
  });
});
test("collection drafts reject invalid and duplicate NSIDs", async () => {
  render(Collections, {
    policy: { revision: 4, collections: ["app.bsky.feed.post"] },
    submit: vi.fn(),
  });
  const input = screen.getByLabelText("Collection NSID");
  await fireEvent.input(input, { target: { value: "not an nsid" } });
  await fireEvent.click(screen.getByRole("button", { name: "Add collection" }));
  expect(screen.getByRole("alert").textContent).toContain(
    "Enter a valid exact collection NSID.",
  );
  await fireEvent.input(input, { target: { value: "app.bsky.feed.like" } });
  await fireEvent.click(screen.getByRole("button", { name: "Add collection" }));
  expect(screen.getByText("app.bsky.feed.like")).toBeTruthy();
  await fireEvent.input(input, { target: { value: "app.bsky.feed.like" } });
  await fireEvent.click(screen.getByRole("button", { name: "Add collection" }));
  expect(screen.getByRole("alert").textContent).toContain(
    "already in this policy",
  );
});
test("collection suggestions use the pinned seed without restricting exact NSIDs", async () => {
  render(Collections, {
    policy: { revision: 4, collections: [] },
    submit: vi.fn(),
  });
  const input = screen.getByLabelText("Collection NSID") as HTMLInputElement;
  expect(input.getAttribute("list")).toBe("collection-suggestions");
  expect(
    document.querySelector('option[value="org.hypercerts.claim.activity"]'),
  ).toBeTruthy();
  await fireEvent.input(input, { target: { value: "app.bsky.feed.post" } });
  await fireEvent.click(screen.getByRole("button", { name: "Add collection" }));
  expect(screen.getByText("app.bsky.feed.post")).toBeTruthy();
});
test("collection acknowledgement adopts canonical collections at the new revision", async () => {
  const submit = vi.fn().mockResolvedValue(undefined);
  const view = render(Collections, {
    policy: { revision: 4, collections: ["app.bsky.feed.post"] },
    submit,
  });
  await fireEvent.input(screen.getByLabelText("Collection NSID"), {
    target: { value: "app.bsky.feed.like" },
  });
  await fireEvent.click(screen.getByRole("button", { name: "Add collection" }));
  await fireEvent.click(
    screen.getByRole("button", { name: "Request policy change" }),
  );
  expect(submit).toHaveBeenCalledWith({
    kind: "collections",
    expectedRevision: 4,
    collections: ["app.bsky.feed.post", "app.bsky.feed.like"],
  });
  await view.rerender({
    policy: {
      revision: 5,
      collections: ["app.bsky.feed.like", "app.bsky.feed.post"],
    },
  });
  expect(screen.queryByRole("status")).toBeNull();
  await fireEvent.click(
    screen.getByRole("button", { name: "Request policy change" }),
  );
  expect(submit).toHaveBeenLastCalledWith({
    kind: "collections",
    expectedRevision: 5,
    collections: ["app.bsky.feed.like", "app.bsky.feed.post"],
  });
});
test("collection drafts survive polling and require reset after a stale revision", async () => {
  const submit = vi.fn().mockResolvedValue(undefined);
  const policy = { revision: 4, collections: ["app.bsky.feed.post"] };
  const view = render(Collections, { policy, submit });
  await fireEvent.input(screen.getByLabelText("Collection NSID"), {
    target: { value: "app.bsky.feed.like" },
  });
  await fireEvent.click(screen.getByRole("button", { name: "Add collection" }));
  await view.rerender({
    policy: { revision: 4, collections: ["app.bsky.feed.repost"] },
  });
  expect(screen.getByText("app.bsky.feed.like")).toBeTruthy();
  await view.rerender({
    policy: { revision: 5, collections: ["app.bsky.feed.repost"] },
  });
  expect(screen.getByRole("status").textContent).toContain(
    "draft is preserved",
  );
  await fireEvent.click(
    screen.getByRole("button", { name: "Request policy change" }),
  );
  expect(submit).not.toHaveBeenCalled();
  await fireEvent.click(
    screen.getByRole("button", { name: "Use current policy" }),
  );
  expect(screen.getByText("app.bsky.feed.repost")).toBeTruthy();
  await fireEvent.click(
    screen.getByRole("button", { name: "Request policy change" }),
  );
  expect(submit).toHaveBeenCalledWith({
    kind: "collections",
    expectedRevision: 5,
    collections: ["app.bsky.feed.repost"],
  });
});
test("audit log combines requested changes and handle-first actor display", () => {
  render(Operations, {
    screen: "audit",
    submit: vi.fn(),
    action: vi.fn(),
    changes: [
      {
        id: "00000000-0000-4000-8000-000000000000",
        actor: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
        actorHandle: "operator.example",
        command: { kind: "limit", scope: "global", eventsPerSecond: 10 },
        state: "requested",
        createdAt: "2026-09-09T00:00:00.000Z",
        updatedAt: "2026-09-09T00:00:00.000Z",
        result: null,
        error: null,
      },
    ],
    hasMoreChanges: true,
    hasMoreAudit: true,
    audit: [
      {
        seq: 1,
        actor: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
        actorHandle: "operator.example",
        action: "requested",
        time: "2026-09-09T00:00:00.000Z",
        operation: "00000000-0000-4000-8000-000000000000",
        detail: {},
      },
    ],
  });
  expect(screen.getByText("Audit Log")).toBeTruthy();
  expect(screen.getByText("Requested changes")).toBeTruthy();
  expect(screen.getByText("Audit history")).toBeTruthy();
  const handles = screen.getAllByText("@operator.example");
  expect(handles[0].getAttribute("title")).toBe(
    "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
  );
  expect(
    screen.getAllByRole("button", { name: "Copy DID for @operator.example" })
      .length,
  ).toBe(2);
  expect(
    screen.getByRole("button", { name: "Load more requested changes" }),
  ).toBeTruthy();
  expect(
    screen.getByRole("button", { name: "Load more audit history" }),
  ).toBeTruthy();
});

test("rate limits show current globals and PDS typeahead suggestions", async () => {
  render(Limits, {
    submit: vi.fn(),
    globalLimits: [
      {
        scope: "global",
        eventsPerSecond: 100,
        waitingConnections: 2,
        unit: "events_per_second",
        recovery: "none",
      },
    ],
    sources: [
      {
        HostID: 1,
        Hostname: "pds.example",
        NoSSL: false,
        DesiredState: "enabled",
        RuntimeState: "connected",
        Revision: 1,
        RecoveryRequired: false,
        LastDurableCursor: 1,
        Validation: { Status: "passed", Reason: "" },
        AccountQuota: { Count: 0, Limit: 100 },
      },
    ],
    rows: [
      {
        scope: "global",
        eventsPerSecond: 100,
        waitingConnections: 2,
        unit: "events_per_second",
        recovery: "none",
      },
      {
        scope: "https://pds.example",
        eventsPerSecond: 10,
        waitingConnections: 0,
        unit: "events_per_second",
        recovery: "quota recovery required",
      },
    ],
  });
  expect(screen.getByText("Current global rate limits")).toBeTruthy();
  expect(screen.getAllByText(/100 events\/second/).length).toBeGreaterThan(0);
  expect(screen.getByText("Rate Limit policies")).toBeTruthy();
  await fireEvent.change(screen.getByLabelText("Scope"), {
    target: { value: "pds" },
  });
  expect(
    document.querySelector('option[value="https://pds.example"]'),
  ).toBeTruthy();
});

test("jobs explain recovery types and use operator-facing progress labels", async () => {
  render(Operations, {
    screen: "jobs",
    submit: vi.fn(),
    action: vi.fn(),
    jobs: [
      {
        id: "abc",
        pds: "https://pds.example",
        policy: { revision: 2, collections: ["app.bsky.feed.post"] },
        reason: "quota_recovery",
        state: "running",
        completedRepos: 3,
        totalRepos: 10,
        totalReposKnown: true,
        attempts: 1,
        createdAt: "2026-09-09T00:00:00.000Z",
        lastProgressAt: "2026-09-09T00:00:30.000Z",
        lastFailure: {
          category: "http",
          httpStatus: 503,
          stage: "listRepos",
          failedAt: "2026-09-09T00:01:00.000Z",
        },
        coverage: "partial",
        acquisition: {
          state: "running",
          progressScope: "job_inventory",
          counts: {
            initialInventory: 10,
            scanned: 3,
            matching: 1,
            noMatch: 2,
            unresolved: 7,
            attributableRecords: 1,
          },
          diagnostics: { lastProgressAt: null, attempts: 1 },
        },
        diagnostics: {
          execution: "running",
          unresolvedRepos: 7,
          retryingRepos: 1,
          maxRepositoryAttempts: 3,
        },
      },
    ],
  });
  expect(screen.getByText(/Selected-collection backfill fills/)).toBeTruthy();
  expect(screen.getByText("PDS / job id / Latest run")).toBeTruthy();
  expect(screen.getByText("Backfill target")).toBeTruthy();
  expect(screen.queryByText("Collections")).toBeNull();
  expect(screen.getByText("app.bsky.feed.post")).toBeTruthy();
  expect(screen.getAllByText("Purpose")).toHaveLength(1);
  expect(screen.getAllByText("Quota recovery")).toHaveLength(2);
  expect(screen.getByText("Backfill summary")).toBeTruthy();
  expect(screen.getByText("Status")).toBeTruthy();
  expect(screen.getByText("3 of 10 repositories processed")).toBeTruthy();
  expect(screen.queryByText("Progress scope: job inventory")).toBeNull();
  expect(screen.queryByText(/Revision/)).toBeNull();
  const latestRun = screen
    .getByText("abc")
    .closest("tr")!
    .querySelector("time");
  expect(latestRun?.getAttribute("datetime")).toBe(
    "2026-09-09T00:01:00.000Z",
  );
  expect(latestRun?.textContent).toBe(
    new Date("2026-09-09T00:01:00.000Z").toLocaleString(),
  );
  await fireEvent.click(
    screen.getByRole("button", { name: "Details for https://pds.example" }),
  );
  expect(screen.getByText("Progress scope: job inventory")).toBeTruthy();
  expect(screen.getAllByText("Job runs")).toHaveLength(1);
  expect(
    screen.getByText("Job runs").nextElementSibling?.textContent?.trim(),
  ).toMatch(/^1(?!\d)/);
  expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
  expect(
    within(screen.getByText("Repositories scanned").closest("div")!).getByText(
      "3",
    ),
  ).toBeTruthy();
  expect(
    screen.getByText("Could not list repositories: the PDS returned HTTP 503."),
  ).toBeTruthy();
  expect(
    screen.getByText(
      `Failed at ${new Date("2026-09-09T00:01:00.000Z").toLocaleString()} · stage listRepos`,
    ),
  ).toBeTruthy();
});

test("jobs render in exactly the order Jetstream returns", () => {
  // Middle, highest, lowest by ID, PDS and creation time: no ascending or
  // descending sort on any of those keys produces this order.
  renderJobs([
    repositoryJob("m-job", "https://m.example", {
      createdAt: "2026-09-10T00:00:00.000Z",
    }),
    repositoryJob("z-job", "https://z.example", {
      createdAt: "2026-09-11T00:00:00.000Z",
    }),
    repositoryJob("a-job", "https://a.example", {
      createdAt: "2026-09-09T00:00:00.000Z",
    }),
  ]);
  expect(screen.getByText(/Latest runs first/)).toBeTruthy();
  expect(screen.getAllByText(/ascending job ID breaks ties/)).toHaveLength(2);
  expect(document.body.textContent).not.toContain("creation time breaks ties");
  const rows = within(
    screen.getByRole("table", { name: "Backfill jobs ordered by latest run" }),
  )
    .getAllByRole("row")
    .slice(1);
  expect(
    rows.map((row) => row.querySelector(".job-id")?.textContent?.trim()),
  ).toEqual(["m-job", "z-job", "a-job"]);
});

test("job rows show the latest run or say it is not recorded", () => {
  const createdAt = "2026-09-10T12:34:56.000Z";
  const progressAt = "2026-09-10T13:00:00.000Z";
  renderJobs([
    repositoryJob("recorded-job", "https://recorded.example", {
      createdAt,
      lastProgressAt: progressAt,
    }),
    repositoryJob("fallback-job", "https://fallback.example", { createdAt }),
    repositoryJob("unrecorded-job", "https://unrecorded.example", {
      createdAt: undefined,
    }),
  ]);
  const rows = within(
    screen.getByRole("table", { name: "Backfill jobs ordered by latest run" }),
  )
    .getAllByRole("row")
    .slice(1);
  const recorded = rows[0].querySelector("time");
  expect(recorded?.getAttribute("datetime")).toBe(progressAt);
  expect(recorded?.textContent).toBe(new Date(progressAt).toLocaleString());
  expect(rows[0].querySelector(".job-id")?.textContent?.trim()).toBe(
    "recorded-job",
  );
  const fallback = rows[1].querySelector("time");
  expect(fallback?.getAttribute("datetime")).toBe(createdAt);
  expect(fallback?.textContent).toBe(new Date(createdAt).toLocaleString());
  expect(rows[2].querySelector("time")).toBeNull();
  expect(rows[2].querySelector(".row-meta")?.textContent).toContain(
    "Not recorded",
  );
});

test("latest run uses the newer of progress and failure", () => {
  renderJobs([
    repositoryJob("failure-newer", "https://failure.example", {
      createdAt: "2026-09-08T00:00:00.000Z",
      lastProgressAt: "2026-09-09T00:00:00.000Z",
      lastFailure: {
        category: "http",
        httpStatus: 503,
        stage: "listRepos",
        failedAt: "2026-09-10T00:00:00.000Z",
      },
    }),
    repositoryJob("progress-newer", "https://progress.example", {
      createdAt: "2026-09-11T00:00:00.000Z",
      lastProgressAt: "2026-09-12T00:00:00.000Z",
      lastFailure: {
        category: "http",
        httpStatus: 503,
        stage: "listRepos",
        failedAt: "2026-09-09T00:00:00.000Z",
      },
    }),
  ]);
  const rows = within(
    screen.getByRole("table", { name: "Backfill jobs ordered by latest run" }),
  )
    .getAllByRole("row")
    .slice(1);
  expect(rows[0].querySelector("time")?.getAttribute("datetime")).toBe(
    "2026-09-10T00:00:00.000Z",
  );
  expect(rows[1].querySelector("time")?.getAttribute("datetime")).toBe(
    "2026-09-12T00:00:00.000Z",
  );
});

test("job targets collapse multiple collections, inline one, and name an empty policy", () => {
  renderJobs([
    repositoryJob("many-job", "https://many.example", {
      policy: {
        revision: 2,
        collections: [
          "app.bsky.feed.post",
          "app.bsky.feed.like",
          "app.bsky.feed.repost",
        ],
      },
    }),
    repositoryJob("one-job", "https://one.example", {
      policy: { revision: 2, collections: ["app.bsky.feed.post"] },
    }),
    repositoryJob("empty-job", "https://empty.example", {
      policy: { revision: 2, collections: [] },
    }),
  ]);
  const manyRow = screen.getByText("many-job").closest("tr")!;
  const disclosure = within(manyRow).getByText("3 collections").closest("details");
  expect(disclosure).toBeTruthy();
  expect(disclosure?.hasAttribute("open")).toBe(false);
  expect(
    Array.from(disclosure?.querySelectorAll(".collection-list li") ?? []).map(
      (item) => item.textContent?.trim(),
    ),
  ).toEqual([
    "app.bsky.feed.post",
    "app.bsky.feed.like",
    "app.bsky.feed.repost",
  ]);
  const oneRow = screen.getByText("one-job").closest("tr")!;
  expect(within(oneRow).getByText("app.bsky.feed.post")).toBeTruthy();
  expect(oneRow.querySelector("details.collections")).toBeNull();
  const emptyRow = screen.getByText("empty-job").closest("tr")!;
  expect(within(emptyRow).getByText("No collections")).toBeTruthy();
  expect(emptyRow.querySelector("details.collections")).toBeNull();
});

test("status links select one job status and keep the PDS filter", () => {
  renderJobs([repositoryJob("job", "https://pds.example")]);
  const allStatuses = within(
    screen.getByRole("navigation", { name: "Filter jobs by status" }),
  ).getAllByRole("link");
  expect(allStatuses.map((link) => link.textContent)).toEqual([
    "All",
    "Active",
    "Pending",
    "Running",
    "Incomplete",
    "Failed",
    "Canceled",
    "Complete",
  ]);
  expect(allStatuses[0].getAttribute("aria-current")).toBe("true");
  expect(allStatuses[0].getAttribute("href")).toBe("/jobs");
  expect(
    allStatuses.filter((link) => link.hasAttribute("aria-current")),
  ).toHaveLength(1);
  cleanup();

  renderJobs([repositoryJob("job", "https://pds.example")], {
    pdsFilter: "https://pds.example",
    stateFilter: "running",
  });
  const nav = screen.getByRole("navigation", {
    name: "Filter jobs by status",
  });
  const current = within(nav)
    .getAllByRole("link")
    .filter((link) => link.hasAttribute("aria-current"));
  expect(current.map((link) => link.textContent)).toEqual(["Running"]);
  expect(
    within(nav).getByRole("link", { name: "Canceled" }).getAttribute("href"),
  ).toBe("/jobs?state=canceled&pds=https%3A%2F%2Fpds.example");
  expect(
    within(nav).getByRole("link", { name: "All" }).getAttribute("href"),
  ).toBe("/jobs?pds=https%3A%2F%2Fpds.example");
});

test("an empty filtered job page names the status and links back to all statuses", () => {
  renderJobs([], { stateFilter: "canceled" });
  expect(screen.getByText(/No canceled jobs on this page\./)).toBeTruthy();
  expect(
    screen
      .getByRole("link", { name: "Show all statuses" })
      .getAttribute("href"),
  ).toBe("/jobs");
  cleanup();
  renderJobs([]);
  expect(
    screen.getByText(
      "No jobs on this page. Submit a backfill for an enabled source.",
    ),
  ).toBeTruthy();
});

test.each([
  [
    "http",
    429,
    "Could not list repositories — The PDS returned HTTP 429 (rate limited).",
  ],
  [
    "transport",
    undefined,
    "Could not list repositories — Transport failure during the listRepos request.",
  ],
  [
    "timeout",
    undefined,
    "Could not list repositories — The listRepos request timed out.",
  ],
  [
    "cancel",
    undefined,
    "Could not list repositories — The listRepos request was canceled.",
  ],
  [
    "body_read",
    undefined,
    "Could not list repositories — The listRepos response could not be read.",
  ],
  [
    "unknown",
    undefined,
    "Could not list repositories — An unknown error occurred during the listRepos request.",
  ],
] as const)(
  "job listing failure explains %s without guessing a different cause",
  (category, httpStatus, message) => {
    renderJobs([
      repositoryJob("listing-failed", "https://pds.example", {
        lastFailure: {
          category,
          httpStatus,
          stage: "listRepos",
          failedAt: "2026-09-09T00:01:00.000Z",
        },
      }),
    ]);
    expect(screen.getByText(message)).toBeTruthy();
  },
);

test("job execution diagnostics stay distinct from durable state and lazy details page safe retry data", async () => {
  const currentJob = repositoryJob("pending-job", "https://waiting.example", {
    completedRepos: 1,
    totalRepos: 3,
    attempts: 4,
  });
  const pages = [
    Response.json({
      job: currentJob,
      repositories: [
        {
          did: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
          listedRevision: "3l3qo2vutsw2b",
          state: "retry_wait",
          attempts: 2,
          failure: {
            category: "http",
            httpStatus: 429,
            stage: "getRepo/request",
            code: "rate_limited",
          },
          failedAt: "2026-09-09T00:00:30.000Z",
          retryAt: "2026-09-09T00:00:01.000Z",
        },
      ],
      nextCursor: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
    }),
    Response.json({
      job: currentJob,
      repositories: [
        {
          did: "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb",
          listedRevision: "3l3qo2vutsw2c",
          state: "unresolved",
          attempts: 1,
          failure: { category: "timeout", stage: "getRepo/request" },
        },
      ],
    }),
  ];
  const appendRequest = deferred<Response>();
  const fetcher = vi
    .fn()
    .mockImplementationOnce(() => Promise.resolve(pages.shift()))
    .mockImplementationOnce(() => appendRequest.promise);
  vi.stubGlobal("fetch", fetcher);
  try {
    const submit = vi.fn().mockResolvedValue(undefined);
    const view = render(Operations, {
      screen: "jobs",
      submit,
      action: vi.fn(),
      jobs: [
        {
          id: "pending-job",
          pds: "https://waiting.example",
          policy: { revision: 2, collections: ["app.bsky.feed.post"] },
          reason: "backfill",
          state: "pending",
          completedRepos: 1,
          totalRepos: 3,
          totalReposKnown: true,
          attempts: 4,
          createdAt: "2026-09-09T00:00:00.000Z",
          coverage: "current_state",
          diagnostics: {
            execution: "waiting",
            reason: "repository_retry",
            retryAt: "2026-09-09T00:00:01.000Z",
            unresolvedRepos: 2,
            retryingRepos: 1,
            maxRepositoryAttempts: 3,
          },
        },
        {
          id: "running-job",
          pds: "https://running.example",
          policy: { revision: 2, collections: [] },
          reason: "backfill",
          state: "running",
          completedRepos: 0,
          totalRepos: 1,
          totalReposKnown: true,
          attempts: 1,
          createdAt: "2026-09-09T00:00:00.000Z",
          coverage: "current_state",
          diagnostics: {
            execution: "running",
            unresolvedRepos: 1,
            retryingRepos: 1,
            maxRepositoryAttempts: 3,
          },
        },
        {
          id: "stopped-job",
          pds: "https://stopped.example",
          policy: { revision: 2, collections: [] },
          reason: "backfill",
          state: "canceled",
          completedRepos: 0,
          totalRepos: 1,
          totalReposKnown: true,
          attempts: 1,
          createdAt: "2026-09-09T00:00:00.000Z",
          coverage: "current_state",
          diagnostics: {
            execution: "stopped",
            unresolvedRepos: 1,
            retryingRepos: 0,
            maxRepositoryAttempts: 3,
          },
        },
        {
          id: "unknown-job",
          pds: "https://unknown.example",
          policy: { revision: 2, collections: [] },
          reason: "backfill",
          state: "incomplete",
          completedRepos: 12,
          totalRepos: 0,
          totalReposKnown: false,
          attempts: 1,
          createdAt: "2026-09-09T00:00:00.000Z",
          coverage: "current_state",
          diagnostics: {
            execution: "stopped",
            maxRepositoryAttempts: 3,
          },
        },
        {
          id: "complete-job",
          pds: "https://complete.example",
          lastProgressAt: "2026-09-09T00:00:30.000Z",
          policy: { revision: 2, collections: [] },
          reason: "backfill",
          state: "complete",
          completedRepos: 3,
          totalRepos: 3,
          totalReposKnown: true,
          attempts: 1,
          createdAt: "2026-09-09T00:00:00.000Z",
          coverage: "current_state",
          diagnostics: {
            execution: "complete",
            unresolvedRepos: 0,
            maxRepositoryAttempts: 3,
          },
        },
      ],
    });
    const pendingRow = screen.getByText("pending-job").closest("tr");
    const runningRow = screen.getByText("running-job").closest("tr");
    const stoppedRow = screen.getByText("stopped-job").closest("tr");
    expect(pendingRow).toBeTruthy();
    expect(runningRow).toBeTruthy();
    expect(stoppedRow).toBeTruthy();
    expect(
      within(pendingRow!).getByText(/Waiting for repository retry/),
    ).toBeTruthy();
    expect(
      within(runningRow!).getByText("Processing repositories."),
    ).toBeTruthy();
    expect(within(stoppedRow!).getByText("Canceled.")).toBeTruthy();
    const completeRow = screen.getByText("complete-job").closest("tr");
    expect(
      within(completeRow!).queryByRole("button", { name: "Retry job" }),
    ).toBeNull();
    expect(within(completeRow!).getByText(/Latest run/)).toBeTruthy();
    expect(
      within(completeRow!).getByText(
        new Date("2026-09-09T00:00:30.000Z").toLocaleString(),
      ),
    ).toBeTruthy();
    expect(
      within(completeRow!).queryByText(/Repository listing fail/),
    ).toBeNull();
    // A finished, single-run job omits redundant execution diagnostics.
    for (const noise of [
      /historical coverage/,
      /job runs/i,
      /attempts per repository/,
      /unresolved$/,
    ]) {
      expect(within(completeRow!).queryByText(noise)).toBeNull();
    }
    expect(
      within(completeRow!).getByText("3 of 3 repositories processed"),
    ).toBeTruthy();
    expect(
      within(stoppedRow!).getByText("1 repositories unresolved"),
    ).toBeTruthy();
    expect(
      within(stoppedRow!).queryByText(/Up to 3 attempts per repository/),
    ).toBeNull();
    expect(
      within(stoppedRow!).getByRole("button", { name: "Retry job" }),
    ).toBeTruthy();
    expect(
      screen.getByRole("button", { name: "Repository list unavailable" }),
    ).toBeTruthy();
    expect(screen.queryByText("12 repositories processed")).toBeNull();
    expect(
      within(pendingRow!).queryByText(/Up to 3 attempts per repository/),
    ).toBeNull();
    await fireEvent.click(
      screen.getByRole("button", { name: "Details for https://stopped.example" }),
    );
    expect(screen.getByText(/Up to 3 attempts per repository/)).toBeTruthy();
    expect(screen.getByText("Job runs")).toBeTruthy();
    expect(document.body.textContent).toContain(
      "Diagnostics describe current execution, not historical completeness",
    );
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );
    expect(
      await screen.findByText("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"),
    ).toBeTruthy();
    expect(within(pendingRow!).getByText("incomplete")).toBeTruthy();
    expect(screen.getByText(/Work is stopped/)).toBeTruthy();
    expect(screen.getByText(/HTTP 429.*getRepo\/request/)).toBeTruthy();
    expect(screen.getByText(/rate limited/)).toBeTruthy();
    expect(
      screen.getByText(
        `Last failure: ${new Date("2026-09-09T00:00:30.000Z").toLocaleString()}`,
      ),
    ).toBeTruthy();
    const loadMore = screen.getByRole("button", {
      name: "Load more repositories",
    });
    loadMore.focus();
    await fireEvent.click(loadMore);
    expect(screen.getByText("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Load more repositories" })).toBe(
      loadMore,
    );
    expect(loadMore.hasAttribute("disabled")).toBe(true);
    expect(document.activeElement).toBe(loadMore);
    expect(screen.getByRole("status").textContent).toContain(
      "Loading more repositories",
    );
    appendRequest.resolve(pages.shift()!);
    expect(
      await screen.findByText("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"),
    ).toBeTruthy();
    expect(screen.getByText("Last failure: Not recorded")).toBeTruthy();
    expect(fetcher).toHaveBeenCalledTimes(2);
    expect(fetcher.mock.calls[0][0]).toBe(
      "/api/v1/jobs/pending-job/repositories?limit=50",
    );
    expect(fetcher.mock.calls[1][0]).toContain("after=did%3Aplc%3Aaaaaaaaa");

    await fireEvent.click(
      within(pendingRow!).getByRole("button", { name: "Retry job" }),
    );
    expect(submit).toHaveBeenCalledWith({
      kind: "job_action",
      id: "pending-job",
      action: "retry",
    });
    await view.rerender({
      jobs: [
        {
          ...currentJob,
          state: "running",
          attempts: 5,
          diagnostics: {
            execution: "running",
            unresolvedRepos: 2,
            retryingRepos: 1,
            maxRepositoryAttempts: 3,
          },
        },
      ],
    });
    const refreshedRow = screen.getByText("pending-job").closest("tr");
    expect(refreshedRow).toBeTruthy();
    expect(within(refreshedRow!).getByText("running")).toBeTruthy();
    expect(screen.queryByText("Work is stopped")).toBeNull();
    await fireEvent.click(
      within(refreshedRow!).getByRole("button", {
        name: "Details for https://waiting.example",
      }),
    );
    const refreshedDetails = screen.getByRole("region", {
      name: "Backfill summary details for https://waiting.example",
    });
    expect(
      within(refreshedDetails).getByText("Execution").nextElementSibling
        ?.textContent,
    ).toBe("running");
    expect(within(refreshedDetails).queryByText("stopped")).toBeNull();
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});

test("job status reason marks processing only once inventory is known", () => {
  renderJobs([
    repositoryJob("listing-job", "https://listing.example", {
      state: "running",
      completedRepos: 0,
      totalRepos: 0,
      totalReposKnown: false,
      diagnostics: { execution: "running" },
    }),
    repositoryJob("processing-job", "https://processing.example", {
      state: "running",
      completedRepos: 2,
      totalRepos: 4,
      diagnostics: {
        execution: "running",
        retryAt: "2026-09-09T00:00:01.000Z",
      },
    }),
    repositoryJob("queued-job", "https://queued.example", {
      state: "pending",
      diagnostics: {
        execution: "queued",
        retryAt: "2026-09-09T00:00:01.000Z",
      },
    }),
    repositoryJob("waiting-job", "https://waiting.example", {
      state: "pending",
      diagnostics: {
        execution: "waiting",
        reason: "repository_retry",
        retryAt: "2026-09-09T00:00:01.000Z",
      },
    }),
    repositoryJob("cooldown-job", "https://cooldown.example", {
      state: "running",
      diagnostics: {
        execution: "running",
        pdsCooldownUntil: "2026-09-09T00:00:01.000Z",
      },
    }),
  ]);
  const row = (id: string) => screen.getByText(id).closest("tr")!;
  expect(
    within(row("listing-job")).getByText(
      "Listing repositories from the PDS.",
    ),
  ).toBeTruthy();
  expect(
    within(row("processing-job")).getByText("Processing repositories."),
  ).toBeTruthy();
  expect(
    within(row("processing-job")).queryByText(/Waiting for repository retry/),
  ).toBeNull();
  expect(within(row("queued-job")).getByText("Queued.")).toBeTruthy();
  expect(
    within(row("waiting-job")).getByText(/Waiting for repository retry/),
  ).toBeTruthy();
  expect(
    within(row("cooldown-job")).getByText(/Paused — PDS cooldown/),
  ).toBeTruthy();
});

test("expired repository snapshot resets accumulated rows and offers a first-page restart", async () => {
  const job = repositoryJob("expired-job", "https://expired.example");
  const pages = [
    Response.json({
      job,
      repositories: [
        {
          did: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
          listedRevision: "3l3qo2vutsw2b",
          state: "ready",
          attempts: 0,
        },
      ],
      nextCursor: "opaque-first-cursor",
    }),
    Response.json({ error: "repository_snapshot_expired" }, { status: 410 }),
    Response.json({
      job: {
        ...job,
        state: "running",
        diagnostics: {
          execution: "running",
          unresolvedRepos: 2,
          retryingRepos: 0,
          maxRepositoryAttempts: 3,
        },
      },
      repositories: [
        {
          did: "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb",
          listedRevision: "3l3qo2vutsw2c",
          state: "ready",
          attempts: 0,
        },
      ],
    }),
  ];
  const fetcher = vi
    .fn()
    .mockImplementation(() => Promise.resolve(pages.shift()));
  vi.stubGlobal("fetch", fetcher);
  try {
    renderJobs([job]);
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );
    expect(
      await screen.findByText("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"),
    ).toBeTruthy();
    await fireEvent.click(
      screen.getByRole("button", { name: "Load more repositories" }),
    );
    const expiredMessage = await screen.findByRole("alert");
    expect(expiredMessage.textContent).toContain(
      "Repository snapshot expired. Restart from the first page.",
    );
    expect(screen.queryByText("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa")).toBeNull();
    await fireEvent.click(
      screen.getByRole("button", { name: "Restart repository details" }),
    );
    expect(
      await screen.findByText("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"),
    ).toBeTruthy();
    const row = screen.getByText("expired-job").closest("tr");
    expect(row).toBeTruthy();
    expect(within(row!).getByText("running")).toBeTruthy();
    expect(fetcher).toHaveBeenCalledTimes(3);
    expect(fetcher.mock.calls[0][0]).toBe(
      "/api/v1/jobs/expired-job/repositories?limit=50",
    );
    expect(fetcher.mock.calls[1][0]).toContain("after=opaque-first-cursor");
    expect(fetcher.mock.calls[2][0]).toBe(
      "/api/v1/jobs/expired-job/repositories?limit=50",
    );
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});

test("reopening repository details keeps the newest first-page response and cursor", async () => {
  const job = repositoryJob("race-job", "https://race.example");
  const obsoleteJob = {
    ...job,
    diagnostics: { ...job.diagnostics, reason: "obsolete_snapshot" },
  };
  const newestJob = {
    ...job,
    diagnostics: { ...job.diagnostics, reason: "latest_snapshot" },
  };
  const obsoleteRequest = deferred<Response>();
  const reopenedRequest = deferred<Response>();
  const responses = [
    obsoleteRequest.promise,
    reopenedRequest.promise,
    Promise.resolve(
      Response.json({
        job: newestJob,
        repositories: [
          {
            did: "did:plc:cccccccccccccccccccccccc",
            listedRevision: "3l3qo2vutsw2d",
            state: "ready",
            attempts: 0,
          },
        ],
      }),
    ),
  ];
  const fetcher = vi.fn().mockImplementation(() => responses.shift());
  vi.stubGlobal("fetch", fetcher);
  try {
    render(Operations, {
      screen: "jobs",
      submit: vi.fn(),
      action: vi.fn(),
      jobs: [job],
    });
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );
    await fireEvent.click(
      screen.getByRole("button", { name: "Hide repository details" }),
    );
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );
    expect(fetcher).toHaveBeenCalledTimes(2);

    reopenedRequest.resolve(
      Response.json({
        job: newestJob,
        repositories: [
          {
            did: "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb",
            listedRevision: "3l3qo2vutsw2c",
            state: "retry_wait",
            attempts: 1,
          },
        ],
        nextCursor: "latest-cursor",
      }),
    );
    expect(
      await screen.findByText("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"),
    ).toBeTruthy();
    obsoleteRequest.resolve(
      Response.json({
        job: obsoleteJob,
        repositories: [
          {
            did: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
            listedRevision: "3l3qo2vutsw2b",
            state: "ready",
            attempts: 0,
          },
        ],
        nextCursor: "obsolete-cursor",
      }),
    );
    await new Promise<void>((resolve) => setTimeout(resolve, 0));

    expect(screen.getByText("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb")).toBeTruthy();
    expect(screen.queryByText("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa")).toBeNull();
    expect(screen.getByText("Reason: latest snapshot")).toBeTruthy();
    await fireEvent.click(
      screen.getByRole("button", { name: "Load more repositories" }),
    );
    expect(
      await screen.findByText("did:plc:cccccccccccccccccccccccc"),
    ).toBeTruthy();
    expect(fetcher.mock.calls[2][0]).toBe(
      "/api/v1/jobs/race-job/repositories?limit=50&after=latest-cursor",
    );
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});

test("obsolete repository failure cannot replace the reopened request loading state", async () => {
  const job = repositoryJob("error-race-job", "https://error-race.example");
  const obsoleteRequest = deferred<Response>();
  const reopenedRequest = deferred<Response>();
  const responses = [obsoleteRequest.promise, reopenedRequest.promise];
  const fetcher = vi.fn().mockImplementation(() => responses.shift());
  vi.stubGlobal("fetch", fetcher);
  try {
    render(Operations, {
      screen: "jobs",
      submit: vi.fn(),
      action: vi.fn(),
      jobs: [job],
    });
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );
    await fireEvent.click(
      screen.getByRole("button", { name: "Hide repository details" }),
    );
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );

    obsoleteRequest.reject(new Error("obsolete fetch failed"));
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect(screen.getByRole("status").textContent).toContain(
      "Loading repository details",
    );
    expect(screen.queryByRole("alert")).toBeNull();

    reopenedRequest.resolve(
      Response.json({
        job,
        repositories: [
          {
            did: "did:plc:dddddddddddddddddddddddd",
            listedRevision: "3l3qo2vutsw2e",
            state: "ready",
            attempts: 0,
          },
        ],
      }),
    );
    expect(
      await screen.findByText("did:plc:dddddddddddddddddddddddd"),
    ).toBeTruthy();
    expect(fetcher).toHaveBeenCalledTimes(2);
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});

test("hiding repository details ignores a late job snapshot", async () => {
  const job = repositoryJob("hidden-race-job", "https://hidden-race.example", {
    diagnostics: { reason: "initial_diagnostics" },
  });
  const request = deferred<Response>();
  const fetcher = vi.fn().mockImplementation(() => request.promise);
  vi.stubGlobal("fetch", fetcher);
  try {
    renderJobs([job]);
    await fireEvent.click(
      screen.getByRole("button", { name: "View unresolved repositories (2)" }),
    );
    await fireEvent.click(
      screen.getByRole("button", { name: "Hide repository details" }),
    );

    request.resolve(
      Response.json({
        job: {
          ...job,
          diagnostics: {
            ...job.diagnostics,
            reason: "late_diagnostics",
            unresolvedRepos: 1,
          },
        },
        repositories: [],
      }),
    );
    await new Promise<void>((resolve) => setTimeout(resolve, 0));

    const row = screen.getByText("hidden-race-job").closest("tr");
    expect(row).toBeTruthy();
    expect(within(row!).getByText("Reason: initial diagnostics")).toBeTruthy();
    expect(
      within(row!).getByRole("button", {
        name: "View unresolved repositories (2)",
      }),
    ).toBeTruthy();
    expect(within(row!).queryByText("Reason: late diagnostics")).toBeNull();
    expect(
      screen.queryByRole("heading", { name: "Unresolved repositories" }),
    ).toBeNull();
    expect(fetcher).toHaveBeenCalledTimes(1);
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});

test("switching jobs revokes the previous repository request", async () => {
  const firstJob = repositoryJob(
    "first-switch-job",
    "https://first-switch.example",
    {
      diagnostics: { reason: "initial_diagnostics" },
    },
  );
  const secondJob = {
    ...firstJob,
    id: "second-switch-job",
    pds: "https://second-switch.example",
  };
  const firstRequest = deferred<Response>();
  const secondRequest = deferred<Response>();
  const responses = [firstRequest.promise, secondRequest.promise];
  const fetcher = vi.fn().mockImplementation(() => responses.shift());
  vi.stubGlobal("fetch", fetcher);
  try {
    renderJobs([firstJob, secondJob]);
    const firstRow = screen.getByText(firstJob.id).closest("tr");
    const secondRow = screen.getByText(secondJob.id).closest("tr");
    expect(firstRow).toBeTruthy();
    expect(secondRow).toBeTruthy();
    await fireEvent.click(
      within(firstRow!).getByRole("button", {
        name: "View unresolved repositories (2)",
      }),
    );
    await fireEvent.click(
      within(secondRow!).getByRole("button", {
        name: "View unresolved repositories (2)",
      }),
    );

    firstRequest.resolve(
      Response.json({
        job: {
          ...firstJob,
          diagnostics: {
            ...firstJob.diagnostics,
            reason: "late_diagnostics",
            unresolvedRepos: 1,
          },
        },
        repositories: [],
      }),
    );
    await new Promise<void>((resolve) => setTimeout(resolve, 0));

    expect(
      within(firstRow!).getByText("Reason: initial diagnostics"),
    ).toBeTruthy();
    expect(screen.getByRole("status").textContent).toContain(
      "Loading repository details",
    );
    secondRequest.resolve(
      Response.json({
        job: secondJob,
        repositories: [
          {
            did: "did:plc:eeeeeeeeeeeeeeeeeeeeeeee",
            listedRevision: "3l3qo2vutsw2f",
            state: "ready",
            attempts: 0,
          },
        ],
      }),
    );
    expect(
      await screen.findByText("did:plc:eeeeeeeeeeeeeeeeeeeeeeee"),
    ).toBeTruthy();
    expect(fetcher).toHaveBeenCalledTimes(2);
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});

test("coverage groups collections by collapsed PDS and explains unknown history", () => {
  render(Operations, {
    screen: "coverage",
    submit: vi.fn(),
    action: vi.fn(),
    coverage: {
      schemaVersion: 1,
      scope: "enabled_sources_current_policy",
      policy: { revision: 2, collections: ["app.bsky.feed.post"] },
      aggregate: {
        scope: "enabled_sources_current_policy",
        policy: { revision: 2, collections: ["app.bsky.feed.post"] },
        enabledSources: 3,
        state: "incomplete",
      },
      next: null,
      items: [
        {
          pds: "https://pds.example",
          sourceRevision: 1,
          matchingJob: true,
          acquisition: {
            state: "failed",
            progressScope: "job_inventory",
            counts: {
              initialInventory: 3,
              scanned: 1,
              matching: 1,
              noMatch: 0,
              unresolved: 2,
              attributableRecords: 1,
            },
            diagnostics: {
              failureCategory: "source_unavailable",
              lastProgressAt: null,
              attempts: 1,
              retryAction: "explicit_retry",
            },
          },
          history: { state: "unknown" },
          live: { state: "unknown" },
          policy: { revision: 1, collections: ["app.bsky.feed.post"] },
          jobId: "older",
          state: "incomplete",
          completedRepos: 1,
          totalRepos: 3,
          totalReposKnown: true,
          createdAt: "2026-09-08T00:00:00.000Z",
          reason: "source_unavailable",
          coverage: "current_state",
        },
        {
          pds: "https://pds.example",
          sourceRevision: 2,
          matchingJob: true,
          acquisition: {
            state: "complete",
            progressScope: "job_inventory",
            counts: {
              initialInventory: 3,
              scanned: 3,
              matching: 1,
              noMatch: 2,
              unresolved: 0,
              attributableRecords: 2,
            },
            diagnostics: { lastProgressAt: null, attempts: 1 },
          },
          history: { state: "unknown" },
          live: { state: "unknown" },
          policy: { revision: 2, collections: ["app.bsky.feed.post"] },
          jobId: "abc",
          state: "complete",
          completedRepos: 3,
          totalRepos: 3,
          totalReposKnown: true,
          createdAt: "2026-09-09T00:00:00.000Z",
          coverage: "current_state",
        },
      ],
    },
  });
  const cards = screen.getAllByRole("article", { name: /Coverage for/ });
  expect(cards).toHaveLength(2);
  expect(screen.queryByRole("table")).toBeNull();
  expect(document.body.textContent).toContain(
    "do not preserve which PDS supplied older records",
  );
  expect(screen.getAllByText("app.bsky.feed.post")).toHaveLength(2);
  expect(
    screen.getByRole("heading", {
      name: "All enabled sources · current policy",
    }),
  ).toBeTruthy();
  expect(
    within(
      screen.getByRole("region", {
        name: "All enabled sources current policy",
      }),
    ).getByText("3", { selector: "strong" }),
  ).toBeTruthy();
  expect(
    screen.getByRole("link", { name: "Manage PDS sources" }),
  ).toBeTruthy();
  expect(within(cards[0]).getAllByText("Unknown").length).toBeGreaterThan(0);
  expect(within(cards[1]).getAllByText("complete").length).toBeGreaterThan(0);
});

test("selected source detail is loaded on demand without background polling", async () => {
  const source = sourceRow("outside.example", { RecoveryRequired: true });
  try {
    const fetcher = await loadSourceDetail(source, coverageItem(true));
    expect(screen.getAllByText("43").length).toBeGreaterThan(0);
    expect(screen.getByText("Execution")).toBeTruthy();
    expect(
      screen.getByRole("heading", { name: "Backfill summary" }),
    ).toBeTruthy();
    expect(
      screen.getByRole("heading", { name: "Collection directory" }),
    ).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Account limit" })).toBeTruthy();
    expect(screen.queryByText("Backfill status")).toBeNull();
    expect(screen.queryByText("Total accounts")).toBeNull();
    expect(screen.queryByText("Jetstream accounts")).toBeNull();
    expect(
      screen.getByText("Last progress").nextElementSibling?.textContent,
    ).toBe(new Date("2026-09-09T00:00:30.000Z").toLocaleString());
    expect(document.body.textContent).toContain(
      "Up to 3 attempts per repository",
    );
    expect(
      screen.getByRole("heading", { name: "History and live freshness" }),
    ).toBeTruthy();
    expect(screen.getAllByText("Unknown").length).toBeGreaterThanOrEqual(2);
    expect(screen.getAllByText("Job runs")).toHaveLength(1);
    expect(
      screen.getByText("Job runs").nextElementSibling?.textContent?.trim(),
    ).toMatch(/^1(?!\d)/);
    expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
    expect(screen.getByText("app.bsky.feed.post")).toBeTruthy();
    expect(document.querySelector("details.details-disclosure")?.hasAttribute("open")).toBe(false);
    expect(
      screen.getByRole("button", { name: "Backfill collections" }),
    ).toBeTruthy();
    expect(fetcher).toHaveBeenCalledTimes(2);
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});
test("source detail without a matching job omits job context", async () => {
  const source = sourceRow("outside.example");
  try {
    await loadSourceDetail(source, coverageItem(false));
    expect(
      screen.queryByText(/Repository list unavailable; total unknown/),
    ).toBeNull();
    expect(screen.queryByText("Job-level context")).toBeNull();
    expect(screen.getAllByText("Job runs")).toHaveLength(1);
    expect(
      screen.getByText("Job runs").nextElementSibling?.textContent?.trim(),
    ).toBe("Not recorded");
    expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});
test("latest same-source detail refresh wins over an older response", async () => {
  const source = {
    HostID: 1,
    Hostname: "race.example",
    NoSSL: false,
    DesiredState: "enabled",
    RuntimeState: "connected",
    Revision: 1,
    RecoveryRequired: false,
    LastDurableCursor: 1,
    Validation: { Status: "passed", Reason: "" },
    AccountQuota: { Count: 4, Limit: 25 },
  };
  const oldCoverage = deferred<Response>();
  const newCoverage = deferred<Response>();
  const coverageResponses = [oldCoverage, newCoverage];
  const fetcher = vi
    .fn()
    .mockImplementation(() => coverageResponses.shift()!.promise);
  vi.stubGlobal("fetch", fetcher);
  try {
    render(Sources, { rows: [source], submit: vi.fn() });
    const select = screen.getByRole("button", { name: "race.example" });
    await fireEvent.click(select);
    await fireEvent.click(select);
    expect(fetcher).toHaveBeenCalledTimes(2);
    newCoverage.resolve(
      Response.json({
        schemaVersion: 1,
        scope: "enabled_sources_current_policy",
        policy: { revision: 1, collections: ["app.bsky.feed.post"] },
        aggregate: {
          scope: "enabled_sources_current_policy",
          policy: { revision: 1, collections: ["app.bsky.feed.post"] },
          enabledSources: 1,
          state: "complete",
        },
        items: [
          {
            pds: "https://race.example",
            sourceRevision: 1,
            matchingJob: true,
            acquisition: {
              state: "complete",
              progressScope: "job_inventory",
              counts: {
                initialInventory: 20,
                scanned: 20,
                matching: 2,
                noMatch: 18,
                unresolved: 0,
                attributableRecords: 3,
              },
              diagnostics: { lastProgressAt: null, attempts: 1 },
            },
            history: { state: "unknown" },
            live: { state: "unknown" },
            policy: { revision: 1, collections: ["app.bsky.feed.post"] },
            jobId: "new",
            state: "complete",
            completedRepos: 20,
            totalRepos: 20,
            totalReposKnown: true,
            createdAt: "2026-09-09T00:00:00.000Z",
            coverage: "current_state",
            diagnostics: {
              execution: "complete",
              unresolvedRepos: 0,
              retryingRepos: 0,
              maxRepositoryAttempts: 3,
            },
          },
        ],
      }),
    );
    expect((await screen.findAllByText("20")).length).toBeGreaterThan(0);
    oldCoverage.reject(new Error("stale coverage failure"));
    await Promise.resolve();
    expect(screen.getAllByText("20").length).toBeGreaterThan(0);
    expect(
      screen.queryByText("Jetstream did not return coverage for this source."),
    ).toBeNull();
  } finally {
    cleanup();
    vi.unstubAllGlobals();
  }
});
test("source overview labels connection checks, account limits and repository counts", () => {
  render(Sources, {
    rows: [
      {
        HostID: 1,
        Hostname: "overview.example",
        NoSSL: false,
        DesiredState: "enabled",
        RuntimeState: "connected",
        Revision: 1,
        RecoveryRequired: false,
        LastDurableCursor: 12,
        Validation: { Status: "passed", Reason: "reachable" },
        AccountQuota: { Count: 4, Limit: 25 },
      },
    ],
    submit: vi.fn(),
  });
  expect(screen.getByText("Connection check")).toBeTruthy();
  expect(screen.getByText("Account limit")).toBeTruthy();
  expect(screen.getByText("Repositories in inventory")).toBeTruthy();
  expect(screen.getByText("Repositories scanned")).toBeTruthy();
  expect(screen.getByText("State / Relay connection")).toBeTruthy();
  expect(screen.getByText("passed")).toBeTruthy();
  expect(screen.getByText("reachable")).toBeTruthy();
  expect(screen.getByText("25")).toBeTruthy();
  expect(screen.queryByText("Admission quota")).toBeNull();
  expect(screen.queryByText("Total accounts")).toBeNull();
  expect(screen.queryByText("Jetstream accounts")).toBeNull();
  expect(
    screen.getByText(/historical collection counts are unavailable/),
  ).toBeTruthy();
});
