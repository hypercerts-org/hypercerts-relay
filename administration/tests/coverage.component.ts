import { afterEach, expect, test, vi } from "vitest";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  within,
} from "@testing-library/svelte";
import BackfillSummary from "../src/BackfillSummary.svelte";
import Operations from "../src/Operations.svelte";
import { latestRunAt, recordedTime } from "../src/backfill";
afterEach(cleanup);
function fieldValue(label: string) {
  return screen.getByText(label).nextElementSibling?.textContent?.trim();
}
const complete = {
  state: "complete" as const,
  progressScope: "job_inventory" as const,
  counts: {
    initialInventory: 14541,
    scanned: 14541,
    matching: 2,
    noMatch: 14539,
    unresolved: 0,
    attributableRecords: 3,
  },
  diagnostics: { lastProgressAt: "2026-10-22T12:00:00Z", attempts: 0 },
};
test("sparse complete evidence distinguishes successful no-match work and zero", () => {
  render(BackfillSummary, { acquisition: complete });
  expect(screen.getAllByText("complete").length).toBeGreaterThan(0);
  expect(screen.getByText((14539).toLocaleString())).toBeTruthy();
  expect(fieldValue("Repositories scanned")).toBe((14541).toLocaleString());
  expect(fieldValue("Unresolved repositories")).toBe("0");
  expect(
    screen.getByText(/No-match repositories are successfully scanned/),
  ).toBeTruthy();
  expect(screen.queryByText(/2 of 14541 complete/)).toBeNull();
});
test("unknown acquisition and null values never become zero", () => {
  const unknown = {
    state: "unknown" as const,
    progressScope: "job_inventory" as const,
    counts: {
      initialInventory: null,
      scanned: null,
      matching: null,
      noMatch: null,
      unresolved: null,
      attributableRecords: null,
    },
    diagnostics: { lastProgressAt: "invalid", attempts: 0 },
  };
  render(BackfillSummary, { acquisition: unknown });
  expect(screen.getAllByText("—").length).toBeGreaterThanOrEqual(6);
  expect(fieldValue("Job runs")).toBe("Not recorded");
  expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
  expect(fieldValue("Last progress")).toBe("Not recorded");
});
test("all-enabled aggregate is authoritative across empty item pages", () => {
  const view = render(Operations, {
    screen: "coverage",
    coverage: {
      schemaVersion: 1,
      scope: "enabled_sources_current_policy",
      policy: { revision: 9, collections: [] },
      items: [
        {
          pds: "https://one.example",
          sourceRevision: 1,
          policy: { revision: 9, collections: [] },
          matchingJob: false,
          acquisition: {
            state: "unknown",
            progressScope: "job_inventory",
            counts: {
              initialInventory: null,
              scanned: null,
              matching: null,
              noMatch: null,
              unresolved: null,
              attributableRecords: null,
            },
            diagnostics: { lastProgressAt: null, attempts: 0 },
          },
          history: { state: "unknown" },
          live: { state: "unknown" },
        },
      ],
      aggregate: {
        scope: "enabled_sources_current_policy",
        policy: { revision: 9, collections: [] },
        enabledSources: 3,
        state: "incomplete",
      },
      next: null,
    },
    submit: async () => {},
    action: async () => {},
  });
  const aggregate = screen.getByRole("region", {
    name: "All enabled sources current policy",
  });
  expect(within(aggregate).getByText("3", { selector: "strong" })).toBeTruthy();
  expect(within(aggregate).getByText(/incomplete/)).toBeTruthy();
  view.rerender({
    screen: "coverage",
    coverage: {
      schemaVersion: 1,
      scope: "enabled_sources_current_policy",
      policy: { revision: 9, collections: [] },
      items: [],
      aggregate: {
        scope: "enabled_sources_current_policy",
        policy: { revision: 9, collections: [] },
        enabledSources: 3,
        state: "incomplete",
      },
      next: null,
    },
    submit: async () => {},
    action: async () => {},
  });
  expect(
    within(
      screen.getByRole("region", {
        name: "All enabled sources current policy",
      }),
    ).getByText("3", { selector: "strong" }),
  ).toBeTruthy();
  expect(screen.getByText(/No coverage results on this page/)).toBeTruthy();
});
test("coverage job runs use acquisition attempts only with a matching job", () => {
  const acquisition = {
    ...complete,
    diagnostics: { ...complete.diagnostics, attempts: 4 },
  };
  const context = {
    state: "complete",
    policy: { revision: 2 },
    completedRepos: 14541,
    totalRepos: 14541,
    totalReposKnown: true,
    diagnostics: { execution: "complete", maxRepositoryAttempts: 3 },
  };
  render(BackfillSummary, {
    props: {
      variant: "details",
      showDisclosure: false,
      showHead: false,
      acquisition,
      context,
    },
  });
  expect(fieldValue("Job runs")).toMatch(/^4(?!\d)/);
  expect(screen.getAllByText("Job runs")).toHaveLength(1);
  expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
  cleanup();
  render(BackfillSummary, {
    props: {
      variant: "details",
      showDisclosure: false,
      showHead: false,
      acquisition,
      context: null,
    },
  });
  expect(fieldValue("Job runs")).toBe("Not recorded");
  expect(screen.getAllByText("Job runs")).toHaveLength(1);
  expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
});

test("zero legacy createdAt timestamps render as Not recorded", () => {
  expect(recordedTime("0001-01-01T00:00:00Z")).toBe("Not recorded");
  expect(latestRunAt({ createdAt: "0001-01-01T00:00:00Z" })).toBeUndefined();
  const view = render(BackfillSummary, {
    props: {
      acquisition: {
        ...complete,
        diagnostics: { ...complete.diagnostics, lastProgressAt: null },
      },
      context: {
        state: "complete",
        policy: { revision: 2 },
        createdAt: "0001-01-01T00:00:00Z",
        completedRepos: 14541,
        totalRepos: 14541,
        totalReposKnown: true,
        diagnostics: { execution: "complete", maxRepositoryAttempts: 3 },
      },
    },
  });
  expect(fieldValue("Created")).toBe("Not recorded");
  expect(fieldValue("Latest run")).toBe("Not recorded");
  expect(
    view.container.querySelector('time[datetime="0001-01-01T00:00:00Z"]'),
  ).toBeNull();
});

test("failed partial shows explicit retry and bounded diagnostics without healthy tint", () => {
  const acquisition = {
    state: "failed" as const,
    progressScope: "job_inventory" as const,
    counts: {
      initialInventory: 14541,
      scanned: 5980,
      matching: 2,
      noMatch: 5978,
      unresolved: 8561,
      attributableRecords: 3,
    },
    diagnostics: {
      failureCategory: "source_unavailable",
      lastProgressAt: "2026-10-22T12:00:00Z",
      attempts: 3,
      affectedRepository: "did:plc:example",
      retryAction: "explicit_retry",
    },
  };
  const { container } = render(BackfillSummary, { acquisition });
  expect(screen.getByText((5980).toLocaleString())).toBeTruthy();
  expect(screen.getByText(/Explicit retry required/)).toBeTruthy();
  expect(screen.getByText(/did:plc:example/)).toBeTruthy();
  expect(container.querySelector(".good")).toBeNull();
});
test("jobs show authoritative acquisition independently from execution controls", async () => {
  const job = {
    diagnostics: {
      execution: "stopped" as const,
      unresolvedRepos: 8561,
      retryingRepos: 1,
      maxRepositoryAttempts: 3,
    },
    id: "job-evidence",
    pds: "https://failed.example",
    policy: { revision: 9, collections: ["app.bsky.feed.post"] },
    reason: "backfill",
    state: "failed",
    completedRepos: 0,
    totalRepos: 14541,
    totalReposKnown: true,
    attempts: 3,
    createdAt: "2026-10-22T12:00:00Z",
    coverage: "current_state",
    acquisition: {
      state: "failed" as const,
      progressScope: "job_inventory" as const,
      counts: {
        initialInventory: 14541,
        scanned: 5980,
        matching: 2,
        noMatch: 5978,
        unresolved: 8561,
        attributableRecords: 3,
      },
      diagnostics: {
        failureCategory: "source_unavailable",
        lastProgressAt: "2026-10-22T12:00:00Z",
        attempts: 3,
        affectedRepository: "did:plc:example",
        retryAction: "explicit_retry",
      },
    },
  };
  const submit = vi.fn(async () => {});
  render(Operations, {
    screen: "jobs",
    jobs: [job],
    submit,
    action: async () => {},
  });
  expect(screen.getByText(/Backfill summary/)).toBeTruthy();
  expect(screen.getByText((5978).toLocaleString())).toBeTruthy();
  expect(screen.getByText((8561).toLocaleString())).toBeTruthy();
  expect(screen.queryByText(/Failure category/)).toBeNull();
  const row = screen.getByText("job-evidence").closest("tr");
  expect(row).toBeTruthy();
  expect(within(row!).getByText("failed")).toBeTruthy();
  expect(screen.getByRole("button", { name: "Retry job" })).toBeTruthy();
  await fireEvent.click(
    screen.getByRole("button", { name: "Details for https://failed.example" }),
  );
  expect(screen.getByText((5980).toLocaleString())).toBeTruthy();
  expect(fieldValue("Execution")).toBe("stopped");
  expect(fieldValue("Failure category")).toBe("source unavailable");
  expect(fieldValue("Job runs")).toMatch(/^3(?!\d)/);
  expect(screen.getAllByText("Job runs")).toHaveLength(1);
  expect(screen.queryByText("Attempts", { exact: true })).toBeNull();
  expect(screen.getByText(/did:plc:example/)).toBeTruthy();
  expect(screen.getByText("Explicit retry required")).toBeTruthy();
  expect(fieldValue("History")).toBe("Unknown");
  expect(fieldValue("Live freshness")).toBe("Unknown");
  const hideDetails = within(
    screen.getByRole("region", {
      name: "Backfill summary details for https://failed.example",
    }),
  ).getByRole("button", {
    name: "Hide details for https://failed.example",
  });
  hideDetails.focus();
  await fireEvent.click(hideDetails);
  await Promise.resolve();
  expect(document.activeElement).toBe(
    screen.getByRole("button", { name: "Details for https://failed.example" }),
  );
});
test("failed summary shows progress for processed repositories", () => {
  const { container } = render(BackfillSummary, {
    props: {
      variant: "summary",
      acquisition: { ...complete, state: "failed" },
      context: {
        state: "failed",
        completedRepos: 13976,
        totalRepos: 13989,
        totalReposKnown: true,
      },
    },
  });
  const progressbar = screen.getByRole("progressbar", {
    name: "Repositories processed",
  });
  expect(progressbar.getAttribute("aria-valuenow")).toBe("13976");
  expect(progressbar.getAttribute("aria-valuemax")).toBe("13989");
  expect(
    screen.getByText(
      `${(13976).toLocaleString()} of ${(13989).toLocaleString()} repositories processed`,
    ),
  ).toBeTruthy();
  expect(container.querySelector(".progress-fill")).toBeTruthy();
});
test("retry waiting conveys no timing", () => {
  render(BackfillSummary, {
    acquisition: {
      state: "retry_waiting",
      progressScope: "job_inventory",
      counts: {
        initialInventory: null,
        scanned: null,
        matching: null,
        noMatch: null,
        unresolved: null,
        attributableRecords: null,
      },
      diagnostics: { lastProgressAt: null, attempts: 1 },
    },
  });
  expect(screen.getByText("Waiting; timing unknown.")).toBeTruthy();
  expect(document.body.textContent).not.toMatch(/\bETA\b|next retry|countdown/i);
});

test("retry waiting renders recorded deadlines and classified failure without inventing timing", () => {
  render(BackfillSummary, {
    acquisition: {
      ...complete,
      state: "retry_waiting",
      diagnostics: {
        ...complete.diagnostics,
        failureCategory: "http",
        retryAt: "2026-10-22T12:01:00Z",
        pdsCooldownUntil: "2026-10-22T12:02:00Z",
        waitReason: "pds_cooldown",
      },
    },
  });
  expect(fieldValue("Next repository retry")).toBe(
    new Date("2026-10-22T12:01:00Z").toLocaleString(),
  );
  expect(fieldValue("PDS cooldown until")).toBe(
    new Date("2026-10-22T12:02:00Z").toLocaleString(),
  );
  expect(fieldValue("Wait reason")).toBe("pds cooldown");
  expect(fieldValue("Failure category")).toBe("http");
  expect(screen.queryByText("Waiting; timing unknown.")).toBeNull();
});
