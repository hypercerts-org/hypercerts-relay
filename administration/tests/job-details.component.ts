import { afterEach, expect, test } from "vitest";
import { cleanup, render, screen } from "@testing-library/svelte";
import Operations from "../src/Operations.svelte";
import { jobCounters, jobRunDetails } from "../src/jobDetails";
import type { Job } from "../src/api";
afterEach(cleanup);

function job(overrides: Partial<Job> = {}): Job {
  return {
    id: "job",
    pds: "https://pds.example",
    policy: { revision: 1, collections: [] },
    reason: "backfill",
    state: "complete",
    completedRepos: 2,
    totalRepos: 2,
    totalReposKnown: true,
    attempts: 1,
    coverage: "current_state",
    diagnostics: {
      execution: "complete",
      unresolvedRepos: 0,
      maxRepositoryAttempts: 3,
    },
    ...overrides,
  };
}

function acquisition(
  matching: number | null,
  noMatch: number | null,
  attributableRecords: number | null,
): Job["acquisition"] {
  return {
    state: "complete",
    progressScope: "job_inventory",
    counts: {
      initialInventory: 2,
      scanned: 2,
      matching,
      noMatch,
      unresolved: 0,
      attributableRecords,
    },
    diagnostics: { lastProgressAt: null, attempts: 1 },
  };
}

function renderJob(value: Job) {
  return render(Operations, {
    screen: "jobs",
    jobs: [value],
    submit: async () => {},
    action: async () => {},
  });
}

test("counters show measured zeroes and omit counts that were not recorded", () => {
  expect(jobCounters(job())).toEqual([]);
  expect(
    jobCounters(job({ acquisition: acquisition(null, null, null) })),
  ).toEqual([]);
  expect(jobCounters(job({ acquisition: acquisition(0, null, 3) }))).toEqual([
    { label: "Matched repos", value: "0" },
    { label: "Records", value: "3" },
  ]);
});

test("details omit unrecorded fields and offer no button when none remain", () => {
  expect(jobRunDetails(job({ createdAt: "0001-01-01T00:00:00Z" }))).toEqual([]);
  renderJob(job());
  expect(screen.queryByRole("button", { name: /Details for/ })).toBeNull();
});

test("a running job's next retry is a detail, a waiting job's is not repeated", () => {
  const retrying = {
    execution: "running" as const,
    retryAt: "2026-09-09T00:00:00Z",
    retryingRepos: 3,
    maxRepositoryAttempts: 10,
  };
  const labels = (value: Job) => jobRunDetails(value).map((d) => d.label);
  expect(labels(job({ state: "running", diagnostics: retrying }))).toEqual([
    "Next retry",
    "Retry limit",
  ]);
  expect(
    labels(
      job({
        state: "pending",
        diagnostics: { ...retrying, execution: "waiting" },
      }),
    ),
  ).toEqual(["Retry limit"]);
});

test("a stopped job without a listing failure names its error", () => {
  expect(
    jobRunDetails(
      job({ state: "incomplete", errorCode: "source_unavailable" }),
    ),
  ).toEqual([{ label: "Error", value: "source unavailable" }]);
});

test("repository listing is offered only within the server limit", () => {
  const unresolved = (count: number) =>
    job({
      state: "failed",
      totalRepos: count,
      diagnostics: {
        execution: "stopped",
        unresolvedRepos: count,
        maxRepositoryAttempts: 3,
      },
    });
  renderJob(unresolved(50_000));
  const within = screen.getByRole<HTMLButtonElement>("button", {
    name: "View unresolved repositories (50000)",
  });
  expect(within.disabled).toBe(false);
  cleanup();
  renderJob(unresolved(50_001));
  const over = screen.getByRole<HTMLButtonElement>("button", {
    name: "View unresolved repositories",
  });
  expect(over.disabled).toBe(true);
});
