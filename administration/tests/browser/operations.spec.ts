import { test, expect } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
async function login(page: import("@playwright/test").Page) {
  await page.goto("/");
  await page.getByLabel("Handle or DID").fill("operator.example");
  await page.getByRole("button", { name: "Sign in with AT Protocol" }).click();
  await expect(
    page.getByRole("heading", { name: "Relay operations" }),
  ).toBeVisible();
}
async function refresh(page: import("@playwright/test").Page) {
  await page.waitForTimeout(100);
  await page.getByRole("button", { name: "Refresh" }).click();
}
test("administrator operates sources, collections, jobs, rates and revokes the session", async ({
  page,
}) => {
  await login(page);
  await page.getByRole("link", { name: "PDS sources", exact: true }).click();
  await page
    .getByLabel("PDS origin", { exact: true })
    .fill("https://quiet.example");
  await page.getByRole("button", { name: "Add source", exact: true }).click();
  await refresh(page);
  await expect(
    page.getByRole("button", { name: "quiet.example", exact: true }),
  ).toBeVisible({ timeout: 12000 });
  for (const name of ["Disable", "Re-enable"]) {
    await page.getByRole("button", { name, exact: true }).click();
    await refresh(page);
    await expect(
      page.getByRole("button", {
        name: name === "Disable" ? "Re-enable" : "Disable",
        exact: true,
      }),
    ).toBeVisible({ timeout: 12000 });
  }
  await page
    .getByRole("button", { name: "quiet.example", exact: true })
    .click();
  const quota = page.getByLabel("Account limit", { exact: true });
  await quota.fill("-1");
  await page.getByRole("button", { name: "Update limit" }).click();
  await expect(quota).toBeFocused();
  await expect(page.getByRole("alert")).toContainText("Enter a whole number");
  await quota.fill("250");
  for (const width of [1365, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await quota.focus();
    const results = await new AxeBuilder({ page }).analyze();
    expect(
      results.violations.filter((v) =>
        ["serious", "critical"].includes(v.impact ?? ""),
      ),
    ).toEqual([]);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    ).toBe(true);
    await page.evaluate(() => window.scrollTo(0, 0));
    await page.screenshot({
      path: test.info().outputPath(`quota-${width}.png`),
      fullPage: true,
    });
  }
  await page.getByRole("button", { name: "Update limit" }).click();
  await refresh(page);
  await page
    .getByRole("button", { name: "quiet.example", exact: true })
    .click();
  await expect(
    page
      .getByRole("region", { name: "Source detail" })
      .getByText("Currently 250 accounts"),
  ).toBeVisible({ timeout: 12000 });
  await page.reload();
  await page
    .getByRole("button", { name: "quiet.example", exact: true })
    .click();
  await expect(page.getByLabel("Account limit", { exact: true })).toHaveValue(
    "250",
  );
  await page.getByRole("link", { name: "Collections", exact: true }).click();
  const collection = page.getByLabel("Collection NSID");
  await collection.fill("app.bsky.feed.post");
  await page.getByRole("button", { name: "Add collection" }).click();
  await collection.fill("app.bsky.feed.like");
  await page.getByRole("button", { name: "Add collection" }).click();
  await page.getByRole("button", { name: "Request policy change" }).click();
  await refresh(page);
  await expect(page.getByText("2 enabled collections")).toBeVisible({
    timeout: 12000,
  });
  await page.getByRole("link", { name: "Backfill jobs", exact: true }).click();
  await page.getByLabel("Enabled PDS origin").fill("https://quiet.example");
  await page.getByRole("button", { name: "Queue backfill" }).click();
  await refresh(page);
  const quietDetails = page
    .getByRole("button", { name: "Details for https://quiet.example" })
    .first();
  await expect(quietDetails).toBeVisible({ timeout: 12000 });
  await quietDetails.click();
  await expect(
    page
      .getByRole("region", {
        name: "Backfill summary details for https://quiet.example",
      })
      .first()
      .getByText("source_unavailable", { exact: true }),
  ).toBeVisible({ timeout: 12000 });
  await page.getByRole("link", { name: "PDS sources", exact: true }).click();
  await expect(
    page.getByRole("columnheader", { name: "Repositories in inventory" }),
  ).toBeVisible();
  await expect(
    page.getByRole("columnheader", { name: "Repositories scanned" }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "quiet.example", exact: true })
    .click();
  const sourceDetail = page.getByRole("region", { name: "Source detail" });
  await sourceDetail.locator("details.details-disclosure > summary").click();
  await expect(sourceDetail.getByText("Failure category")).toBeVisible({
    timeout: 12000,
  });
  await expect(
    sourceDetail.getByText("source unavailable", { exact: true }).first(),
  ).toBeVisible();
  await expect(
    sourceDetail.getByText("Execution", { exact: true }),
  ).toBeVisible();
  await page.getByRole("link", { name: "Rate limits", exact: true }).click();
  await page.getByLabel("Events per second").fill("12");
  await page.getByRole("button", { name: "Request limit change" }).click();
  await refresh(page);
  await expect(
    page.getByRole("cell", { name: "12 events/second", exact: true }),
  ).toBeVisible({ timeout: 12000 });
  await page.getByRole("link", { name: "Audit log", exact: true }).click();
  await expect(
    page.getByRole("table", { name: "Audit history" }),
  ).toContainText("@operator.example");
  await page.getByRole("button", { name: "Revoke my sessions" }).click();
  await expect(
    page.getByRole("button", { name: "Sign in with AT Protocol" }),
  ).toBeVisible();
  expect((await page.request.get("/api/v1/session")).status()).toBe(401);
});
test("an unconfigured collection directory disables crawls without blocking source management", async ({
  page,
}) => {
  await login(page);
  await page
    .getByRole("link", { name: "Collection directory", exact: true })
    .click();
  await expect(
    page.getByRole("heading", { name: "Collection directory", level: 1 }),
  ).toBeVisible();
  await expect(page.getByRole("status").first()).toContainText(
    "COLLECTIONDIR_CONTROL_URL",
  );
  await expect(
    page.getByRole("button", { name: "Crawl all enabled sources" }),
  ).toBeDisabled();
  await page.getByRole("link", { name: "PDS sources", exact: true }).click();
  await expect(
    page.getByRole("table", { name: "Configured sources" }),
  ).toBeVisible();
  await expect(page.getByRole("alert")).toHaveCount(0);
  await page.goto("/");
  await expect(
    page.getByRole("term").filter({ hasText: "Collection directory" }),
  ).toBeVisible();
  await expect(page.getByText("not configured", { exact: true })).toBeVisible();
});
test("desktop and mobile screens have no serious accessibility violations or page overflow", async ({
  page,
}) => {
  await login(page);
  for (const width of [1365, 768, 390]) {
    await page.setViewportSize({ width, height: 900 });
    for (const route of [
      "/",
      "/sources",
      "/collections",
      "/jobs",
      "/coverage",
      "/limits",
      "/audit",
      "/manage-adminis",
      "/collection-directory",
    ]) {
      await page.goto(route);
      await expect(page.locator("h1")).toBeVisible();
      const results = await new AxeBuilder({ page }).analyze();
      expect(
        results.violations.filter((v) =>
          ["serious", "critical"].includes(v.impact ?? ""),
        ),
        JSON.stringify(results.violations),
      ).toEqual([]);
      const overflow = await page.evaluate(() => {
        const offending = [...document.querySelectorAll("body *")]
          .filter((element) => {
            const box = element.getBoundingClientRect();
            return box.width > 0 && box.right > window.innerWidth + 1;
          })
          .slice(0, 5)
          .map((element) => {
            const box = element.getBoundingClientRect();
            return `${element.tagName.toLowerCase()}.${typeof element.className === "string" ? element.className : ""} right=${Math.round(box.right)} width=${Math.round(box.width)}`;
          });
        return {
          scrollWidth: document.documentElement.scrollWidth,
          innerWidth: window.innerWidth,
          offending,
        };
      });
      expect(
        overflow.scrollWidth <= overflow.innerWidth,
        `${width}px ${route}: ${JSON.stringify(overflow)}`,
      ).toBe(true);
    }
  }
  await page.goto("/sources");
  await page.screenshot({
    path: test.info().outputPath("mobile.png"),
    fullPage: true,
  });
  await page.setViewportSize({ width: 1365, height: 900 });
  await page.screenshot({
    path: test.info().outputPath("desktop.png"),
    fullPage: true,
  });
});
test("coverage read pages preserve global aggregate, diagnostics, and exact PDS routes", async ({
  page,
}) => {
  await login(page);
  const policy = { revision: 9, collections: ["app.bsky.feed.post"] };
  const common = {
    schemaVersion: 1,
    scope: "enabled_sources_current_policy",
    policy,
    aggregate: {
      scope: "enabled_sources_current_policy",
      policy,
      enabledSources: 3,
      state: "incomplete",
    },
  };
  const makeItem = (
    pds: string,
    state: "complete" | "failed",
    category?: string,
  ) => ({
    pds,
    sourceRevision: 7,
    policy,
    matchingJob: true,
    jobId: `job-${pds}`,
    acquisition: {
      state,
      progressScope: "job_inventory",
      counts:
        state === "complete"
          ? {
              initialInventory: 14541,
              scanned: 14541,
              matching: 2,
              noMatch: 14539,
              unresolved: 0,
              attributableRecords: 3,
            }
          : {
              initialInventory: 14541,
              scanned: 5980,
              matching: 2,
              noMatch: 5978,
              unresolved: 8561,
              attributableRecords: 3,
            },
      diagnostics: {
        failureCategory: category,
        lastProgressAt: state === "failed" ? "2026-10-22T12:00:00Z" : null,
        attempts: state === "failed" ? 3 : 0,
        affectedRepository: state === "failed" ? "did:plc:example" : undefined,
        retryAction: state === "failed" ? "explicit_retry" : undefined,
      },
    },
    history: { state: "unknown" },
    live: { state: "unknown" },
  });
  const readPaths: string[] = [];
  let releaseSecondPage!: () => void;
  let secondPageRequested!: () => void;
  const secondPageGate = new Promise<void>((resolve) => {
    releaseSecondPage = resolve;
  });
  const secondPageRequest = new Promise<void>((resolve) => {
    secondPageRequested = resolve;
  });
  const pages = [
    {
      ...common,
      items: [makeItem("https://first.example", "complete")],
      next: "next-page",
    },
    {
      ...common,
      items: [
        makeItem("https://second.example", "failed", "source_unavailable"),
      ],
      next: "filtered-page",
    },
    { ...common, items: [], next: null },
  ];
  await page.route("**/api/v1/coverage?*", async (route) => {
    const url = new URL(route.request().url());
    readPaths.push(url.pathname + url.search);
    if (url.searchParams.get("pds") === "https://failed.example") {
      await route.fulfill({
        contentType: "application/json",
        json: {
          ...common,
          items: [makeItem("https://failed.example", "failed", "throttled")],
          next: null,
        },
      });
      return;
    }
    const cursor = url.searchParams.get("after") ?? "";
    if (cursor === "next-page") {
      secondPageRequested();
      await secondPageGate;
    }
    let pageIndex = 0;
    if (cursor === "next-page") {
      pageIndex = 1;
    } else if (cursor === "filtered-page") {
      pageIndex = 2;
    }
    await route.fulfill({
      contentType: "application/json",
      json: pages[pageIndex],
    });
  });
  await page.route("**/api/v1/jobs?*", async (route) => {
    const url = new URL(route.request().url());
    readPaths.push(url.pathname + url.search);
    await route.fulfill({
      contentType: "application/json",
      json: {
        jobs: [
          {
            diagnostics: {
              execution: "stopped",
              reason: "rate_limited",
              maxRepositoryAttempts: 3,
            },
            id: "job-429",
            pds: "https://failed.example",
            policy,
            reason: "backfill",
            state: "failed",
            completedRepos: 0,
            totalRepos: 0,
            totalReposKnown: false,
            attempts: 2,
            createdAt: "2026-10-22T12:00:00Z",
            coverage: "current_state",
            acquisition: {
              state: "stopped_incomplete",
              progressScope: "job_inventory",
              counts: {
                initialInventory: null,
                scanned: null,
                matching: null,
                noMatch: null,
                unresolved: null,
                attributableRecords: null,
              },
              diagnostics: {
                failureCategory: "throttled",
                lastProgressAt: null,
                attempts: 2,
                retryAction: "explicit_retry",
              },
            },
          },
        ],
        nextCursor: null,
      },
    });
  });
  await page.goto("/coverage");
  await expect(
    page.getByRole("heading", { name: "All enabled sources · current policy" }),
  ).toBeVisible();
  await expect(page.getByText(/3 enabled sources/)).toBeVisible();
  const resultPages = page.getByRole("navigation", { name: "Result pages" });
  const nextPageButton = resultPages.getByRole("button", {
    name: "Next page",
    exact: true,
  });
  const previousPageButton = resultPages.getByRole("button", {
    name: "Previous page",
    exact: true,
  });
  await expect(page.getByRole("button", { name: "Next page", exact: true })).toHaveCount(1);
  await expect(page.getByRole("button", { name: "Previous page", exact: true })).toHaveCount(1);
  await expect(resultPages.getByRole("button")).toHaveCount(2);
  await expect(previousPageButton).toBeDisabled();
  await expect(nextPageButton).toBeEnabled();
  await nextPageButton.click();
  await secondPageRequest;
  await expect(nextPageButton).toBeDisabled();
  releaseSecondPage();
  await expect(
    page.getByText("https://second.example", { exact: true }),
  ).toBeVisible();
  await expect(page.getByText("https://first.example")).toHaveCount(0);
  await expect(resultPages.getByRole("button")).toHaveCount(2);
  await expect(previousPageButton).toBeEnabled();
  await expect(nextPageButton).toBeEnabled();
  await expect(page.getByText(/3 enabled sources/)).toBeVisible();
  await page.goto("/coverage?pds=https%3A%2F%2Ffailed.example");
  await expect(
    page.getByRole("heading", { name: "Collection coverage" }),
  ).toBeVisible();
  const failedGroup = page.getByRole("article", {
    name: "Coverage for https://failed.example",
  });
  await failedGroup.locator("details.details-disclosure > summary").click();
  await expect(page.getByRole("table")).toHaveCount(0);
  await expect(failedGroup.getByText("Failure category")).toBeVisible();
  await expect(
    failedGroup.getByText("throttled", { exact: true }),
  ).toBeVisible();
  await page.goto("/jobs?pds=https%3A%2F%2Ffailed.example");
  await page
    .getByRole("button", { name: "Details for https://failed.example" })
    .click();
  const jobEvidence = page.locator("#acq-details-job-429");
  await expect(jobEvidence.getByText("Failure category")).toBeVisible();
  await expect(
    jobEvidence.getByText("throttled", { exact: true }),
  ).toBeVisible();
  await expect(jobEvidence.getByText("Waiting; timing unknown.")).toHaveCount(0);
  await expect(jobEvidence.getByText("Explicit retry required")).toBeVisible();
  await expect(
    jobEvidence.getByRole("heading", { name: "History and live freshness" }),
  ).toBeVisible();
  await expect(jobEvidence.getByText("History", { exact: true })).toBeVisible();
  await expect(
    jobEvidence.getByText("Live freshness", { exact: true }),
  ).toBeVisible();
  expect(readPaths).toContain(
    "/api/v1/coverage?after=&pds=https%3A%2F%2Ffailed.example",
  );
  expect(readPaths).toContain(
    "/api/v1/jobs?after=&pds=https%3A%2F%2Ffailed.example",
  );
  await expect(jobEvidence.getByText("Created")).toBeVisible();
  // A status link reloads the jobs screen at the first page, keeping the PDS
  // filter, and Jetstream receives the status filter.
  await page
    .getByRole("navigation", { name: "Filter jobs by status" })
    .getByRole("link", { name: "Canceled", exact: true })
    .click();
  await expect(page).toHaveURL(
    /\/jobs\?state=canceled&pds=https%3A%2F%2Ffailed\.example$/,
  );
  await expect(
    page
      .getByRole("navigation", { name: "Filter jobs by status" })
      .getByRole("link", { name: "Canceled", exact: true }),
  ).toHaveAttribute("aria-current", "true");
  await expect(
    page
      .getByRole("navigation", { name: "Result pages" })
      .getByText("Page 1", { exact: true }),
  ).toBeVisible();
  await expect
    .poll(() => readPaths)
    .toContain(
      "/api/v1/jobs?after=&pds=https%3A%2F%2Ffailed.example&state=canceled",
    );
  releaseSecondPage();
  await page.goto("/coverage");
  await page
    .getByRole("navigation", { name: "Result pages" })
    .getByRole("button", { name: "Next page" })
    .click();
  await page
    .getByRole("navigation", { name: "Result pages" })
    .getByRole("button", { name: "Next page" })
    .click();
  await expect(page.getByText(/3 enabled sources/)).toBeVisible();
  await expect(
    page.getByText("No coverage results on this page."),
  ).toBeVisible();
  await expect(
    page.getByRole("navigation", { name: "Result pages" }).getByRole("button", {
      name: "Next page",
      exact: true,
    }),
  ).toBeDisabled();
  await page
    .getByRole("navigation", { name: "Result pages" })
    .getByRole("button", { name: "Previous page" })
    .click();
  const secondCard = page.getByRole("article", {
    name: "Coverage for https://second.example",
  });
  const secondDetails = secondCard.locator(
    "details.details-disclosure > summary",
  );
  for (const width of [1365, 390]) {
    await page.setViewportSize({ width, height: 900 });
    const results = await new AxeBuilder({ page }).analyze();
    expect(
      results.violations.filter((v) =>
        ["serious", "critical"].includes(v.impact ?? ""),
      ),
    ).toEqual([]);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    ).toBe(true);
    await secondDetails.focus();
    await expect(secondDetails).toBeFocused();
  }
  await page.unroute("**/api/v1/coverage?*");
  await page.unroute("**/api/v1/jobs?*");
});
test("jobs show latest run keys, compact collection disclosures, and details on desktop and mobile", async ({
  page,
}) => {
  await login(page);
  const policy = {
    revision: 12,
    collections: [
      "org.hypercerts.collection",
      "org.hypercerts.claim.activity",
      "app.bsky.feed.post",
    ],
  };
  const counts = {
    initialInventory: 10,
    scanned: 4,
    matching: 2,
    noMatch: 2,
    unresolved: 6,
    attributableRecords: 5,
  };
  await page.route("**/api/v1/jobs?*", (route) =>
    route.fulfill({
      contentType: "application/json",
      json: {
        jobs: [
          {
            id: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            pds: "https://fallback.example",
            policy: { revision: 12, collections: [] },
            reason: "quota_recovery",
            state: "complete",
            completedRepos: 0,
            totalRepos: 0,
            totalReposKnown: true,
            attempts: 1,
            createdAt: "2026-09-04T00:00:00Z",
            coverage: "current_state",
            diagnostics: {
              execution: "complete",
              unresolvedRepos: 0,
              maxRepositoryAttempts: 3,
            },
          },
          {
            id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            pds: "https://progress.example",
            policy,
            reason: "backfill",
            state: "running",
            completedRepos: 4,
            totalRepos: 10,
            totalReposKnown: true,
            attempts: 2,
            createdAt: "2026-09-01T00:00:00Z",
            lastProgressAt: "2026-09-03T00:00:00Z",
            lastFailure: {
              category: "http",
              httpStatus: 503,
              stage: "listRepos",
              failedAt: "2026-09-02T00:00:00Z",
            },
            coverage: "current_state",
            acquisition: {
              state: "running",
              progressScope: "job_inventory",
              counts,
              diagnostics: { lastProgressAt: null, attempts: 2 },
            },
            diagnostics: {
              execution: "running",
              unresolvedRepos: 6,
              retryingRepos: 2,
              maxRepositoryAttempts: 3,
            },
          },
          {
            id: "cccccccccccccccccccccccccccccccc",
            pds: "https://failure.example",
            policy: { revision: 12, collections: ["app.bsky.feed.post"] },
            reason: "backfill",
            state: "failed",
            completedRepos: 0,
            totalRepos: 0,
            totalReposKnown: false,
            attempts: 3,
            createdAt: "2026-09-01T00:00:00Z",
            lastFailure: {
              category: "http",
              httpStatus: 500,
              stage: "listRepos",
              failedAt: "2026-09-05T00:00:00Z",
            },
            coverage: "current_state",
            acquisition: {
              state: "failed",
              progressScope: "job_inventory",
              counts: {
                initialInventory: null,
                scanned: null,
                matching: null,
                noMatch: null,
                unresolved: null,
                attributableRecords: null,
              },
              diagnostics: {
                failureCategory: "http",
                lastProgressAt: null,
                attempts: 3,
                retryAction: "explicit_retry",
              },
            },
            diagnostics: {
              execution: "stopped",
              unresolvedRepos: 0,
              maxRepositoryAttempts: 3,
            },
          },
        ],
        nextCursor: null,
      },
    }),
  );
  await page.goto("/jobs");
  const rows = page.locator("tbody tr.job-row");
  await expect(rows).toHaveCount(3);
  await expect(rows.nth(0).locator("time")).toHaveAttribute(
    "datetime",
    "2026-09-04T00:00:00Z",
  );
  await expect(rows.nth(1).locator("time")).toHaveAttribute(
    "datetime",
    "2026-09-03T00:00:00Z",
  );
  await expect(rows.nth(2).locator("time")).toHaveAttribute(
    "datetime",
    "2026-09-05T00:00:00Z",
  );
  await expect(rows.nth(0)).toContainText("No collections");
  await expect(rows.nth(1)).toContainText("3 collections");
  const collections = rows.nth(1).locator("details.collections");
  await collections.locator("summary").click();
  await expect(collections.locator("li")).toHaveText([
    "org.hypercerts.collection",
    "org.hypercerts.claim.activity",
    "app.bsky.feed.post",
  ]);
  await expect(rows.nth(2)).toContainText("app.bsky.feed.post");
  await rows
    .nth(1)
    .getByRole("button", { name: "Details for https://progress.example" })
    .click();
  const details = page.getByRole("region", {
    name: "Backfill summary details for https://progress.example",
  });
  await expect(details.getByText("Repositories scanned")).toBeVisible();
  await expect(
    details.getByRole("heading", { name: "History and live freshness" }),
  ).toBeVisible();
  await expect(rows.nth(2)).toContainText(
    "Could not list repositories — The PDS returned HTTP 500.",
  );
  for (const width of [1365, 390]) {
    await page.setViewportSize({ width, height: 900 });
    const results = await new AxeBuilder({ page }).analyze();
    expect(
      results.violations.filter((v) =>
        ["serious", "critical"].includes(v.impact ?? ""),
      ),
    ).toEqual([]);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    ).toBe(true);
  }
  await page.unroute("**/api/v1/jobs?*");
});

test("administrator grants and removes access through the UI", async ({
  page,
}) => {
  await login(page);
  await page.getByRole("link", { name: "Administrators", exact: true }).click();
  await expect(
    page.locator("main").getByText("Test Operator", { exact: true }),
  ).toBeVisible();
  await expect(
    page.locator("main").getByText("@operator.example", { exact: true }),
  ).toBeVisible();
  await page.reload();
  await expect(
    page.locator("main").getByText("Test Operator", { exact: true }),
  ).toBeVisible();
  const did = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
  await page
    .getByLabel("Administrator DID", { exact: true })
    .fill("invalid.example");
  await page
    .getByRole("button", { name: "Grant administrator access" })
    .click();
  await expect(page.getByRole("alert")).toContainText("Enter a valid DID");
  await expect(
    page.getByLabel("Administrator DID", { exact: true }),
  ).toBeFocused();
  await page.getByLabel("Administrator DID", { exact: true }).fill(did);
  await page
    .getByRole("button", { name: "Grant administrator access" })
    .click();
  await expect(
    page
      .getByRole("status")
      .filter({ hasText: "Administrator access granted" }),
  ).toBeVisible();
  await page.reload();
  const remove = page.getByRole("button", {
    name: `Remove administrator ${did}`,
    exact: true,
  });
  await expect(remove).toBeVisible();
  for (const width of [1365, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await remove.click();
    await expect(
      page.getByRole("heading", { name: "Remove administrator access?" }),
    ).toBeVisible();
    const results = await new AxeBuilder({ page }).analyze();
    expect(
      results.violations.filter((v) =>
        ["serious", "critical"].includes(v.impact ?? ""),
      ),
    ).toEqual([]);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    ).toBe(true);
    await page.screenshot({
      path: test.info().outputPath(`administrators-${width}.png`),
      fullPage: true,
    });
    await page.getByRole("button", { name: "Cancel", exact: true }).click();
  }
  await remove.click();
  await page
    .getByRole("button", { name: "Confirm removal", exact: true })
    .click();
  await expect(remove).toHaveCount(0);
  await page.reload();
  await expect(remove).toHaveCount(0);
});
test("branded sign-in and sidebar identity work with and without profile metadata", async ({
  page,
}) => {
  await page.goto("/");
  for (const width of [1365, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await expect(
      page.getByRole("heading", { name: "Relay administration" }),
    ).toBeVisible();
    const fonts = await page.evaluate(async () => {
      await Promise.all([
        document.fonts.load('400 48px "Instrument Serif"'),
        document.fonts.load('italic 400 48px "Instrument Serif"'),
        document.fonts.load('700 16px "Hanken Grotesk"'),
      ]);
      return [...document.fonts].map(({ family, status }) => ({
        family,
        status,
      }));
    });
    expect(fonts.filter((font) => font.status === "loaded")).toHaveLength(3);
    const results = await new AxeBuilder({ page }).analyze();
    expect(
      results.violations.filter((v) =>
        ["serious", "critical"].includes(v.impact ?? ""),
      ),
    ).toEqual([]);
    await page.screenshot({
      path: test.info().outputPath(`login-${width}.png`),
      fullPage: true,
    });
  }
  await login(page);
  for (const width of [1365, 390]) {
    await page.setViewportSize({ width, height: 900 });
    const account = page.getByLabel("Signed-in account");
    await expect(
      account.getByText("Test Operator", { exact: true }),
    ).toBeVisible();
    await expect(
      account.getByText("@operator.example", { exact: true }),
    ).toBeVisible();
    await expect(account.locator("strong")).toHaveCSS("font-weight", "700");
    await expect(account.locator(".account-identity > span")).toHaveCSS(
      "color",
      "rgb(83, 83, 83)",
    );
    if (width === 1365) {
      const box = await account.boundingBox();
      expect(box!.x).toBeLessThan(264);
      expect(box!.y).toBeGreaterThan(600);
      expect(box!.y + box!.height).toBeLessThanOrEqual(900);
    }
    await page.screenshot({
      path: test.info().outputPath(`overview-${width}.png`),
      fullPage: true,
    });
  }
  await page.setViewportSize({ width: 1365, height: 768 });
  const shortAccount = page.getByLabel("Signed-in account");
  await page.screenshot({
    path: test.info().outputPath("overview-short-desktop.png"),
    fullPage: true,
  });
  const shortBox = await shortAccount.boundingBox();
  expect(shortBox!.y + shortBox!.height).toBeLessThanOrEqual(768);
  await page.getByRole("link", { name: "Administrators", exact: true }).click();
  await expect(
    page.getByRole("heading", { name: "Manage administrators", exact: true }),
  ).toBeVisible();
  await page.getByRole("link", { name: "Administrators", exact: true }).focus();
  await expect(
    page.getByRole("link", { name: "Administrators", exact: true }),
  ).toBeInViewport();
  await expect(
    shortAccount.getByText("Test Operator", { exact: true }),
  ).toBeInViewport();
  await expect(
    shortAccount.getByRole("button", { name: "Revoke my sessions" }),
  ).toBeInViewport();
  await page.setViewportSize({ width: 390, height: 900 });
  for (const profile of [
    {
      displayName: null,
      handle: "operator.example",
      label: "@operator.example",
    },
    {
      displayName: null,
      handle: null,
      label: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
    },
    {
      displayName:
        "Operator with a very long display name that must wrap without overflowing the sidebar",
      handle: "very.long.operator.handle.example",
      label:
        "Operator with a very long display name that must wrap without overflowing the sidebar",
    },
  ]) {
    await page.route("**/api/v1/session", async (route) => {
      const response = await route.fetch();
      const session = await response.json();
      await route.fulfill({
        response,
        json: {
          ...session,
          displayName: profile.displayName,
          handle: profile.handle,
        },
      });
    });
    await page.reload();
    const account = page.getByLabel("Signed-in account");
    await expect(account.locator("strong")).toHaveText(profile.label);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    ).toBe(true);
    await page.unroute("**/api/v1/session");
  }
});
test("manual refresh clears observation errors without hiding action failures", async ({
  page,
}) => {
  await login(page);
  await page.route("**/api/v1/limits?*", (route) =>
    route.fulfill({
      status: 502,
      contentType: "text/html",
      body: "Bad gateway",
    }),
  );
  await page.getByRole("link", { name: "Rate limits", exact: true }).click();
  await expect(page.getByRole("alert")).toContainText("HTTP 502");
  await page.unroute("**/api/v1/limits?*");
  await refresh(page);
  await expect(page.getByRole("alert")).toHaveCount(0);
  await page.route("**/api/v1/operations", (route) =>
    route.fulfill({
      status: 409,
      contentType: "application/json",
      body: JSON.stringify({ error: "revision_conflict" }),
    }),
  );
  await page.getByLabel("Events per second").fill("150");
  await page.getByRole("button", { name: "Request limit change" }).click();
  await expect(page.getByRole("alert")).toContainText("revision conflict");
  await page.waitForTimeout(500);
  await expect(page.getByRole("alert")).toContainText("revision conflict");
});
