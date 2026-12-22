<script lang="ts">
  import { tick } from "svelte";
  import State from "./State.svelte";
  import BackfillSummary from "./BackfillSummary.svelte";
  import CollectionSummary from "./CollectionSummary.svelte";
  import {
    inventoryFailure,
    inventoryFailureReason,
    latestRunAt,
    recordedTime,
    timeLabel,
  } from "./backfill";
  import type { CoveragePage } from "./api";
  import {
    api,
    target,
    jobStateLabels,
    jobStateOptions,
    type Job,
    type JobStateFilter,
    type Operation,
    type Coverage,
    type Audit,
    type Command,
    type RepositoryDetail,
    type RepositoryDetailsPage,
  } from "./api";
  export let screen: string;
  export let jobs: Job[] = [];
  export let pdsFilter = "";
  export let stateFilter: JobStateFilter | "" = "";
  export let changes: Operation[] = [];
  export let coverage: (CoveragePage & { next: string | null }) | null = null;
  export let audit: Audit[] = [];
  export let submit: (command: Command) => Promise<void>;
  export let action: (id: string, action: "retry" | "cancel") => Promise<void>;
  export let moreChanges: () => Promise<void> = async () => {};
  export let moreAudit: () => Promise<void> = async () => {};
  export let hasMoreChanges = false;
  export let hasMoreAudit = false;
  export let busy = false;
  let pds = "",
    reason: "backfill" | "quota_recovery" = "backfill";
  function jobExecution(job: Job) {
    return `Execution: ${job.diagnostics.execution.replaceAll("_", " ")}`;
  }
  function coverageGroups(page: typeof coverage) {
    return (page?.items ?? []).map((item) => ({
      pds: item.pds,
      item,
      collections: item.policy.collections,
    }));
  }
  // Status links reload the jobs screen so paging restarts at the first page;
  // Jetstream applies the filter, keeping any PDS filter.
  function filterHref(state: JobStateFilter | "") {
    const query = new URLSearchParams();
    if (state) query.set("state", state);
    if (pdsFilter) query.set("pds", pdsFilter);
    const search = query.toString();
    return search ? `/jobs?${search}` : "/jobs";
  }
  function jobPurpose(job: Job) {
    return job.reason === "quota_recovery"
      ? "Quota recovery"
      : "Selected-collection backfill";
  }
  function stateLabel(value?: string | null) {
    const text = value?.replaceAll("_", " ");
    if (!text) return "Unknown";
    return `${text[0].toUpperCase()}${text.slice(1)}`;
  }
  function actorLabel(actor: { actor: string; actorHandle?: string | null }) {
    return actor.actorHandle ? `@${actor.actorHandle}` : actor.actor;
  }
  let copyStatus = "";
  type RepositoryDetailsAccumulator = Pick<
    RepositoryDetailsPage,
    "repositories" | "nextCursor"
  >;
  let openRepositoryJob = "";
  let openEvidenceJob = "";
  let repositoryPages: Record<string, RepositoryDetailsAccumulator> = {};
  let repositoryJobs: Record<string, Job> = {};
  let repositoryErrors: Record<string, string> = {};
  let repositoryLoading: Record<string, boolean> = {};
  let repositorySnapshotGeneration = 0;
  let repositoryRequestTokens = new Map<string, symbol>();
  function invalidateRepositorySnapshots() {
    repositorySnapshotGeneration++;
    repositoryRequestTokens.clear();
    repositoryPages = {};
    repositoryJobs = {};
    repositoryErrors = {};
    repositoryLoading = {};
    openRepositoryJob = "";
    openEvidenceJob = "";
  }
  $: if (jobs) invalidateRepositorySnapshots();
  function toggleEvidence(jobId: string) {
    const closing = openEvidenceJob === jobId;
    openEvidenceJob = closing ? "" : jobId;
    if (closing) {
      void tick().then(() =>
        document
          .querySelector<HTMLButtonElement>(
            `button[aria-controls="acq-details-${jobId}"]`,
          )
          ?.focus(),
      );
    }
  }
  function jobAction(id: string, action: "retry" | "cancel") {
    invalidateRepositorySnapshots();
    void submit({ kind: "job_action", id, action });
  }
  async function copy(actor: { actor: string; actorHandle?: string | null }) {
    try {
      if (!navigator.clipboard) throw new Error("clipboard unavailable");
      await navigator.clipboard.writeText(actor.actor);
      copyStatus = `Copied DID for ${actorLabel(actor)}.`;
    } catch {
      copyStatus = `Could not copy the DID for ${actorLabel(actor)}.`;
    }
  }
  function revokeRepositoryRequest(jobId: string) {
    repositoryRequestTokens.delete(jobId);
    repositoryLoading = { ...repositoryLoading, [jobId]: false };
  }
  async function toggleRepositories(job: Job) {
    const previouslyOpenJob = openRepositoryJob;
    if (previouslyOpenJob === job.id) {
      revokeRepositoryRequest(job.id);
      openRepositoryJob = "";
      return;
    }
    if (previouslyOpenJob) revokeRepositoryRequest(previouslyOpenJob);
    openRepositoryJob = job.id;
    await loadRepositories(job.id);
  }
  async function loadRepositories(jobId: string, append = false) {
    const generation = repositorySnapshotGeneration;
    const requestToken = Symbol(jobId);
    repositoryRequestTokens.set(jobId, requestToken);
    const ownsRequest = () =>
      generation === repositorySnapshotGeneration &&
      repositoryRequestTokens.get(jobId) === requestToken;
    repositoryLoading = { ...repositoryLoading, [jobId]: true };
    repositoryErrors = { ...repositoryErrors, [jobId]: "" };
    let after = "";
    if (append) {
      after = repositoryPages[jobId]?.nextCursor ?? "";
    }
    try {
      const page = await api<RepositoryDetailsPage>(
        `/jobs/${encodeURIComponent(jobId)}/repositories?limit=50${after ? `&after=${encodeURIComponent(after)}` : ""}`,
      );
      if (!ownsRequest()) return;
      const previous = repositoryPages[jobId];
      repositoryJobs = { ...repositoryJobs, [jobId]: page.job };
      repositoryPages = {
        ...repositoryPages,
        [jobId]: {
          repositories: append
            ? [...(previous?.repositories ?? []), ...page.repositories]
            : page.repositories,
          nextCursor: page.nextCursor,
        },
      };
    } catch (error) {
      if (ownsRequest()) {
        const message = (error as Error).message;
        if (message === "repository snapshot expired") {
          const pages = { ...repositoryPages };
          const snapshots = { ...repositoryJobs };
          delete pages[jobId];
          delete snapshots[jobId];
          repositoryPages = pages;
          repositoryJobs = snapshots;
          repositoryErrors = {
            ...repositoryErrors,
            [jobId]:
              "Repository snapshot expired. Restart from the first page.",
          };
        } else if (message === "repository snapshot too large") {
          repositoryErrors = {
            ...repositoryErrors,
            [jobId]:
              "This repository list exceeds the 50,000-row repository detail limit; no rows were loaded.",
          };
        } else {
          repositoryErrors = { ...repositoryErrors, [jobId]: message };
        }
      }
    } finally {
      if (ownsRequest()) {
        repositoryLoading = { ...repositoryLoading, [jobId]: false };
      }
    }
  }
  function repositoryFailure(detail: RepositoryDetail) {
    const failure = detail.failure;
    if (!failure) return "No failure recorded";
    return [
      failure.category.replaceAll("_", " "),
      failure.httpStatus ? `HTTP ${failure.httpStatus}` : "",
      failure.stage,
      failure.code?.replaceAll("_", " ") ?? "",
    ]
      .filter(Boolean)
      .join(" · ");
  }
  function diagnosticReason(job: Job) {
    return job.diagnostics.reason?.replaceAll("_", " ") ?? "";
  }
  function jobStatusReason(job: Job) {
    const reason = diagnosticReason(job);
    if (["failed", "incomplete"].includes(job.state) && job.lastFailure) {
      return inventoryFailureReason(job.lastFailure);
    }
    if (["pending", "running"].includes(job.state)) {
      if (job.diagnostics.pdsCooldownUntil) {
        return `Paused — PDS cooldown until ${timeLabel(job.diagnostics.pdsCooldownUntil)}.`;
      }
      if (job.diagnostics.retryAt && job.diagnostics.execution === "waiting") {
        return `Waiting for repository retry until ${timeLabel(job.diagnostics.retryAt)}.`;
      }
      if (reason) return `Reason: ${reason}`;
      if (job.state === "running") {
        return job.totalReposKnown
          ? "Processing repositories."
          : "Listing repositories from the PDS.";
      }
      return "Queued.";
    }
    if (job.state === "complete") return "All repositories processed.";
    if (job.state === "canceled") return "Canceled.";
    return reason ? `Reason: ${reason}` : "";
  }
</script>

{#if screen === "jobs"}
  <div class="intro">
    <p class="eyebrow">Jetstream · historical recovery</p>
    <h1>Backfill jobs</h1>
    <p class="lede">
      Selected-collection backfill fills the enabled collections for a source.
      Quota recovery catches up accounts after an account-limit increase. Each
      job inventories active repositories directly from the PDS, so progress is
      job-wide, not measured per collection.
    </p>
  </div>
  <div class="notice">
    <p>
      Diagnostics describe current execution, not historical completeness.
      <strong>Viewing never retries work.</strong> Retry is an explicit audited
      action: completed repositories are not processed again; incomplete jobs
      resume eligible work; failed jobs list repositories again.
    </p>
  </div>
  <form
    class="inline-form"
    onsubmit={(e) => {
      e.preventDefault();
      void submit({ kind: "job", pds, reason });
    }}
  >
    <div class="field grow">
      <label for="job-pds">Enabled PDS origin</label><input
        id="job-pds"
        type="url"
        bind:value={pds}
        required
        placeholder="https://pds.example"
      />
    </div>
    <div class="field">
      <label for="job-reason">Purpose</label><select
        id="job-reason"
        bind:value={reason}
        ><option value="backfill">Selected-collection backfill</option><option
          value="quota_recovery">Quota recovery</option
        ></select
      >
    </div>
    <button class="primary" disabled={busy}>Queue backfill</button>
  </form>
  <div class="list-bar">
    <nav class="filters" aria-label="Filter jobs by status">
      {#each ["", ...jobStateOptions] as const as state}<a
          href={filterHref(state)}
          aria-current={state === stateFilter ? "true" : undefined}
          >{state ? jobStateLabels[state] : "All"}</a
        >{/each}
    </nav>
    <div class="sort-note">
      <svg viewBox="0 0 16 16" aria-hidden="true">
        <path
          d="M8 2.5v11M4.5 10 8 13.5 11.5 10"
          fill="none"
          stroke="currentColor"
          stroke-width="1.4"
          stroke-linecap="round"
          stroke-linejoin="round"
        />
      </svg>
      <span
        ><strong>Latest runs first</strong> · newest of last progress and last
        failure; creation time is the fallback; ascending job ID breaks
        ties</span
      >
    </div>
  </div>
  <div class="list-heading">
    <h2>Jobs</h2>
    <span class="count"
      >{jobs.length}
      {jobs.length === 1 ? "job" : "jobs"} · ordered by latest run</span
    >
  </div>
  <!-- svelte-ignore a11y_no_noninteractive_tabindex (Scrollable tables need keyboard access; verified with axe and Chromium.) -->
  <div
    class="table-wrap"
    role="region"
    aria-label="Scrollable results"
    tabindex="0"
  >
    <table>
      <caption class="sr-only">Backfill jobs ordered by latest run</caption>
      <thead
        ><tr
          ><th>PDS / job id / Latest run</th><th>Backfill target</th><th
            >Backfill summary</th
          ><th>Status</th><th>Actions</th></tr
        ></thead
      >
      <tbody
        >{#each jobs as job}{@const currentJob =
            repositoryJobs[job.id] ?? job}{@const latestRun =
            latestRunAt(currentJob)}<tr class="job-row">
            <td>
              <div class="job-cell">
                <span class="pds">{currentJob.pds}</span>
                <span class="job-id"><span class="mono"
                    >{currentJob.id}</span
                  ></span>
                <span class="row-meta"
                  ><strong>Latest run</strong>
                  {#if latestRun}<time datetime={latestRun}
                      >{timeLabel(latestRun)}</time
                    >{:else}Not recorded{/if}</span
                >
              </div>
            </td>
            <td>
              <div class="target">
                <span class="target-purpose">{jobPurpose(currentJob)}</span>
                <CollectionSummary
                  collections={currentJob.policy.collections}
                />
              </div>
            </td>
            <td>
              <BackfillSummary
                variant="summary"
                showState={false}
                showDisclosure={false}
                acquisition={currentJob.acquisition}
                context={currentJob}
                label={currentJob.pds}
              />
            </td>
            <td>
              <div class="status-cell">
                <State value={currentJob.state} />
                {#if jobStatusReason(currentJob)}<p class="reason-line">
                    {jobStatusReason(currentJob)}
                  </p>{/if}
                <button
                  type="button"
                  class="disclosure"
                  aria-expanded={openEvidenceJob === currentJob.id}
                  aria-controls={`acq-details-${currentJob.id}`}
                  aria-label={`${openEvidenceJob === currentJob.id ? "Hide details" : "Details"} for ${currentJob.pds}`}
                  onclick={() => toggleEvidence(currentJob.id)}
                >
                  <span class="disclosure-label"
                    >{openEvidenceJob === currentJob.id
                      ? "Hide details"
                      : "Details"}</span
                  ><span class="sr-only"> for {currentJob.pds}</span>
                  <svg class="chevron" viewBox="0 0 12 12" aria-hidden="true">
                    <path
                      d="M2.5 4.5 6 8l3.5-3.5"
                      fill="none"
                      stroke="currentColor"
                      stroke-width="1.5"
                      stroke-linecap="round"
                      stroke-linejoin="round"
                    />
                  </svg>
                </button>
              </div>
            </td>
            <td>
              <div class="actions row-actions">
                <button
                  disabled={!currentJob.totalReposKnown ||
                    currentJob.diagnostics.unresolvedRepos === undefined ||
                    currentJob.diagnostics.unresolvedRepos === 0}
                  aria-expanded={openRepositoryJob === currentJob.id}
                  onclick={() => void toggleRepositories(currentJob)}
                  >{!currentJob.totalReposKnown ||
                  currentJob.diagnostics.unresolvedRepos === undefined
                    ? "Repository list unavailable"
                    : openRepositoryJob === currentJob.id
                      ? "Hide repository details"
                      : `View unresolved repositories (${currentJob.diagnostics.unresolvedRepos})`}</button
                >
                {#if ["pending", "running"].includes(currentJob.state)}<button
                    disabled={busy}
                    onclick={() => jobAction(currentJob.id, "cancel")}
                    >Cancel job</button
                  >{:else if ["incomplete", "failed", "canceled"].includes(currentJob.state)}<button
                    disabled={busy}
                    onclick={() => jobAction(currentJob.id, "retry")}
                    >Retry job</button
                  >{/if}
              </div>
            </td>
          </tr>
          {#if openEvidenceJob === currentJob.id}<tr class="evidence-row"
              ><td colspan="5">
                <BackfillSummary
                  variant="details"
                  acquisition={currentJob.acquisition}
                  context={currentJob}
                  history="Unknown"
                  live="Unknown"
                  expanded={true}
                  controls={`acq-details-${currentJob.id}`}
                  ontoggle={() => toggleEvidence(currentJob.id)}
                  label={currentJob.pds}
                />
              </td></tr
            >{/if}{#if openRepositoryJob === currentJob.id}<tr
              ><td colspan="5">
                <section
                  id={`repository-details-${currentJob.id}`}
                  aria-label={`Unresolved repositories for ${currentJob.pds}`}
                >
                  <h3>Unresolved repositories</h3>
                  {#if repositoryLoading[currentJob.id] && !repositoryPages[currentJob.id]?.repositories.length}<p
                      role="status"
                    >
                      Loading repository details…
                    </p>
                  {:else if repositoryErrors[currentJob.id]}<p role="alert">
                      {repositoryErrors[currentJob.id]}
                    </p>
                    {#if repositoryErrors[currentJob.id].startsWith("Repository snapshot expired")}<button
                        onclick={() => void loadRepositories(currentJob.id)}
                        >Restart repository details</button
                      >{:else if !repositoryErrors[currentJob.id].startsWith("This repository list exceeds")}<button
                        onclick={() => void loadRepositories(currentJob.id)}
                        >Retry loading details</button
                      >{/if}
                  {:else if repositoryPages[currentJob.id]?.repositories.length}
                    <div
                      class="table-wrap"
                      role="region"
                      aria-label={`Repository details for ${currentJob.pds}`}
                      tabindex="0"
                    >
                      <table>
                        <caption
                          >Repositories not yet completed for {currentJob.pds}</caption
                        >
                        <thead
                          ><tr
                            ><th>DID</th><th>Listed revision</th><th
                              >Repository state</th
                            ><th>Retry attempts</th><th>Failure / next retry</th
                            ></tr
                          ></thead
                        >
                        <tbody
                          >{#each repositoryPages[currentJob.id].repositories as detail (detail.did)}<tr
                            >
                              <td>{detail.did}</td><td
                                >{detail.listedRevision}</td
                              ><td>{detail.state.replaceAll("_", " ")}</td>
                              <td
                                >{detail.attempts} of {currentJob.diagnostics
                                  .maxRepositoryAttempts} in this job/repository cycle</td
                              >
                              <td
                                >{repositoryFailure(
                                  detail,
                                )}{#if detail.failure}<small
                                    >Last failure: {recordedTime(
                                      detail.failedAt,
                                    )}</small
                                  >{/if}{#if detail.retryAt}<small
                                    >Retry deadline: {timeLabel(
                                      detail.retryAt,
                                    )}</small
                                  >{/if}</td
                              >
                            </tr>{/each}</tbody
                        >
                      </table>
                    </div>
                    {#if repositoryPages[currentJob.id].nextCursor}<button
                        disabled={repositoryLoading[currentJob.id]}
                        onclick={() =>
                          void loadRepositories(currentJob.id, true)}
                        >Load more repositories</button
                      >{/if}
                    {#if repositoryLoading[currentJob.id]}<p role="status">
                        Loading more repositories…
                      </p>{/if}
                  {:else}<p>
                      No unfinished repositories in the saved repository list.
                    </p>{/if}
                  {#if ["incomplete", "failed", "canceled"].includes(currentJob.state)}<p
                    >
                      Work is stopped. Use the explicit Retry action only when
                      you want Jetstream to resume eligible work.
                    </p>{/if}
                </section>
              </td></tr
            >{/if}
        {:else}<tr
            ><td colspan="5" class="empty"
              >{#if stateFilter}No {jobStateLabels[stateFilter].toLowerCase()} jobs
                on this page.
                <a href={filterHref("")}>Show all statuses</a>{:else}No jobs on
                this page. Submit a backfill for an enabled source.{/if}</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
  <p class="sort-note sort-footnote">
    <svg viewBox="0 0 16 16" aria-hidden="true">
      <path
        d="M8 2.5v11M4.5 10 8 13.5 11.5 10"
        fill="none"
        stroke="currentColor"
        stroke-width="1.4"
        stroke-linecap="round"
        stroke-linejoin="round"
      />
    </svg>
    <span
      >Order key: latest run = newest of last progress and last failure,
      falling back to creation time when neither exists; ascending job ID
      breaks ties. Opening a row never starts work.</span
    >
  </p>
{:else if screen === "coverage"}
  <div class="intro">
    <p class="eyebrow">Retention status</p>
    <h1>Collection coverage</h1>
    <p class="lede">
      Coverage is grouped by PDS. Backfill progress is job-wide, so it appears
      once per source, not once per collection. History and live freshness are
      measured separately and stay unknown until recorded.
    </p>
  </div>
  <div class="notice">
    <p>
      PDS at the time of collection is <strong>Unknown</strong> when archived
      events do not preserve which PDS supplied older records. That does not
      change the current PDS coverage shown below; it means the UI must not
      claim complete historical provenance.
    </p>
  </div>
  {#if coverage}
    <section class="aggregate" aria-label="All enabled sources current policy">
      <div class="aggregate-main">
        <h2>All enabled sources · current policy</h2>
        <State value={coverage.aggregate?.state ?? "unknown"} />
      </div>
      <div class="aggregate-meta">
        <span
          ><strong>{coverage.aggregate?.enabledSources ?? "Unknown"}</strong>
          enabled sources</span
        >
        <span
          >Policy revision
          <strong
            >{coverage.aggregate?.policy?.revision ??
              coverage.policy?.revision ??
              "Not recorded"}</strong
          ></span
        >
        <span
          >Snapshot scope: {coverage.scope?.replaceAll("_", " ") ??
            "Unknown"}</span
        >
      </div>
    </section>
  {:else}<p class="empty">Current-policy aggregate unavailable.</p>{/if}
  <div class="list-heading">
    <h2>By PDS</h2>
    <span class="count"
      >One summary per source · collections and details collapse</span
    >
  </div>
  <section class="coverage-groups" aria-label="Coverage by PDS">
    {#each coverageGroups(coverage) as group}{@const latestRun =
        latestRunAt(group.item)}{@const coverageState =
        group.item.acquisition?.state ??
        group.item.state ??
        "unknown"}<article
        class="coverage-card"
        aria-label={`Coverage for ${group.pds}`}
      >
        <div class="coverage-head">
          <div>
            <div class="pds">{group.pds}</div>
            <p class="meta">
              Policy revision {group.item.policy.revision} · Source revision
              {group.item.sourceRevision} · Matching job{#if group.item.matchingJob && group.item.jobId}
                <span class="mono">{group.item.jobId}</span>{:else}No{/if}
            </p>
          </div>
          <div class="coverage-head-right">
            <span class="latest-run"
              ><strong>Latest run</strong>
              {#if latestRun}<time datetime={latestRun}
                  >{timeLabel(latestRun)}</time
                >{:else}Not recorded{/if}</span
            >
            <State value={coverageState} />
          </div>
        </div>
        <div class="coverage-summary">
          <BackfillSummary
            variant="summary"
            showState={false}
            showDisclosure={false}
            acquisition={group.item.acquisition}
            context={group.item.matchingJob ? group.item : null}
            policyRevision={group.item.policy.revision}
            label={group.pds}
          />
        </div>
        <div class="coverage-facts">
          <span
            >Current-state coverage
            <strong><State value={coverageState} /></strong></span
          >
          <span
            >History
            <strong
              ><State value={stateLabel(group.item.history?.state)} /></strong
            ></span
          >
          <span
            >Live freshness
            <strong
              ><State value={stateLabel(group.item.live?.state)} /></strong
            ></span
          >
        </div>
        <div class="coverage-disclosures">
          <CollectionSummary collections={group.collections} />
          <details class="details-disclosure">
            <summary
              >Details
              <svg class="chev" viewBox="0 0 12 12" aria-hidden="true">
                <path
                  d="M2.5 4.5 6 8l3.5-3.5"
                  fill="none"
                  stroke="currentColor"
                  stroke-width="1.5"
                  stroke-linecap="round"
                  stroke-linejoin="round"
                />
              </svg>
            </summary>
            <BackfillSummary
              variant="details"
              showDisclosure={false}
              showHead={false}
              acquisition={group.item.acquisition}
              context={group.item.matchingJob ? group.item : null}
              history={group.item.history?.state ?? "Unknown"}
              live={group.item.live?.state ?? "Unknown"}
              policyRevision={group.item.policy.revision}
              label={group.pds}
            />
          </details>
        </div>
      </article>
    {:else}
      <p class="empty">
        No coverage results on this page. Configured sources without a backfill
        result have unknown coverage.
      </p>
    {/each}
  </section>
  <p class="sort-note sort-footnote">
    <span
      >Configured sources without a backfill result have unknown coverage.
      <a href="/sources">Manage PDS sources</a></span
    >
  </p>
{:else if screen === "audit"}
  <div class="intro">
    <p class="eyebrow">Activity record</p>
    <h1>Audit Log</h1>
    <p>
      Requested changes and actor-attributed audit events in one place. Actor
      handles are shown first; hover or focus the handle to see the DID.
    </p>
  </div>
  <p class="sr-only" role="status">{copyStatus}</p>
  <!-- svelte-ignore a11y_no_noninteractive_tabindex (Scrollable tables need keyboard access; verified with axe and Chromium.) -->
  <div
    class="table-wrap"
    role="region"
    aria-label="Requested changes"
    tabindex="0"
  >
    <table>
      <caption>Requested changes</caption><thead
        ><tr
          ><th>Requested change</th><th>Actor / time</th><th>Status</th><th
            >Actions</th
          ></tr
        ></thead
      ><tbody
        >{#each changes as change}<tr
            ><td>{target(change.command)}<small>{change.id}</small></td><td
              ><span title={change.actor} tabindex="0"
                >{actorLabel(change)}</span
              >
              <button
                class="text-button"
                aria-label={`Copy DID for ${actorLabel(change)}`}
                onclick={() => copy(change)}>Copy DID</button
              ><small>{new Date(change.createdAt).toLocaleString()}</small></td
            ><td
              ><State value={change.state} /><small
                >{change.error?.replaceAll("_", " ") ?? ""}</small
              ></td
            ><td
              >{#if change.state === "requested"}<button
                  disabled={busy}
                  onclick={() => action(change.id, "cancel")}
                  >Cancel change</button
                >{:else if ["failed", "incomplete"].includes(change.state)}<button
                  disabled={busy}
                  onclick={() => action(change.id, "retry")}
                  >Retry change</button
                >{:else}—{/if}</td
            ></tr
          >{:else}<tr
            ><td colspan="4" class="empty"
              >No requested changes on this page.</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
  {#if hasMoreChanges}<button disabled={busy} onclick={moreChanges}
      >Load more requested changes</button
    >{/if}
  <!-- svelte-ignore a11y_no_noninteractive_tabindex (Scrollable tables need keyboard access; verified with axe and Chromium.) -->
  <div class="table-wrap" role="region" aria-label="Audit history" tabindex="0">
    <table>
      <caption>Audit history</caption><thead
        ><tr
          ><th>Time</th><th>Actor</th><th>Event</th><th>Operation / result</th
          ></tr
        ></thead
      ><tbody
        >{#each audit as event}<tr
            ><td>{new Date(event.time).toLocaleString()}</td><td
              ><span title={event.actor} tabindex="0">{actorLabel(event)}</span>
              <button
                class="text-button"
                aria-label={`Copy DID for ${actorLabel(event)}`}
                onclick={() => copy(event)}>Copy DID</button
              ></td
            ><td><State value={event.action} /></td><td
              >{event.operation ?? "Access change"}<small
                >{String(event.detail.error ?? event.detail.did ?? "")}</small
              ></td
            ></tr
          >{:else}<tr
            ><td colspan="4" class="empty">No audit events on this page.</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
  {#if hasMoreAudit}<button disabled={busy} onclick={moreAudit}
      >Load more audit history</button
    >{/if}
{/if}

<style>
  .sr-only {
    position: absolute;
    left: 0;
    top: 0;
    width: 1px;
    height: 1px;
    padding: 0;
    margin: -1px;
    overflow: hidden;
    clip: rect(0, 0, 0, 0);
    white-space: nowrap;
    border: 0;
  }
</style>
