<script lang="ts">
  import State from "./State.svelte";
  import {
    inventoryFailure,
    latestRunAt,
    recordedTime,
    recordedTimestamp,
    timeLabel,
    type JobFailureLike,
  } from "./backfill";
  import type { Acquisition } from "./api";

  type JobContext = {
    pds?: string;
    state?: string;
    policy?: { revision: number };
    createdAt?: string | null;
    lastProgressAt?: string | null;
    lastFailure?: JobFailureLike | null;
    errorCode?: string;
    completedRepos?: number | null;
    totalRepos?: number | null;
    totalReposKnown?: boolean;
    attempts?: number;
    diagnostics?: {
      execution?: string;
      reason?: string;
      retryAt?: string;
      pdsCooldownUntil?: string;
      unresolvedRepos?: number;
      retryingRepos?: number;
      maxRepositoryAttempts?: number;
    } | null;
  };

  export let acquisition: Acquisition | null | undefined;
  export let context: JobContext | null | undefined = null;
  export let history: string | null | undefined = undefined;
  export let live: string | null | undefined = undefined;
  export let variant: "summary" | "details" = "details";
  export let expanded = false;
  export let controls: string | undefined = undefined;
  export let ontoggle: (() => void) | undefined = undefined;
  export let showDisclosure = true;
  export let showHead = true;
  export let showState = true;
  export let policyRevision: number | undefined = undefined;
  export let label = "";

  const counters = [
    ["initialInventory", "Initial inventory"],
    ["scanned", "Repositories scanned"],
    ["matching", "Matching repositories"],
    ["noMatch", "No-match repositories"],
    ["unresolved", "Unresolved repositories"],
    ["attributableRecords", "Attributable records"],
  ] as const;
  const summaryCounters = [
    ["matching", "Matching"],
    ["noMatch", "No-match"],
    ["unresolved", "Unresolved"],
    ["attributableRecords", "Attributable records"],
  ] as const;

  function isKnown(count: number | null | undefined): count is number {
    return typeof count === "number" && Number.isFinite(count);
  }
  function value(count: number | null | undefined) {
    return isKnown(count) ? count.toLocaleString() : "—";
  }
  function labelValue(text: string) {
    return text.replaceAll("_", " ");
  }
  function stateLabel(text: string | null | undefined) {
    const normalized = text?.replaceAll("_", " ");
    if (!normalized) return "Unknown";
    return `${normalized[0].toUpperCase()}${normalized.slice(1)}`;
  }
  function progressLabel(ctx: JobContext) {
    if (!ctx.totalReposKnown || ctx.totalRepos == null) {
      return ctx.state === "running"
        ? "Listing repositories on the PDS; total not known yet"
        : "Repository list unavailable; total unknown";
    }
    const completed = value(ctx.completedRepos);
    const total = value(ctx.totalRepos);
    return `${completed} of ${total} repositories processed`;
  }

  $: state = acquisition?.state ?? context?.state ?? "unknown";
  $: hasKnownCounters =
    !!acquisition &&
    counters.some(([key]) => isKnown(acquisition?.counts?.[key]));
  $: hasUnrecordedSummaryCounter =
    !hasKnownCounters ||
    summaryCounters.some(([key]) => !isKnown(acquisition?.counts?.[key]));
  $: stateCopy = !acquisition
    ? "Backfill summary not recorded."
    : hasKnownCounters
      ? ""
      : "Backfill summary not recorded yet.";
  $: unresolvedRepos = context?.diagnostics?.unresolvedRepos;
  $: showUnresolvedWarning = isKnown(unresolvedRepos) && unresolvedRepos > 0;
  $: retryingRepos = context?.diagnostics?.retryingRepos;
  $: showRetrying = isKnown(retryingRepos) && retryingRepos > 0;
  $: showProgressBar =
    context?.totalReposKnown === true &&
    isKnown(context.totalRepos) &&
    context.totalRepos > 0 &&
    isKnown(context.completedRepos);
  $: progressPercent = showProgressBar
    ? Math.max(
        0,
        Math.min(
          100,
          ((context?.completedRepos ?? 0) / (context?.totalRepos ?? 1)) * 100,
        ),
      )
    : 0;
  $: failureCategory = acquisition?.diagnostics?.failureCategory
    ? labelValue(acquisition.diagnostics.failureCategory)
    : "Not recorded";
  $: currentLastProgress =
    context?.lastProgressAt ?? acquisition?.diagnostics?.lastProgressAt;
  $: lastProgress = recordedTime(currentLastProgress);
  $: jobAttempts = context
    ? (isKnown(context.attempts)
        ? context.attempts
        : acquisition?.diagnostics?.attempts)
    : undefined;
  $: jobRunsValue = isKnown(jobAttempts)
    ? jobAttempts.toLocaleString()
    : "Not recorded";
  $: retryAction = acquisition?.diagnostics?.retryAction
    ? acquisition.diagnostics.retryAction === "explicit_retry"
      ? "Explicit retry required"
      : labelValue(acquisition.diagnostics.retryAction)
    : "";
  $: historyValue = stateLabel(history);
  $: liveValue = stateLabel(live);
  $: unresolvedContext = isKnown(unresolvedRepos)
    ? unresolvedRepos.toLocaleString()
    : "Not recorded";
  $: retryingContext = isKnown(retryingRepos)
    ? retryingRepos.toLocaleString()
    : "Not recorded";
  $: execution = context?.diagnostics?.execution
    ? labelValue(context.diagnostics.execution)
    : context?.state
      ? labelValue(context.state)
      : acquisition?.state
        ? labelValue(acquisition.state)
        : "Not recorded";
  $: latestRun = latestRunAt({
    lastProgressAt: currentLastProgress,
    lastFailure: context?.lastFailure,
    createdAt: context?.createdAt,
  });
  $: latestRunText = latestRun ? timeLabel(latestRun) : "Not recorded";
  $: createdTimestamp = recordedTimestamp(context?.createdAt);
  $: createdText = recordedTime(createdTimestamp);
  $: retryAt =
    acquisition?.diagnostics?.retryAt ?? context?.diagnostics?.retryAt;
  $: pdsCooldownUntil =
    acquisition?.diagnostics?.pdsCooldownUntil ??
    context?.diagnostics?.pdsCooldownUntil;
  $: waitReason = acquisition?.diagnostics?.waitReason
    ? labelValue(acquisition.diagnostics.waitReason)
    : "";
  $: policyRevisionValue =
    context?.policy?.revision ?? policyRevision ?? undefined;
  $: maxRepositoryAttempts = context?.diagnostics?.maxRepositoryAttempts;
  $: lastFailureText = context?.lastFailure
    ? inventoryFailure(context.lastFailure)
    : "Not recorded";
  $: lastFailureDetail = context?.lastFailure
    ? `Failed at ${recordedTime(context.lastFailure.failedAt)}${context.lastFailure.stage ? ` · stage ${context.lastFailure.stage}` : ""}`
    : "";
  $: errorCode = context?.errorCode || "Not recorded";

</script>

{#if variant === "summary"}
  <div class="acq">
    {#if showState || (showDisclosure && controls && ontoggle)}
      <div class="summary-line">
        {#if showState}<State value={state} />{/if}
        {#if showDisclosure && controls && ontoggle}
          <button
            type="button"
            class="disclosure"
            aria-expanded={expanded}
            aria-controls={controls}
            aria-label={`${expanded ? "Hide details" : "Details"}${label ? ` for ${label}` : ""}`}
            onclick={ontoggle}
          >
            <span class="disclosure-label"
              >{expanded ? "Hide details" : "Details"}</span
            >{#if label}<span class="sr-only"> for {label}</span>{/if}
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
        {/if}
      </div>
    {/if}
    {#if stateCopy}
      <p class="summary-missing"><strong>{stateCopy}</strong> Counters are not zero.</p>
    {/if}
    {#if context}
      {#if showProgressBar}
        <div class="progress-wrap">
          <div class="summary-line">
            <span class="scope-tag">Job-wide progress</span>
          </div>
          <div
            class="progress-track"
            role="progressbar"
            aria-label="Repositories processed"
            aria-valuemin="0"
            aria-valuemax={context.totalRepos ?? 0}
            aria-valuenow={context.completedRepos ?? 0}
          >
            <span class="progress-fill" style={`width: ${progressPercent}%`}
            ></span>
          </div>
          <p class="progress-text">{progressLabel(context)}</p>
        </div>
      {:else}
        <div class="progress-wrap">
          <div class="summary-line"><span class="scope-tag">Job-wide</span></div>
          <p class="progress-text subdued">{progressLabel(context)}</p>
        </div>
      {/if}
    {:else if !stateCopy}
      <div class="summary-line"><span class="scope-tag">Job-wide</span></div>
    {/if}
    <dl class="mini-figures">
      {#each summaryCounters as [key, name] (key)}
        <div>
          <dt>{name}</dt>
          <dd class:missing={!isKnown(acquisition?.counts?.[key])}
            >{value(acquisition?.counts?.[key])}</dd
          >
        </div>
      {/each}
    </dl>
    {#if hasKnownCounters && hasUnrecordedSummaryCounter}
      <p class="summary-missing">Some counters were not recorded.</p>
    {/if}
    {#if showUnresolvedWarning || showRetrying}
      <ul class="facts">
        {#if showUnresolvedWarning}
          <li class="warn-fact">
            <svg viewBox="0 0 16 16" aria-hidden="true">
              <path
                d="M8 1.5 14.5 13.5H1.5L8 1.5Z"
                fill="none"
                stroke="currentColor"
                stroke-width="1.4"
              />
              <path
                d="M8 6v3.4"
                stroke="currentColor"
                stroke-width="1.4"
                stroke-linecap="round"
              />
              <circle cx="8" cy="11.4" r=".8" fill="currentColor" />
            </svg>
            {unresolvedRepos} repositories unresolved
          </li>
        {/if}
        {#if showRetrying}
          <li>{retryingRepos} waiting for retry</li>
        {/if}
      </ul>
    {/if}
  </div>
{:else}
  <section
    class="evidence-panel"
    id={controls}
    aria-label={`Backfill summary details${label ? ` for ${label}` : ""}`}
  >
    {#if showHead}
      <div class="evidence-head">
        <div>
          <p class="eyebrow">Backfill summary details</p>
          <h3>{label || "Current backfill"}</h3>
        </div>
        <div class="evidence-head-actions">
          <State value={state} />
          {#if showDisclosure && controls && ontoggle}
            <button
              type="button"
              class="disclosure"
              aria-expanded={expanded}
              aria-controls={controls}
              aria-label={`Hide details${label ? ` for ${label}` : ""}`}
              onclick={ontoggle}
            >
              <span class="disclosure-label">Hide details</span
              >{#if label}<span class="sr-only"> for {label}</span>{/if}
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
          {/if}
        </div>
      </div>
    {/if}
    <div class="detail-grid" class:no-job-context={!context}>
      <div class="detail-block">
        <div class="block-heading">
          <h4>Counters</h4>
          <span class="scope-label">Progress scope: job inventory</span>
        </div>
        {#if !acquisition}
          <p class="evidence-callout">
            <strong>Backfill summary not returned.</strong> Jetstream recorded
            job progress and repository diagnostics, but no current backfill
            counters for this job. Every counter below is
            <em>—</em> (not recorded), not zero.
          </p>
        {:else if !hasKnownCounters}
          <p class="evidence-callout">
            <strong>Backfill summary not recorded yet.</strong> Jetstream has
            not recorded durable current backfill counters for this job. Every
            counter below is <em>—</em> (not recorded), not zero.
          </p>
        {/if}
        <p class="detail-note">
          Counters cover the job's whole repository inventory, not individual
          collections. <span class="missing">—</span> is not recorded;
          <strong>0</strong> is a measured zero.
        </p>
        <dl class="count-grid">
          {#each counters as [key, name] (key)}
            {@const known = isKnown(acquisition?.counts?.[key])}
            <div>
              <dt>{name}</dt>
              <dd class:unknown-value={!known}
                >{value(acquisition?.counts?.[key])}{#if !known}<span
                    class="field-help">Not recorded</span
                  >{/if}</dd
              >
            </div>
          {/each}
        </dl>
        {#if isKnown(acquisition?.counts?.noMatch)}
          <p class="detail-note">
            No-match repositories are successfully scanned repositories with no
            selected records.
          </p>
        {/if}
      </div>
      <div class="detail-block">
        <h4>Run &amp; retry</h4>
        <p class="detail-note">
          Diagnostics describe current execution, not historical completeness.
        </p>
        <dl class="field-list">
          <div>
            <dt>Execution</dt>
            <dd>{execution}</dd>
          </div>
          <div>
            <dt>Latest run</dt>
            <dd class:unknown-value={latestRunText === "Not recorded"}
              >{#if latestRun}<time datetime={latestRun}>{latestRunText}</time
                >{:else}Not recorded{/if}</dd
            >
          </div>
          {#if context}
            <div>
              <dt>Created</dt>
              <dd class:unknown-value={!createdTimestamp}
                >{#if createdTimestamp}<time datetime={createdTimestamp}
                    >{createdText}</time
                  >{:else}Not recorded{/if}</dd
              >
            </div>
          {/if}
          <div>
            <dt>Last progress</dt>
            <dd class:unknown-value={lastProgress === "Not recorded"}
              >{lastProgress}</dd
            >
          </div>
          <div>
            <dt>Job runs</dt>
            <dd class:unknown-value={jobRunsValue === "Not recorded"}
              >{jobRunsValue}{#if jobRunsValue !== "Not recorded"}<span
                  class="field-help"
                  >Counts scheduler runs, not repository download attempts.</span
                >{/if}</dd
            >
          </div>
          {#if context?.diagnostics?.reason}
            <div>
              <dt>Reason</dt>
              <dd>{labelValue(context.diagnostics.reason)}</dd>
            </div>
          {/if}
          {#if retryAt}
            <div>
              <dt>Next repository retry</dt>
              <dd>{timeLabel(retryAt)}</dd>
            </div>
          {/if}
          {#if pdsCooldownUntil}
            <div>
              <dt>PDS cooldown until</dt>
              <dd>{timeLabel(pdsCooldownUntil)}</dd>
            </div>
          {/if}
          {#if context}
            <div>
              <dt>Repositories with retry state</dt>
              <dd class:unknown-value={retryingContext === "Not recorded"}
                >{retryingContext}</dd
              >
            </div>
          {/if}
          {#if isKnown(maxRepositoryAttempts)}
            <div>
              <dt>Max repository attempts</dt>
              <dd>
                {maxRepositoryAttempts}
                <span class="field-help"
                  >Up to {maxRepositoryAttempts} attempts per repository in
                  this job/repository cycle.</span
                >
              </dd>
            </div>
          {/if}
          <div>
            <dt>Last failure</dt>
            <dd class:unknown-value={lastFailureText === "Not recorded"}
              >{lastFailureText}{#if lastFailureDetail}<span
                  class="field-help">{lastFailureDetail}</span
                >{/if}</dd
            >
          </div>
          <div>
            <dt>Failure category</dt>
            <dd class:unknown-value={failureCategory === "Not recorded"}
              >{failureCategory}</dd
            >
          </div>
          {#if acquisition?.diagnostics?.affectedRepository}
            <div>
              <dt>Affected repository</dt>
              <dd>{acquisition.diagnostics.affectedRepository}</dd>
            </div>
          {/if}
          {#if retryAction}
            <div>
              <dt>Retry action</dt>
              <dd>{retryAction}</dd>
            </div>
          {/if}
          {#if waitReason}
            <div>
              <dt>Wait reason</dt>
              <dd>{waitReason}</dd>
            </div>
          {/if}
          <div>
            <dt>Error code</dt>
            <dd class:unknown-value={errorCode === "Not recorded"}
              >{#if errorCode === "Not recorded"}Not recorded{:else}<code
                    >{errorCode}</code
                  >{/if}</dd
            >
          </div>
        </dl>
        {#if acquisition?.state === "retry_waiting" && !retryAt && !pdsCooldownUntil}
          <p class="detail-note">Waiting; timing unknown.</p>
        {/if}
      </div>
      <div class="detail-block">
        <h4>Coverage &amp; limits</h4>
        <dl class="field-list">
          <div>
            <dt>Current-state coverage</dt>
            <dd><State value={state} /></dd>
          </div>
          <div>
            <dt>Policy revision</dt>
            <dd class:unknown-value={policyRevisionValue === undefined}
              >{policyRevisionValue ?? "Not recorded"}</dd
            >
          </div>
          <div>
            <dt>Progress measurement</dt>
            <dd>
              Job-wide only
              <span class="field-help">Not measured per collection.</span>
            </dd>
          </div>
        </dl>
        <h4 class="spaced-heading">History and live freshness</h4>
        <dl class="field-list">
          <div>
            <dt>History</dt>
            <dd><State value={historyValue} /></dd>
          </div>
          <div>
            <dt>Live freshness</dt>
            <dd><State value={liveValue} /></dd>
          </div>
        </dl>
        <p class="detail-note">
          Independently measured; a completed backfill does not establish
          either.
        </p>
      </div>
    </div>
  </section>
{/if}
