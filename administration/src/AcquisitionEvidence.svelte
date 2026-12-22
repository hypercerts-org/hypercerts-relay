<script lang="ts">
  import State from "./State.svelte";
  import type { Acquisition } from "./api";

  type JobContext = {
    completedRepos?: number | null;
    totalRepos?: number | null;
    totalReposKnown?: boolean;
    attempts?: number;
    lastProgressAt?: string | null;
    state?: string;
    diagnostics?: {
      unresolvedRepos?: number;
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
  export let label = "";

  const counters = [
    ["initialInventory", "Initial inventory"],
    ["scanned", "Verified scanned"],
    ["matching", "Matching repositories"],
    ["noMatch", "Successful no-match repositories"],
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
    return isKnown(count) ? count.toLocaleString() : "Unknown";
  }
  function timestamp(time: string | null | undefined) {
    if (!time) return "Unknown";
    const date = new Date(time);
    return Number.isNaN(date.getTime()) ? "Unknown" : date.toLocaleString();
  }
  function recordedTimestamp(time: string | null | undefined) {
    return time ? timestamp(time) : "Not recorded";
  }
  function labelValue(text: string) {
    return text.replaceAll("_", " ");
  }
  function progressLabel(ctx: JobContext) {
    if (!ctx.totalReposKnown || ctx.totalRepos == null) {
      return ctx.state === "running"
        ? "Listing repositories on the PDS; total not known yet"
        : "Repository list unavailable; total unknown";
    }
    const completed = isKnown(ctx.completedRepos)
      ? ctx.completedRepos.toLocaleString()
      : "Unknown";
    const total = isKnown(ctx.totalRepos)
      ? ctx.totalRepos.toLocaleString()
      : "Unknown";
    return `${completed} of ${total} repositories processed`;
  }

  $: state = acquisition?.state ?? "unknown";
  $: hasKnownCounters =
    !!acquisition &&
    counters.some(([key]) => isKnown(acquisition?.counts?.[key]));
  $: knownSummaryCounters = acquisition
    ? summaryCounters.filter(([key]) => isKnown(acquisition?.counts?.[key]))
    : [];
  $: stateCopy = !acquisition
    ? "Acquisition evidence not recorded"
    : hasKnownCounters
      ? ""
      : "Acquisition evidence not recorded yet";
  $: unresolvedRepos = context?.diagnostics?.unresolvedRepos;
  $: showUnresolvedWarning =
    isKnown(unresolvedRepos) &&
    unresolvedRepos > 0 &&
    !isKnown(acquisition?.counts?.unresolved);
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
    : "Unknown";
  $: acquisitionLastProgress = timestamp(
    acquisition?.diagnostics?.lastProgressAt,
  );
  $: acquisitionAttempts = value(acquisition?.diagnostics?.attempts);
  $: retryAction = acquisition?.diagnostics?.retryAction
    ? acquisition.diagnostics.retryAction === "explicit_retry"
      ? "Explicit retry required"
      : labelValue(acquisition.diagnostics.retryAction)
    : "";
  $: historyValue = history?.replaceAll("_", " ") || "Unknown";
  $: liveValue = live?.replaceAll("_", " ") || "Unknown";
  $: unresolvedContext = recordedValue(context?.diagnostics?.unresolvedRepos);
  $: jobAttempts = context?.attempts;

  function recordedValue(count: number | null | undefined) {
    return isKnown(count) ? count.toLocaleString() : "Not recorded";
  }
</script>

{#if variant === "summary"}
  <div class="acq">
    <div class="acq-top">
      <State value={state} />
      {#if showDisclosure && controls && ontoggle}
        <button
          type="button"
          class="disclosure"
          aria-expanded={expanded}
          aria-controls={controls}
          aria-label={`${expanded ? "Hide details" : "Details"}${label ? ` for ${label}` : ""}`}
          onclick={ontoggle}
        >
          <span class="disclosure-label">{expanded ? "Hide details" : "Details"}</span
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
    {#if stateCopy}<p class="acq-state-copy">{stateCopy}</p>{/if}
    {#if context}
      {#if showProgressBar}
        <div class="acq-progress">
          <div
            class="progress-track"
            role="progressbar"
            aria-label="Repositories processed"
            aria-valuemin="0"
            aria-valuemax={context.totalRepos ?? 0}
            aria-valuenow={context.completedRepos ?? 0}
          >
            <span
              class="progress-fill"
              style={`width: ${progressPercent}%`}
            ></span>
          </div>
          <p class="acq-progress-text">{progressLabel(context)}</p>
        </div>
      {:else}
        <p class="acq-progress-text subdued">{progressLabel(context)}</p>
      {/if}
    {/if}
    {#if knownSummaryCounters.length}
      <dl class="acq-figures">
        {#each knownSummaryCounters as [key, name] (key)}
          <div>
            <dt>{name}</dt>
            <dd>{value(acquisition?.counts?.[key])}</dd>
          </div>
        {/each}
      </dl>
    {/if}
    {#if showUnresolvedWarning || context?.lastProgressAt || (jobAttempts ?? 0) > 1}
      <ul class="acq-facts">
        {#if showUnresolvedWarning}
          <li class="acq-warning">
            <svg class="icon-warning" viewBox="0 0 16 16" aria-hidden="true">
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
        {#if context?.lastProgressAt}
          <li>
            <span
              >Last progress <time datetime={context.lastProgressAt}
                >{timestamp(context.lastProgressAt)}</time
              ></span
            >
          </li>
        {/if}
        {#if (jobAttempts ?? 0) > 1}
          <li>
            <span
              title="Counts scheduler runs, not repository download attempts."
              >{jobAttempts} job runs</span
            >
          </li>
        {/if}
      </ul>
    {/if}
  </div>
{:else}
  <section
    class="evidence-panel"
    id={controls}
    aria-label={`Acquisition evidence details${label ? ` for ${label}` : ""}`}
  >
    <div class="evidence-head">
      <div>
        <p class="eyebrow">Acquisition evidence details</p>
        <h3>Current-policy acquisition</h3>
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
    <div class="evidence-grid" class:no-job-context={!context}>
      <div class="evidence-block">
        <div class="block-heading">
          <h4>Counters</h4>
          <span class="scope-label">Progress scope: job inventory</span>
        </div>
        {#if !acquisition}
          <p class="evidence-callout">
            <strong>Acquisition evidence not returned.</strong> Jetstream recorded
            job progress and repository diagnostics, but no current-policy
            acquisition counters for this job. Every counter below is
            <em>Unknown</em> — not recorded, not zero.
          </p>
        {:else if !hasKnownCounters}
          <p class="evidence-callout">
            <strong>Acquisition evidence not recorded yet.</strong> Jetstream has
            not recorded durable current-policy counters for this job. Every
            counter below is <em>Unknown</em> — not recorded, not zero.
          </p>
        {/if}
        <p class="evidence-note">
          Counters cover the job's whole repository inventory, not individual
          collections.{#if hasKnownCounters}
            Unknown means not recorded; it is never zero.{/if}
        </p>
        <dl class="count-grid">
          {#each counters as [key, name] (key)}
            <div>
              <dt>{name}</dt>
              <dd class:unknown-value={!isKnown(acquisition?.counts?.[key])}
                >{value(acquisition?.counts?.[key])}</dd
              >
            </div>
          {/each}
        </dl>
        {#if isKnown(acquisition?.counts?.noMatch)}
          <p class="evidence-note">
            No-match repositories are successfully scanned repositories with no
            selected records.
          </p>
        {/if}
      </div>
      <div class="evidence-block">
        <h4>Diagnostics</h4>
        <p class="evidence-note">
          Describe current execution, not historical completeness.
        </p>
        <dl class="field-list">
          <div>
            <dt>Failure category</dt>
            <dd class:unknown-value={failureCategory === "Unknown"}
              >{failureCategory}</dd
            >
          </div>
          <div>
            <dt>Last progress</dt>
            <dd class:unknown-value={acquisitionLastProgress === "Unknown"}
              >{acquisitionLastProgress}</dd
            >
          </div>
          <div>
            <dt>Attempts</dt>
            <dd class:unknown-value={acquisitionAttempts === "Unknown"}
              >{acquisitionAttempts}</dd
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
          {#if acquisition?.diagnostics?.retryAt}
            <div>
              <dt>Next repository retry</dt>
              <dd>{timestamp(acquisition.diagnostics.retryAt)}</dd>
            </div>
          {/if}
          {#if acquisition?.diagnostics?.pdsCooldownUntil}
            <div>
              <dt>PDS cooldown until</dt>
              <dd>{timestamp(acquisition.diagnostics.pdsCooldownUntil)}</dd>
            </div>
          {/if}
          {#if acquisition?.diagnostics?.waitReason}
            <div>
              <dt>Wait reason</dt>
              <dd>{labelValue(acquisition.diagnostics.waitReason)}</dd>
            </div>
          {/if}
        </dl>
        {#if acquisition?.state === "retry_waiting" && !acquisition.diagnostics?.retryAt && !acquisition.diagnostics?.pdsCooldownUntil}
          <p class="evidence-note">Waiting; timing unknown.</p>
        {/if}
        <h4 class="spaced-heading">History and live freshness</h4>
        <dl class="field-list">
          <div>
            <dt>History</dt>
            <dd class:unknown-value={historyValue === "Unknown"}
              >{historyValue}</dd
            >
          </div>
          <div>
            <dt>Live freshness</dt>
            <dd class:unknown-value={liveValue === "Unknown"}>{liveValue}</dd>
          </div>
        </dl>
        <p class="evidence-note">
          Independently unknown; completed acquisition does not establish
          either.
        </p>
      </div>
      {#if context}
        <div class="evidence-block">
          <h4>Job-level context</h4>
          <p class="evidence-note">
            Job progress and repository diagnostics are job-level fields,
            separate from the acquisition counters.
          </p>
          <dl class="field-list">
            <div>
              <dt>Progress</dt>
              <dd>{progressLabel(context)}</dd>
            </div>
            <div>
              <dt>Last progress</dt>
              <dd class:unknown-value={!context.lastProgressAt}
                >{recordedTimestamp(context.lastProgressAt)}</dd
              >
            </div>
            <div>
              <dt>Unresolved repositories</dt>
              <dd class:unknown-value={!isKnown(unresolvedRepos)}
                >{unresolvedContext}</dd
              >
            </div>
            {#if (jobAttempts ?? 0) > 1}
              <div>
                <dt>Job runs</dt>
                <dd>
                  {jobAttempts}
                  <span class="field-help"
                    >Counts scheduler runs, not repository download attempts.</span
                  >
                </dd>
              </div>
            {/if}
            {#if isKnown(unresolvedRepos) && unresolvedRepos > 0 && context.diagnostics?.maxRepositoryAttempts != null}
              <div>
                <dt>Attempt limit</dt>
                <dd>
                  Up to {context.diagnostics.maxRepositoryAttempts} attempts per
                  repository
                  <span class="field-help"
                    >Repository download retries while repositories remain
                    unresolved; separate from job runs.</span
                  >
                </dd>
              </div>
            {/if}
          </dl>
        </div>
      {/if}
    </div>
  </section>
{/if}
