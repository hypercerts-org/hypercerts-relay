<script lang="ts">
  import { afterUpdate } from "svelte";
  import State from "./State.svelte";
  import BackfillSummary from "./BackfillSummary.svelte";
  import CollectionSummary from "./CollectionSummary.svelte";
  import AccountQuota from "./AccountQuota.svelte";
  import {
    inventoryFailure,
    latestRunAt,
    timeLabel,
    recordedTime,
  } from "./backfill";
  import {
    api,
    sourceOrigin,
    type Source,
    type Coverage,
    type CoveragePage,
    type JetstreamSummary,
    type Command,
    type CollectionCrawl,
    type CollectionDirectoryStatus,
    type CollectionBootstrapView,
  } from "./api";
  import {
    bootstrapSummary,
    crawlEligible,
    crawlSummary,
    directoryMessage,
  } from "./collectionDirectory";
  export let rows: Source[] = [];
  export let submit: (command: Command) => Promise<void>;
  export let busy = false;
  export let directory: CollectionDirectoryStatus | null = null;
  export let crawls: CollectionCrawl[] = [];
  export let action: (id: string, kind: "retry" | "cancel") => Promise<void> =
    async () => {};
  let pds = "",
    search = "",
    selected: Source | null = null,
    error = "";
  // The selected source's newest crawl request, fetched by origin so it is
  // found even when it is older than the shared list. Undefined until fetched.
  let latestCrawl: CollectionCrawl | null | undefined = undefined;
  // The selected source's newest automatic initial crawl, if any.
  let latestBootstrap: CollectionBootstrapView | null = null;
  let detailUnavailable = false,
    coverage: Coverage | null = null,
    coverageUnavailable = false,
    detailRequest = 0,
    lookupRequest = 0;
  $: filter = search
    .trim()
    .toLowerCase()
    .replace(/^https?:\/\//, "");
  $: jetstreamStats = coverage ?? selected?.JetstreamCoverage ?? null;
  $: crawlBlocked = directoryMessage(directory);
  $: activeCrawls = new Map(
    (directory?.active ?? []).map((crawl) => [crawl.pds, crawl]),
  );
  $: selectedCrawl = selected
    ? newestCrawl(
        crawls.find((row) => row.pds === sourceOrigin(selected!)) ?? null,
        latestCrawl?.pds === sourceOrigin(selected) ? latestCrawl : null,
      )
    : null;
  function newestCrawl(
    listed: CollectionCrawl | null,
    fetched: CollectionCrawl | null,
  ) {
    if (!listed || !fetched) return listed ?? fetched;
    return fetched.requestedAt > listed.requestedAt ? fetched : listed;
  }
  // Crawl details load only when the page supplies collection directory
  // status, so screens without it make no crawl requests.
  async function refreshCrawl(origin: string, request: number) {
    if (directory === null) return;
    await Promise.all([
      refreshLatestCrawl(origin, request),
      refreshBootstrap(origin, request),
    ]);
  }
  async function refreshBootstrap(origin: string, request: number) {
    try {
      const page = await api<{ items: CollectionBootstrapView[] }>(
        `/collection-directory/bootstraps?pds=${encodeURIComponent(origin)}&limit=1`,
      );
      if (
        request === detailRequest &&
        selected &&
        sourceOrigin(selected) === origin
      )
        latestBootstrap = page.items[0] ?? null;
    } catch {
      // The initial crawl row stays hidden; other details are unaffected.
    }
  }
  async function refreshLatestCrawl(origin: string, request: number) {
    try {
      const page = await api<{ items: CollectionCrawl[] }>(
        `/collection-directory/crawls?pds=${encodeURIComponent(origin)}&limit=1`,
      );
      if (
        request === detailRequest &&
        selected &&
        sourceOrigin(selected) === origin
      )
        latestCrawl = page.items[0] ?? null;
    } catch {
      // The shared crawl list remains the fallback.
    }
  }
  export async function refreshCrawlDetail() {
    if (selected) await refreshCrawl(sourceOrigin(selected), detailRequest);
  }
  $: displayedRows = filter
    ? rows.filter((source) => source.Hostname.toLowerCase().includes(filter))
    : rows;
  afterUpdate(() => syncSelected(rows));
  $: syncSelected(rows);
  function syncSelected(currentRows: Source[]) {
    if (!selected) return;
    const previous = selected;
    const current = currentRows.find(
      (source) =>
        source.HostID === previous.HostID ||
        sourceOrigin(source) === sourceOrigin(previous),
    );
    if (current && JSON.stringify(current) !== JSON.stringify(previous)) {
      detailRequest++;
      selected = { ...current };
      detailUnavailable = false;
    }
  }
  export async function refreshDetails() {
    await refreshSelected();
  }
  function resetCoverage() {
    detailRequest++;
    coverage = null;
    coverageUnavailable = false;
    latestCrawl = undefined;
    latestBootstrap = null;
  }
  async function refreshCoverage(origin: string, request: number) {
    try {
      const result = await api<CoveragePage>(
        `/coverage?pds=${encodeURIComponent(origin)}`,
      );
      if (
        request === detailRequest &&
        selected &&
        sourceOrigin(selected) === origin
      ) {
        coverage = result.items[0] ?? null;
        coverageUnavailable = false;
      }
    } catch {
      if (
        request === detailRequest &&
        selected &&
        sourceOrigin(selected) === origin
      )
        coverageUnavailable = true;
    }
  }
  async function refreshSelected() {
    if (!selected) return;
    const origin = sourceOrigin(selected),
      request = ++detailRequest;
    await Promise.all([
      (async () => {
        try {
          const current = await api<Source>(
            `/source?pds=${encodeURIComponent(origin)}`,
          );
          if (
            request === detailRequest &&
            selected &&
            sourceOrigin(selected) === origin
          ) {
            selected = {
              ...current,
              JetstreamCoverage: selected.JetstreamCoverage,
              JetstreamUnavailable: selected.JetstreamUnavailable,
            };
            detailUnavailable = false;
          }
        } catch {
          if (
            request === detailRequest &&
            selected &&
            sourceOrigin(selected) === origin
          )
            detailUnavailable = true;
        }
      })(),
      refreshCoverage(origin, request),
      refreshCrawl(origin, request),
    ]);
  }
  function select(source: Source) {
    lookupRequest++;
    error = "";
    selected = source;
    detailUnavailable = false;
    resetCoverage();
    void refreshCoverage(sourceOrigin(source), detailRequest);
    void refreshCrawl(sourceOrigin(source), detailRequest);
  }
  async function find() {
    const query = search,
      request = ++lookupRequest;
    error = "";
    try {
      const found = await api<Source>(
        `/source?pds=${encodeURIComponent(query)}`,
      );
      if (request !== lookupRequest) return;
      selected = found;
      detailUnavailable = false;
      resetCoverage();
      const detail = ++detailRequest;
      await Promise.all([
        refreshCoverage(sourceOrigin(found), detail),
        refreshCrawl(sourceOrigin(found), detail),
      ]);
    } catch (e) {
      if (request === lookupRequest) error = (e as Error).message;
    }
  }
  function repositoryCount(
    item: Coverage | JetstreamSummary | null,
    key: "initialInventory" | "scanned",
    unavailable = false,
  ) {
    if (unavailable) return "Unavailable";
    const count = item?.acquisition?.counts?.[key];
    return typeof count === "number" ? count.toLocaleString() : "—";
  }
  function coverageFailureReason(item: Coverage) {
    if (item.lastFailure) return inventoryFailure(item.lastFailure);
    if (item.acquisition?.diagnostics?.failureCategory)
      return item.acquisition.diagnostics.failureCategory.replaceAll("_", " ");
    if (item.diagnostics?.reason)
      return item.diagnostics.reason.replaceAll("_", " ");
    return "";
  }
</script>

<div class="intro">
  <p class="eyebrow">Sources</p>
  <h1>PDS sources</h1>
  <p class="lede">
    Manage which PDS instances Relay connects to and how many accounts it may
    crawl. Source state and the latest backfill summary sit together here;
    history and live freshness remain separate measurements.
  </p>
</div>
<form
  class="inline-form"
  onsubmit={async (e) => {
    e.preventDefault();
    await submit({ kind: "source", pds, state: "enabled" });
  }}
>
  <div class="field grow">
    <label for="new-source">PDS origin</label><input
      id="new-source"
      type="text"
      inputmode="url"
      placeholder="pds.example"
      bind:value={pds}
      required
    /><small
      >HTTPS is assumed when no scheme is provided. Adding a source also
      schedules selected-collection backfill and starts a collection directory
      crawl.</small
    >
  </div>
  <button class="primary" disabled={busy}>Add source</button>
</form>
<form
  class="inline-form compact"
  onsubmit={(e) => {
    e.preventDefault();
    void find();
  }}
>
  <div class="field grow">
    <label for="find-source">Filter to PDS</label><input
      id="find-source"
      type="text"
      inputmode="url"
      bind:value={search}
      placeholder="pds.example"
      required
    /><small
      >Typing filters the current page. Use the button to load an exact PDS.</small
    >
  </div>
  <button>Filter</button>
</form>
{#if error}<p role="alert" class="error">{error}</p>{/if}
{#if crawlBlocked}<p class="note" role="status" id="crawl-blocked">
    {crawlBlocked}
  </p>{/if}
{#if selected}
  <section class="detail source-detail" aria-label="Source detail">
    {#if detailUnavailable}<p class="error" role="status">
        Latest observation unavailable. The values below are from the last
        successful observation.
      </p>{/if}
    <div class="source-head">
      <div>
        <p class="eyebrow">Source detail</p>
        <h2>Source: <em>{selected.Hostname}</em></h2>
      </div>
      <div class="source-head-actions">
        <State value={selected.DesiredState} />
        <State value={selected.RuntimeState} />
        <button
          class="subtle"
          onclick={() => {
            lookupRequest++;
            selected = null;
            resetCoverage();
          }}>Close</button
        >
      </div>
    </div>
    <dl class="fact-grid">
      <div>
        <dt>Relay connection</dt>
        <dd>
          <State value={selected.RuntimeState} /><small
            >Live Relay connectivity for this PDS.</small
          >
        </dd>
      </div>
      <div>
        <dt>Cursor</dt>
        <dd>
          {selected.LastDurableCursor < 0
            ? "Not recorded"
            : selected.LastDurableCursor}
        </dd>
      </div>
      <div>
        <dt>Connection check</dt>
        <dd>
          {selected.Validation.Status}
          {selected.Validation.Reason}<small
            >Validates that the PDS is reachable for the relay.</small
          >
        </dd>
      </div>
      <div>
        <dt>Account limit</dt>
        <dd>
          {selected.AccountQuota.Limit} accounts<small
            >Maximum Relay will crawl; not a total.</small
          >
        </dd>
      </div>
      <div>
        <dt>Relay-observed accounts</dt>
        <dd>
          {selected.AccountQuota.Count}<small
            >Accounts seen since Relay started crawling this PDS.</small
          >
        </dd>
      </div>
      <div>
        <dt>Recovery requirement</dt>
        <dd>
          {selected.RecoveryRequired ? "Recovery required" : "None flagged"}
        </dd>
      </div>
    </dl>

    <section class="detail-section" aria-label="Backfill summary">
      <div class="section-head-row">
        <h3>Backfill summary</h3>
        {#if jetstreamStats}
          {@const latestRun = latestRunAt(jetstreamStats)}
          <div class="section-meta">
            Latest run
            <strong
              >{#if latestRun}<time datetime={latestRun}
                  >{timeLabel(latestRun)}</time
                >{:else}Not recorded{/if}</strong
            >
            · Policy revision <strong>{jetstreamStats.policy.revision}</strong
            >{#if jetstreamStats.jobId}
              · Job <span class="mono">{jetstreamStats.jobId}</span>{/if}
          </div>
        {/if}
      </div>
      {#if jetstreamStats}
        <div class="summary-panel">
          <BackfillSummary
            variant="summary"
            showState={true}
            showDisclosure={false}
            acquisition={jetstreamStats.acquisition}
            context={jetstreamStats.matchingJob ? jetstreamStats : null}
            policyRevision={jetstreamStats.policy.revision}
            label={sourceOrigin(selected)}
          />
          {#if coverageFailureReason(jetstreamStats)}<p class="reason-line">
              {coverageFailureReason(jetstreamStats)}
            </p>{/if}
          {#if coverageUnavailable}<p class="detail-note">
              Latest detailed result unavailable; showing the source-table
              summary.
            </p>{/if}
        </div>
        <CollectionSummary collections={jetstreamStats.policy.collections} />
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
            acquisition={jetstreamStats.acquisition}
            context={jetstreamStats.matchingJob ? jetstreamStats : null}
            history={coverage?.history?.state ?? "Unknown"}
            live={coverage?.live?.state ?? "Unknown"}
            policyRevision={jetstreamStats.policy.revision}
            label={sourceOrigin(selected)}
          />
        </details>
      {:else if coverageUnavailable}
        <p>
          Unavailable<small
            >Jetstream did not return coverage for this source.</small
          >
        </p>
      {:else}
        <p>
          Unknown<small
            >No Jetstream backfill result exists for this source.</small
          >
        </p>
      {/if}
    </section>

    <section class="detail-section" aria-label="Collection directory crawl">
      <div class="section-head-row">
        <h3>Collection directory</h3>
        <span class="section-meta">Candidate DID / collection pairs</span>
      </div>
      <dl class="directory-grid">
        {#if latestBootstrap && latestBootstrap.pds === sourceOrigin(selected)}
          <div>
            <dt>Initial crawl</dt>
            <dd>
              {bootstrapSummary(
                latestBootstrap,
                activeCrawls.get(latestBootstrap.pds),
              )}{#if latestBootstrap.phase === "needs_attention" && latestBootstrap.crawlOperation}
                <button
                  disabled={busy}
                  onclick={() =>
                    action(latestBootstrap!.crawlOperation!, "retry")}
                  >Retry initial crawl</button
                >{/if}<small
                >Requested automatically when the source was enabled
                {recordedTime(latestBootstrap.createdAt)} by {latestBootstrap.actorHandle
                  ? `@${latestBootstrap.actorHandle}`
                  : latestBootstrap.actor}. The source was added whatever
                happens to this crawl.</small
              >
            </dd>
          </div>
        {/if}
        <div>
          <dt>Latest crawl</dt>
          <dd>
            {crawlSummary(
              selectedCrawl,
              activeCrawls.get(sourceOrigin(selected)),
            )}
          </dd>
        </div>
        {#if selectedCrawl}
          <div>
            <dt>Requested</dt>
            <dd>
              {recordedTime(selectedCrawl.requestedAt)}<small
                >by {selectedCrawl.actorHandle
                  ? `@${selectedCrawl.actorHandle}`
                  : selectedCrawl.actor}</small
              >
            </dd>
          </div>
          <div>
            <dt>Crawl started</dt>
            <dd>{recordedTime(selectedCrawl.crawlStartedAt ?? undefined)}</dd>
          </div>
          <div>
            <dt>Repositories described</dt>
            <dd>
              {activeCrawls.get(selectedCrawl.pds)?.reposDescribed ??
                selectedCrawl.reposDescribed ??
                "Not reported"}
            </dd>
          </div>
          <div>
            <dt>Could not be described</dt>
            <dd>
              {activeCrawls.get(selectedCrawl.pds)?.describeErrors ??
                selectedCrawl.describeErrors ??
                "Not reported"}
            </dd>
          </div>
        {/if}
      </dl>
      <p class="detail-note">
        Results are candidate DID/collection pairs, not an authoritative
        inventory.
      </p>
    </section>

    <section
      class="detail-section"
      aria-label={`Account limit for ${sourceOrigin(selected)}`}
    >
      <div class="section-head-row">
        <h3>Account limit</h3>
        <span class="section-meta"
          >Currently {selected.AccountQuota.Limit} accounts</span
        >
      </div>
      {#key sourceOrigin(selected)}
        <AccountQuota
          source={selected}
          {submit}
          {busy}
          unavailable={detailUnavailable}
        />
      {/key}
    </section>

    <p class="note">
      {selected.RecoveryRequired
        ? "Recovery remains required. Inspect backfill jobs and coverage before claiming completeness."
        : "Relay reports no pending recovery requirement."}
    </p>
    <div class="source-actions actions">
      <button
        class="primary"
        disabled={busy}
        onclick={() =>
          submit({
            kind: "job",
            pds: sourceOrigin(selected!),
            reason: "backfill",
          })}>Backfill collections</button
      ><a href={`/jobs?pds=${encodeURIComponent(sourceOrigin(selected))}`}
        >View jobs</a
      ><a href={`/coverage?pds=${encodeURIComponent(sourceOrigin(selected))}`}
        >Inspect coverage</a
      >
    </div>
  </section>
{/if}
<div class="list-heading">
  <h2>Configured sources</h2>
  <span class="count">{rows.length} sources · one row per PDS</span>
</div>
<!-- svelte-ignore a11y_no_noninteractive_tabindex (Scrollable tables need keyboard access; verified with axe and Chromium.) -->
<div
  class="table-wrap"
  role="region"
  aria-label="Scrollable results"
  tabindex="0"
>
  <table>
    <caption>Configured sources</caption>
    <thead
      ><tr
        ><th>Source</th><th>State / Relay connection</th><th
          >Connection check</th
        ><th>Account limit</th><th>Repositories in inventory</th><th
          >Repositories scanned</th
        ><th>Actions</th></tr
      ></thead
    >
    <tbody>
      {#each displayedRows as source (source.HostID)}<tr
          ><td
            ><button class="text-button source-name" onclick={() => select(source)}
              >{source.Hostname}</button
            ><small
              >{source.RecoveryRequired
                ? "Recovery required"
                : "No recovery flagged"}</small
            ></td
          ><td
            ><div class="cell-stack">
              <State value={source.DesiredState} /><State
                value={source.RuntimeState}
              /></div
            ></td
          ><td
            ><div class="cell-stack">
              <span>{source.Validation.Status}</span>{#if source.Validation.Reason}<span
                  class="cell-note">{source.Validation.Reason}</span
                >{/if}
            </div></td
          ><td>{source.AccountQuota.Limit.toLocaleString()}</td
          ><td
            >{repositoryCount(
              source.JetstreamCoverage ?? null,
              "initialInventory",
              !!source.JetstreamUnavailable,
            )}</td
          ><td
            >{repositoryCount(
              source.JetstreamCoverage ?? null,
              "scanned",
              !!source.JetstreamUnavailable,
            )}</td
          ><td
            ><div class="actions cell-actions">
              <button
                disabled={busy}
                onclick={() =>
                  submit({
                    kind: "source",
                    pds: sourceOrigin(source),
                    state:
                      source.DesiredState === "enabled"
                        ? "disabled"
                        : "enabled",
                  })}
                >{source.DesiredState === "enabled"
                  ? "Disable"
                  : "Re-enable"}</button
              ><button
                disabled={busy || source.DesiredState === "removed"}
                onclick={() =>
                  submit({
                    kind: "source",
                    pds: sourceOrigin(source),
                    state: "removed",
                  })}>Remove</button
              >{#if crawlEligible(source)}{#if activeCrawls.has(sourceOrigin(source))}<button
                    disabled
                    >Crawling… {activeCrawls.get(sourceOrigin(source))
                      ?.reposDescribed} repositories described</button
                  >{:else}<button
                    disabled={busy || !!crawlBlocked}
                    aria-describedby={crawlBlocked
                      ? "crawl-blocked"
                      : undefined}
                    onclick={() =>
                      submit({
                        kind: "collection_crawl",
                        scope: sourceOrigin(source),
                      })}>Crawl collection directory</button
                  >{/if}{/if}
            </div></td
          ></tr
        >
      {:else}<tr
          ><td colspan="7" class="empty"
            >No sources on this page. Add a PDS URL to start syncing.</td
          ></tr
        >{/each}
    </tbody>
  </table>
</div>
<p class="note">
  Disabling or removing a source stops syncing. Archived records remain
  available.
</p>
<p class="note">
  Per-PDS historical collection counts are unavailable because archived events
  do not record which PDS supplied the records.
</p>
