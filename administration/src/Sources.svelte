<script lang="ts">
  import { afterUpdate } from "svelte";
  import State from "./State.svelte";
  import AcquisitionEvidence from "./AcquisitionEvidence.svelte";
  import AccountQuota from "./AccountQuota.svelte";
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
  function recordedTime(value?: string) {
    return value ? new Date(value).toLocaleString() : "Not recorded";
  }
  function totalAccounts(
    item: Coverage | JetstreamSummary | null,
    unavailable = false,
  ) {
    if (unavailable) return "Unavailable";
    if (!item) return "Unknown";
    const inventory = item.acquisition?.counts?.initialInventory;
    return typeof inventory === "number" ? String(inventory) : "Unknown";
  }
  function jetstreamAccounts(
    item: Coverage | JetstreamSummary | null,
    unavailable = false,
  ) {
    if (unavailable) return "Unavailable";
    const scanned = item?.acquisition?.counts?.scanned;
    return typeof scanned === "number" ? String(scanned) : "Unknown";
  }
</script>

<div class="intro">
  <p class="eyebrow">Source admission</p>
  <h1>PDS sources</h1>
  <p>Manage PDS instances.</p>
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
      schedules selected-collection acquisition.</small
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
  <section class="detail" aria-label="Source detail">
    {#if detailUnavailable}<p class="error" role="status">
        Latest observation unavailable. The values below are from the last
        successful observation.
      </p>{/if}
    <div class="section-heading detail-heading">
      <button
        onclick={() => {
          lookupRequest++;
          selected = null;
          resetCoverage();
        }}>Close</button
      >
      <h2>Source: <em>{selected.Hostname}</em></h2>
    </div>
    <dl>
      <div>
        <dt>State</dt>
        <dd><State value={selected.DesiredState} /></dd>
      </div>
      <div>
        <dt>Relay connection</dt>
        <dd>
          <State value={selected.RuntimeState} /><small
            >Live Relay connectivity for this PDS..</small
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
        <dt>Admission check</dt>
        <dd>
          {selected.Validation.Status}
          {selected.Validation.Reason}<small
            >Validates that the PDS is reachable for the relay.</small
          >
        </dd>
      </div>
      <div>
        <dt>Admission quota</dt>
        <dd>
          {selected.AccountQuota.Limit} accounts<small
            >Maximum accounts Relay will crawl from this PDS, not the account
            total.</small
          >
        </dd>
      </div>
      <div>
        <dt>Relay-observed accounts</dt>
        <dd>
          {selected.AccountQuota.Count}<small
            >Accounts seen since the relay started crawling it.</small
          >
        </dd>
      </div>
    </dl>
    <section class="detail" aria-label="Jetstream statistics">
      <h3>Jetstream</h3>
      <dl>
        <div>
          <dt>Backfill status</dt>
          <dd>
            {#if jetstreamStats}
              <State
                value={jetstreamStats.acquisition?.state ??
                  jetstreamStats.state ??
                  "unknown"}
              />{#if jetstreamStats.acquisition?.diagnostics?.failureCategory}<small
                  >{jetstreamStats.acquisition.diagnostics.failureCategory.replaceAll(
                    "_",
                    " ",
                  )}</small
                >{/if}{#if coverageUnavailable}<small
                  >Latest detailed result unavailable; showing the source-table
                  summary.</small
                >{/if}
            {:else if coverageUnavailable}
              Unavailable<small
                >Jetstream did not return coverage for this source.</small
              >
            {:else}
              Unknown<small
                >No Jetstream backfill result exists for this source.</small
              >
            {/if}
          </dd>
        </div>
        <div>
          <dt>Total accounts</dt>
          <dd>
            {totalAccounts(
              jetstreamStats,
              coverageUnavailable && !jetstreamStats,
            )}<small
              >Initial active-repository inventory captured for the latest
              Jetstream job; it is not a live PDS census.</small
            >
          </dd>
        </div>
        <div>
          <dt>Jetstream accounts</dt>
          <dd>
            {jetstreamAccounts(
              jetstreamStats,
              coverageUnavailable && !jetstreamStats,
            )}<small
              >Verified repositories scanned in current-policy acquisition.</small
            >
          </dd>
        </div>
        {#if jetstreamStats}
          <div>
            <dt>Backfill progress</dt>
            <dd>
              <div class="acq-evidence-inline">
                <AcquisitionEvidence
                  variant="summary"
                  showDisclosure={false}
                  acquisition={jetstreamStats.acquisition}
                  context={jetstreamStats.matchingJob ? jetstreamStats : null}
                />
                <details class="acq-inline-details">
                  <summary>Details</summary>
                  <AcquisitionEvidence
                    variant="details"
                    showDisclosure={false}
                    acquisition={jetstreamStats.acquisition}
                    context={jetstreamStats.matchingJob ? jetstreamStats : null}
                    history={coverage?.history?.state ?? "Unknown"}
                    live={coverage?.live?.state ?? "Unknown"}
                  />
                </details>
              </div>
            </dd>
          </div>
          <div>
            <dt>Execution</dt>
            <dd>
              <small
                >Last progress: {recordedTime(
                  jetstreamStats.lastProgressAt,
                )}</small
              >{jetstreamStats.diagnostics?.execution.replaceAll("_", " ") ??
                "Unknown"}<small
                >{jetstreamStats.diagnostics?.reason?.replaceAll("_", " ") ??
                  "No current wait reason reported."}</small
              >
            </dd>
          </div>
          <div>
            <dt>Unresolved repositories</dt>
            <dd>
              {jetstreamStats.diagnostics?.unresolvedRepos ?? "Unknown"}<small
                >Unknown until the PDS repository listing is complete.</small
              >
            </dd>
          </div>
          <div>
            <dt>Repositories with retry state</dt>
            <dd>
              {jetstreamStats.diagnostics?.retryingRepos ?? "Unknown"}<small
                >Up to {jetstreamStats.diagnostics?.maxRepositoryAttempts ??
                  "Unknown"} attempts per repository; separate from job runs.</small
              >
            </dd>
          </div>
          <div>
            <dt>Retry timing</dt>
            <dd>
              {#if jetstreamStats.diagnostics?.retryAt}Repository retry: {new Date(
                  jetstreamStats.diagnostics?.retryAt,
                ).toLocaleString()}{/if}{#if jetstreamStats.diagnostics?.pdsCooldownUntil}<small
                  >PDS-wide cooldown until {new Date(
                    jetstreamStats.diagnostics?.pdsCooldownUntil,
                  ).toLocaleString()}</small
                >{:else if !jetstreamStats.diagnostics?.retryAt}<small
                  >No legacy execution retry deadline reported; see acquisition
                  diagnostics for recorded timing.</small
                >{/if}
            </dd>
          </div>
          <div>
            <dt>Current-state coverage</dt>
            <dd>
              <State
                value={jetstreamStats.acquisition?.state ?? "unknown"}
              /><small
                >Current acquisition snapshot only; history and live freshness
                are independently unknown.</small
              >
            </dd>
          </div>
          <div>
            <dt>History / live freshness</dt>
            <dd>
              History: {coverage?.history?.state ?? "Unknown"}; live freshness: {coverage
                ?.live?.state ?? "Unknown"}
            </dd>
          </div>
        {/if}
        {#if coverage}
          <div>
            <dt>Collections</dt>
            <dd>
              <details>
                <summary
                  >{coverage.policy.collections.length} selected collections</summary
                >
                {#if coverage.policy.collections.length}
                  <ul>
                    {#each coverage.policy.collections as collection}<li>
                        {collection}
                      </li>{/each}
                  </ul>
                {:else}
                  <p>No collections selected.</p>
                {/if}
              </details>
              <small>Policy revision {coverage.policy.revision}</small>
            </dd>
          </div>
        {/if}
      </dl>
    </section>
    <section class="detail" aria-label="Collection directory crawl">
      <h3>Collection directory</h3>
      <dl>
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
      <p class="note">
        Results are candidate DID/collection pairs, not an authoritative
        inventory.
      </p>
    </section>
    {#key sourceOrigin(selected)}
      <AccountQuota
        source={selected}
        {submit}
        {busy}
        unavailable={detailUnavailable}
      />
    {/key}
    <p>
      {selected.RecoveryRequired
        ? "Recovery remains required. Inspect backfill jobs and coverage before claiming completeness."
        : "Relay reports no pending recovery requirement."}
    </p>
    <div class="actions">
      <button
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
<!-- svelte-ignore a11y_no_noninteractive_tabindex (Scrollable tables need keyboard access; verified with axe and Chromium.) -->
<div
  class="table-wrap"
  role="region"
  aria-label="Scrollable results"
  tabindex="0"
>
  <table>
    <caption>Configured sources</caption><thead
      ><tr
        ><th>Source</th><th>State / runtime connection</th><th
          >Admission check</th
        ><th>Admission quota</th><th
          aria-label="Total accounts (Jetstream initial inventory)"
          >Total accounts<small>Jetstream initial inventory</small></th
        ><th aria-label="Relay accounts (observed)"
          >Relay accounts<small>Observed</small></th
        ><th aria-label="Jetstream accounts (processed)"
          >Jetstream accounts<small>Processed</small></th
        ><th>Cursor</th><th>Actions</th></tr
      ></thead
    ><tbody>
      {#each displayedRows as source (source.HostID)}<tr
          ><td
            ><button class="text-button" onclick={() => select(source)}
              >{source.Hostname}</button
            ><small
              >{source.RecoveryRequired
                ? "Recovery required"
                : "No recovery flagged"}</small
            ></td
          ><td
            ><State value={source.DesiredState} /><State
              value={source.RuntimeState}
            /></td
          ><td>{source.Validation.Status} {source.Validation.Reason}</td><td
            >{source.AccountQuota.Limit} accounts</td
          ><td
            >{totalAccounts(
              source.JetstreamCoverage ?? null,
              !!source.JetstreamUnavailable,
            )}</td
          ><td>{source.AccountQuota.Count}</td><td
            >{jetstreamAccounts(
              source.JetstreamCoverage ?? null,
              !!source.JetstreamUnavailable,
            )}</td
          ><td
            >{source.LastDurableCursor < 0
              ? "Not recorded"
              : source.LastDurableCursor}</td
          ><td
            ><div class="actions">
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
          ><td colspan="9" class="empty"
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
