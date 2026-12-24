<script lang="ts">
  import type { Job } from "./api";
  import { jobCounters, jobRunDetails } from "./jobDetails";

  export let job: Job;
  export let id: string;

  $: groups = [jobRunDetails(job), jobCounters(job)].filter(
    (group) => group.length > 0,
  );
</script>

<section class="job-details" {id} aria-label={`Job details for ${job.pds}`}>
  {#each groups as group}
    <dl>
      {#each group as detail (detail.label)}
        <div>
          <dt>{detail.label}</dt>
          <dd>
            {#if detail.datetime}<time datetime={detail.datetime}
                >{detail.value}</time
              >{:else}{detail.value}{/if}
          </dd>
        </div>
      {/each}
    </dl>
  {/each}
</section>

<style>
  .job-details {
    background: var(--color-brand-white);
    border: 1px solid var(--color-ui-separator);
    border-radius: var(--radius-brand);
    padding: 0.6rem 0.85rem;
  }
  dl {
    display: flex;
    flex-wrap: wrap;
    gap: 0.5rem 2.25rem;
    margin: 0;
  }
  dl + dl {
    border-top: 1px solid var(--color-ui-separator);
    margin-top: 0.55rem;
    padding-top: 0.5rem;
  }
  dt {
    font-size: 10.5px;
    color: var(--color-ui-grey-dark);
  }
  dd {
    margin: 0.1rem 0 0;
    font-size: 13px;
    font-weight: 600;
    color: var(--color-brand-black);
    overflow-wrap: anywhere;
  }
  @media (max-width: 640px) {
    .job-details {
      position: sticky;
      left: 0;
      width: calc(100vw - 3.5rem);
    }
    dl {
      display: grid;
      grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
      gap: 0.5rem 1rem;
    }
  }
</style>
