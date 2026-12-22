<script lang="ts">
  export let collections: string[] = [];
</script>

{#if collections.length === 0}
  <span class="inline-collection missing">No collections</span>
{:else if collections.length === 1}
  <span class="inline-collection"><span class="mono">{collections[0]}</span></span>
{:else}
  <details class="collections">
    <summary
      >{collections.length} collections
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
    <ul class="collection-list">
      {#each collections as collection (collection)}
        <li>{collection}</li>
      {/each}
    </ul>
  </details>
{/if}
