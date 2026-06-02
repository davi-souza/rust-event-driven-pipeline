<script>
  export let snapshot;

  const approaches = [
    ["Lambda", snapshot.lambda],
    ["Standalone", snapshot.standalone]
  ];

  const formatNumber = (value) => Number(value || 0).toFixed(1);
</script>

<svelte:head>
  <title>SQS Processing PoC</title>
</svelte:head>

<main>
  <header>
    <div>
      <p class="eyebrow">SQS Processing PoC</p>
      <h1>Message Processing Dashboard</h1>
    </div>
    <time>{snapshot.generated_at}</time>
  </header>

  <section class="approaches" aria-label="Approach metrics">
    {#each approaches as [name, metrics]}
      <article>
        <div class="card-title">
          <h2>{name}</h2>
          <span>{metrics.processing_now} active</span>
        </div>
        <div class="metric-grid">
          <div><b>{metrics.received}</b><small>received</small></div>
          <div><b>{metrics.succeeded}</b><small>succeeded</small></div>
          <div><b>{metrics.failed}</b><small>failed</small></div>
          <div><b>{metrics.duplicate_skipped}</b><small>duplicates</small></div>
          <div><b>{formatNumber(metrics.failure_percentage)}%</b><small>failure rate</small></div>
          <div><b>{formatNumber(metrics.throughput_per_minute)}</b><small>per minute</small></div>
          <div><b>{formatNumber(metrics.average_wait_ms)}ms</b><small>avg wait</small></div>
          <div><b>{formatNumber(metrics.average_processing_ms)}ms</b><small>avg processing</small></div>
        </div>
      </article>
    {/each}
  </section>

  <section class="timeline" aria-label="Recent events">
    <h2>Recent Events</h2>
    <table>
      <thead>
        <tr>
          <th>Time</th>
          <th>Approach</th>
          <th>Event</th>
          <th>Message</th>
          <th>Error</th>
        </tr>
      </thead>
      <tbody>
        {#each snapshot.recent_events as event}
          <tr>
            <td>{event.occurred_at}</td>
            <td>{event.approach}</td>
            <td>{event.event_type}</td>
            <td>{event.message_id}</td>
            <td>{event.error || ""}</td>
          </tr>
        {/each}
      </tbody>
    </table>
  </section>
</main>
