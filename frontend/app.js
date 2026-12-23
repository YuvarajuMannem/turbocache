document.getElementById("runBtn").addEventListener("click", async () => {
  const res = await fetch("/api/simulate-stampede", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      policy: document.getElementById("policyInput").value,
      concurrency: Number(document.getElementById("concInput").value),
      use_singleflight: document.getElementById("sfToggle").checked,
    }),
  });
  const data = await res.json();
  document.getElementById("dbVal").textContent = data.stats.origin_fetches;
  document.getElementById("coalVal").textContent = data.stats.coalesced;
  document.getElementById("timeVal").textContent = `${data.total_elapsed_ms} ms`;
  document.getElementById("polVal").textContent = data.stats.policy.toUpperCase();
  document.getElementById("summaryText").textContent = data.use_singleflight
    ? `${data.concurrency} concurrent misses collapsed into ${data.stats.origin_fetches} DB fetch (${data.stats.coalesced} coalesced)!`
    : `Without Singleflight, all ${data.stats.origin_fetches} requests slammed the origin DB.`;
});
