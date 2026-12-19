(() => {
  "use strict";
  const root = document.getElementById("job-inspection");
  const status = document.getElementById("job-inspection-status");

  function field(list, label, value) {
    const name = document.createElement("dt");
    const data = document.createElement("dd");
    name.textContent = label;
    data.textContent = value ?? "—";
    list.append(name, data);
  }

  async function load() {
    const response = await fetch(`/api/v1/inference-config/jobs/${encodeURIComponent(root.dataset.jobId)}`);
    if (!response.ok) throw new Error(response.status === 404 ? "Job not found." : "Could not load job.");
    const job = await response.json();
    const metadata = document.getElementById("job-inspection-metadata");
    field(metadata, "Type", job.type);
    field(metadata, "Status", job.status);
    field(metadata, "Queue", job.queue);
    field(metadata, "Attempts", `${job.attempts} / ${job.max_attempts}`);
    field(metadata, "Requested", job.requested_at);
    field(metadata, "Started", job.started_at);
    field(metadata, "Finished", job.finished_at);
    field(metadata, "Last heartbeat", job.heartbeat_at);
    field(metadata, "Lease expires", job.lease_expires_at);

    const revisions = document.getElementById("job-inspection-revisions");
    for (const pin of job.revisions) {
      field(revisions, pin.route, pin.revision_id);
      field(revisions, "Input SHA-256", pin.input_sha256);
    }
    if (!job.revisions.length) field(revisions, "Revision", "No revision was recorded for this job.");
    status.textContent = "";
  }

  load().catch((error) => { status.textContent = error.message; });
})();
