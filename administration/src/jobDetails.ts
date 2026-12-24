import type { Job } from "./api";
import {
  inventoryFailureReason,
  recordedTimestamp,
  timeLabel,
} from "./backfill";

// Mirrors jobs.MaxRepositoryDetailsSnapshotRows in Jetstream, which refuses to
// list the unresolved repositories of a job with more than this many.
export const maxRepositoryDetailRows = 50_000;

export type JobDetail = { label: string; value: string; datetime?: string };

function isActive(job: Job) {
  return job.state === "pending" || job.state === "running";
}

function isStoppedShort(job: Job) {
  return job.state === "failed" || job.state === "incomplete";
}

function isWaitingForRetry(job: Job) {
  return (
    isActive(job) &&
    job.diagnostics.execution === "waiting" &&
    !!job.diagnostics.retryAt
  );
}

// The line under the state badge: only what the badge and progress do not say.
export function jobStatusReason(job: Job) {
  if (isStoppedShort(job) && job.lastFailure) {
    return inventoryFailureReason(job.lastFailure);
  }
  if (!isActive(job)) return "";
  if (job.diagnostics.pdsCooldownUntil) {
    return `PDS cooldown until ${timeLabel(job.diagnostics.pdsCooldownUntil)}`;
  }
  return isWaitingForRetry(job)
    ? `Next retry ${timeLabel(job.diagnostics.retryAt)}`
    : "";
}

function timeDetail(label: string, value?: string | null): JobDetail[] {
  const datetime = recordedTimestamp(value);
  return datetime ? [{ label, value: timeLabel(datetime), datetime }] : [];
}

function retryDetails(job: Job): JobDetail[] {
  const { retryAt, retryingRepos, maxRepositoryAttempts } = job.diagnostics;
  // A cooldown or retry wait is already on the status line.
  const inStatusLine =
    !!job.diagnostics.pdsCooldownUntil || isWaitingForRetry(job);
  const details =
    isActive(job) && !inStatusLine ? timeDetail("Next retry", retryAt) : [];
  if (retryingRepos && maxRepositoryAttempts !== undefined) {
    details.push({
      label: "Retry limit",
      value: `${maxRepositoryAttempts} per repo`,
    });
  }
  return details;
}

function failureDetails(job: Job): JobDetail[] {
  const details: JobDetail[] = [];
  // A recorded listing failure is already explained on the status line.
  if (isStoppedShort(job) && !job.lastFailure && job.errorCode) {
    details.push({ label: "Error", value: job.errorCode.replaceAll("_", " ") });
  }
  const repository = job.acquisition?.diagnostics.affectedRepository;
  if (repository) {
    details.push({ label: "Affected repo", value: repository });
  }
  return details;
}

export function jobRunDetails(job: Job): JobDetail[] {
  return [
    ...retryDetails(job),
    ...failureDetails(job),
    ...(job.attempts > 1
      ? [{ label: "Job runs", value: job.attempts.toLocaleString() }]
      : []),
    ...timeDetail(
      "Last progress",
      job.lastProgressAt ?? job.acquisition?.diagnostics.lastProgressAt,
    ),
    ...timeDetail("Created", job.createdAt),
  ];
}

// The acquisition "unresolved" count is deliberately absent: it includes work
// that has not been scanned yet.
export function jobCounters(job: Job): JobDetail[] {
  const counts = job.acquisition?.counts;
  return (
    [
      ["Matched repos", counts?.matching],
      ["No-match repos", counts?.noMatch],
      ["Records", counts?.attributableRecords],
    ] as const
  ).flatMap(([label, count]) =>
    typeof count === "number" ? [{ label, value: count.toLocaleString() }] : [],
  );
}

export function hasJobDetails(job: Job) {
  return jobRunDetails(job).length > 0 || jobCounters(job).length > 0;
}
