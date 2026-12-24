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

// lastFailure outlives a retry, so a listing failure explains the current stop
// only while the job still has no repository list.
function listingFailure(job: Job) {
  return isStoppedShort(job) && !job.totalReposKnown
    ? job.lastFailure
    : undefined;
}

// The line under the state badge: only what the badge and progress do not say.
export function jobStatusReason(job: Job) {
  const failure = listingFailure(job);
  if (failure) return inventoryFailureReason(failure);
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

// retryAt, unless the status line already gives the time that matters.
function unshownRetryAt(job: Job) {
  const { retryAt, pdsCooldownUntil } = job.diagnostics;
  if (!pdsCooldownUntil) {
    return isWaitingForRetry(job) ? undefined : retryAt;
  }
  // Jetstream waits for both, so a retry due within the cooldown is not next.
  // A missing or invalid date compares false.
  return Date.parse(retryAt ?? "") > Date.parse(pdsCooldownUntil)
    ? retryAt
    : undefined;
}

function retryDetails(job: Job): JobDetail[] {
  const { retryingRepos, maxRepositoryAttempts } = job.diagnostics;
  const details = isActive(job)
    ? timeDetail("Next retry", unshownRetryAt(job))
    : [];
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
  // Jetstream clears errorCode on an operator cancel, so on a canceled job it
  // says why Jetstream canceled it, whatever lastFailure still holds.
  const canceled = job.state === "canceled";
  // A current listing failure is already explained on the status line.
  if (
    (canceled || isStoppedShort(job)) &&
    !listingFailure(job) &&
    job.errorCode
  ) {
    details.push({
      label: canceled ? "Reason" : "Error",
      value: job.errorCode.replaceAll("_", " "),
    });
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
