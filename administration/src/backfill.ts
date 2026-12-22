export interface LatestRunSource {
  lastProgressAt?: string | null;
  lastFailure?: { failedAt?: string | null } | null;
  createdAt?: string | null;
}

export interface JobFailureLike {
  category: string;
  httpStatus?: number;
  stage?: string;
  failedAt?: string;
}

const zeroTimestamp = Date.parse("0001-01-01T00:00:00.000Z");

export function recordedTimestamp(value?: string | null) {
  if (!value) return undefined;
  const milliseconds = Date.parse(value);
  if (
    !Number.isFinite(milliseconds) ||
    milliseconds === zeroTimestamp ||
    milliseconds <= 0
  )
    return undefined;
  return value;
}

function milliseconds(value: string) {
  return Date.parse(value);
}

// Matches Jetstream's job ordering key: newest of last progress and last
// failure, falling back to creation time when neither activity time exists.
export function latestRunAt(source?: LatestRunSource | null) {
  if (!source) return undefined;
  const progress = recordedTimestamp(source.lastProgressAt);
  const failure = recordedTimestamp(source.lastFailure?.failedAt);
  let latest: string | undefined;
  if (progress && failure) {
    latest = milliseconds(failure) > milliseconds(progress) ? failure : progress;
  } else {
    latest = progress ?? failure;
  }
  return latest ?? recordedTimestamp(source.createdAt);
}

export function timeLabel(value?: string | null) {
  const recorded = recordedTimestamp(value);
  if (!recorded) return "";
  const date = new Date(recorded);
  return Number.isNaN(date.getTime()) ? "" : date.toLocaleString();
}

export function recordedTime(value?: string | null) {
  return timeLabel(value) || "Not recorded";
}

function failureDetail(failure: JobFailureLike) {
  if (failure.category === "http" && failure.httpStatus !== undefined) {
    const explanation = failure.httpStatus === 429 ? " (rate limited)" : "";
    return `the PDS returned HTTP ${failure.httpStatus}${explanation}`;
  }
  const reasons: Record<string, string> = {
    timeout: "the listRepos request timed out",
    cancel: "the listRepos request was canceled",
    body_read: "the listRepos response could not be read",
    http: "the PDS returned an HTTP error (status not recorded)",
    transport: "transport failure during the listRepos request",
    unknown: "an unknown error occurred during the listRepos request",
  };
  return reasons[failure.category] ?? reasons.unknown;
}

export function inventoryFailure(failure?: JobFailureLike | null) {
  if (!failure) return "Not recorded";
  return `Could not list repositories: ${failureDetail(failure)}.`;
}

export function inventoryFailureReason(failure?: JobFailureLike | null) {
  if (!failure) return "";
  const detail = failureDetail(failure);
  const sentence = `${detail[0].toUpperCase()}${detail.slice(1)}.`;
  return `Could not list repositories — ${sentence}`;
}
