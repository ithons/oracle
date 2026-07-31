export function formatProbability(value: number | null | undefined): string {
  return value === null || value === undefined ? "Not reached" : `${Math.round(value * 100)}%`;
}

export function formatSignedProbability(value: number | null): string {
  if (value === null) {
    return "Not reached";
  }
  const points = Math.round(value * 100);
  return `${points > 0 ? "+" : ""}${points} pts`;
}

export function formatDate(value: string | null | undefined): string {
  if (value === null || value === undefined) {
    return "Not yet";
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return value;
  }
  return new Intl.DateTimeFormat(undefined, {
    dateStyle: "medium",
    timeStyle: "short",
  }).format(date);
}

export function formatDuration(milliseconds: number | null): string {
  if (milliseconds === null) {
    return "In progress";
  }
  if (milliseconds < 1_000) {
    return `${milliseconds} ms`;
  }
  const seconds = milliseconds / 1_000;
  return seconds < 60 ? `${seconds.toFixed(1)} s` : `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`;
}

export function sentenceCase(value: string): string {
  const words = value.replaceAll("_", " ").toLowerCase();
  return words.length === 0 ? words : `${words[0]?.toUpperCase() ?? ""}${words.slice(1)}`;
}

export function shortId(value: string): string {
  return value.length > 12 ? value.slice(0, 12) : value;
}
