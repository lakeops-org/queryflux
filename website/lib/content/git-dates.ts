import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import path from "node:path";
import { SITE_DIR, readJson } from "./files";

/**
 * content-dates.json: dates for files whose last commit only touched titles, descriptions or
 * formatting. An entry holds the git blob id it was written for, so it stops counting at the
 * next edit of the file and the commit date takes over again.
 */
type PinnedDate = { date: string; blob: string };

let pinned: Record<string, PinnedDate> | undefined;
let dates: Map<string, Date> | undefined;

/**
 * Last commit date of every content file, read from git in one pass. A shallow
 * clone would give every file the same date, so CI checks out the full history.
 */
function readDates(): Map<string, Date> {
  const result = new Map<string, Date>();
  let log = "";
  try {
    log = execFileSync(
      "git",
      ["-c", "core.quotepath=off", "log", "--format=@%ct", "--name-only", "--relative", "--", "."],
      { cwd: SITE_DIR, encoding: "utf8", maxBuffer: 256 * 1024 * 1024 }
    );
  } catch {
    // Not a git checkout (e.g. a source archive): pages then show no date.
  }
  let current = new Date(0);
  for (const line of log.split("\n")) {
    if (line.startsWith("@")) current = new Date(Number(line.slice(1)) * 1000);
    else if (line && !result.has(line)) result.set(line, current);
  }
  return result;
}

function blobId(sourcePath: string): string {
  const content = readFileSync(path.join(SITE_DIR, sourcePath));
  return createHash("sha1").update(`blob ${content.length}\0`).update(content).digest("hex");
}

/** When any file in a folder last changed. */
export function lastUpdatedIn(folder: string): Date | undefined {
  dates ??= readDates();
  const times = [...dates].flatMap(([file, date]) =>
    file.startsWith(`${folder}/`) ? [date.getTime()] : []
  );
  return times.length > 0 ? new Date(Math.max(...times)) : undefined;
}

/** When a content file last changed, or undefined if git doesn't know it. */
export function lastUpdated(sourcePath: string): Date | undefined {
  pinned ??= readJson<Record<string, PinnedDate>>("content-dates.json");
  const pin = pinned[sourcePath];
  if (pin && pin.blob === blobId(sourcePath)) return new Date(pin.date);
  dates ??= readDates();
  return dates.get(sourcePath);
}
