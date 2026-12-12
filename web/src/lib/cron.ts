import type { ScheduleRecord } from './types';

export interface ParsedCron {
  raw: string;
  minutes: Set<number>;
  hours: Set<number>;
  doms: Set<number>;
  months: Set<number>;
  dows: Set<number>;
}

export interface UpcomingRun {
  schedule: ScheduleRecord;
  nextAtMs: number;
}

export interface HourlyForecastBucket {
  hourStartMs: number;
  label: string;
  count: number;
  workflows: Record<string, number>;
}

function parseField(
  field: string,
  min: number,
  max: number,
  allowSunday7: boolean,
): Set<number> | null {
  const out = new Set<number>();

  for (const rawSeg of field.split(',')) {
    const seg = rawSeg.trim();
    if (!seg) return null;

    const slashIdx = seg.indexOf('/');
    const rangePart = slashIdx === -1 ? seg : seg.slice(0, slashIdx);
    const stepPart = slashIdx === -1 ? null : seg.slice(slashIdx + 1);

    let step = 1;
    if (stepPart !== null) {
      if (!/^\d+$/.test(stepPart)) return null;
      step = Number(stepPart);
      if (!Number.isFinite(step) || step < 1) return null;
    }

    let start = min;
    let end = max;

    if (rangePart === '*') {
      start = min;
      end = max;
    } else if (rangePart.includes('-')) {
      const parts = rangePart.split('-');
      if (parts.length !== 2) return null;
      const s = parseValue(parts[0], min, max, allowSunday7);
      const e = parseValue(parts[1], min, max, allowSunday7);
      if (s === null || e === null || s > e) return null;
      start = s;
      end = e;
    } else {
      const v = parseValue(rangePart, min, max, allowSunday7);
      if (v === null) return null;
      start = v;
      end = stepPart !== null ? max : v;
    }

    for (let v = start; v <= end; v += step) {
      out.add(v);
    }
  }

  return out.size > 0 ? out : null;
}

function parseValue(
  raw: string,
  min: number,
  max: number,
  allowSunday7: boolean,
): number | null {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  let val = Number(trimmed);
  if (allowSunday7 && val === 7) val = 0;
  if (val < min || val > max) return null;
  return val;
}

/**
 * Parses a 5-field UTC cron expression or macro (`@every_minute`, `@hourly`, `@daily`),
 * matching `server/src/scheduler.rs`.
 */
export function parseCron(expr: string): ParsedCron | null {
  const trimmed = expr.trim();
  const expanded =
    trimmed === '@every_minute'
      ? '* * * * *'
      : trimmed === '@hourly'
        ? '0 * * * *'
        : trimmed === '@daily'
          ? '0 0 * * *'
          : trimmed;

  const parts = expanded.split(/\s+/);
  if (parts.length !== 5) return null;

  const minutes = parseField(parts[0], 0, 59, false);
  const hours = parseField(parts[1], 0, 23, false);
  const doms = parseField(parts[2], 1, 31, false);
  const months = parseField(parts[3], 1, 12, false);
  const dows = parseField(parts[4], 0, 6, true);

  if (!minutes || !hours || !doms || !months || !dows) return null;

  return { raw: trimmed, minutes, hours, doms, months, dows };
}

export function cronMatchesUtcDate(cron: ParsedCron, date: Date): boolean {
  return (
    cron.minutes.has(date.getUTCMinutes()) &&
    cron.hours.has(date.getUTCHours()) &&
    cron.doms.has(date.getUTCDate()) &&
    cron.months.has(date.getUTCMonth() + 1) &&
    cron.dows.has(date.getUTCDay())
  );
}

/**
 * Returns the next `count` UTC firing timestamps strictly after `afterMs`
 * (searches up to `maxHorizonHours`, default 400 days so even yearly crons resolve).
 */
export function getNextCronRuns(
  expr: string,
  afterMs: number,
  count = 1,
  maxHorizonDays = 366,
): number[] {
  const parsed = parseCron(expr);
  if (!parsed || count <= 0) return [];

  // Advance to the start of the next whole minute
  const startMinuteMs = Math.floor(afterMs / 60_000) * 60_000 + 60_000;
  const maxMs = startMinuteMs + maxHorizonDays * 86_400_000;
  const results: number[] = [];

  let cursor = startMinuteMs;
  while (cursor <= maxMs && results.length < count) {
    const d = new Date(cursor);
    if (!parsed.months.has(d.getUTCMonth() + 1)) {
      const nextMonth = Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1, 0, 0, 0, 0);
      cursor = nextMonth;
      continue;
    }
    if (!parsed.doms.has(d.getUTCDate()) || !parsed.dows.has(d.getUTCDay())) {
      const nextDay = Date.UTC(
        d.getUTCFullYear(),
        d.getUTCMonth(),
        d.getUTCDate() + 1,
        0,
        0,
        0,
        0,
      );
      cursor = nextDay;
      continue;
    }
    if (!parsed.hours.has(d.getUTCHours())) {
      const nextHour = Date.UTC(
        d.getUTCFullYear(),
        d.getUTCMonth(),
        d.getUTCDate(),
        d.getUTCHours() + 1,
        0,
        0,
        0,
      );
      cursor = nextHour;
      continue;
    }
    if (parsed.minutes.has(d.getUTCMinutes())) {
      results.push(cursor);
    }
    cursor += 60_000;
  }

  return results;
}

/**
 * Computes upcoming runs across all active (non-paused) schedules, sorted soonest first.
 */
export function computeUpcomingRuns(
  schedules: ScheduleRecord[],
  nowMs: number,
  limit = 12,
): UpcomingRun[] {
  const items: UpcomingRun[] = [];
  for (const schedule of schedules) {
    if (schedule.paused) continue;
    const nextTimes = getNextCronRuns(schedule.cron, nowMs, 2, 60);
    for (const nextAtMs of nextTimes) {
      items.push({ schedule, nextAtMs });
    }
  }
  items.sort((a, b) => a.nextAtMs - b.nextAtMs);
  return items.slice(0, limit);
}

/**
 * Buckets expected scheduled executions across the next `hours` (default 24)
 * into hourly intervals starting from the current hour.
 */
export function computeHourlyForecast(
  schedules: ScheduleRecord[],
  nowMs: number,
  hours = 24,
): { buckets: HourlyForecastBucket[]; totalExpected: number } {
  const currentHourStart = Math.floor(nowMs / 3_600_000) * 3_600_000;
  const windowEnd = nowMs + hours * 3_600_000;

  const buckets: HourlyForecastBucket[] = Array.from({ length: hours }, (_, i) => {
    const hourStartMs = currentHourStart + i * 3_600_000;
    const d = new Date(hourStartMs);
    const label = `${String(d.getHours()).padStart(2, '0')}:00`;
    return { hourStartMs, label, count: 0, workflows: {} };
  });

  let totalExpected = 0;
  const activeSchedules = schedules
    .filter((s) => !s.paused)
    .map((s) => ({ schedule: s, parsed: parseCron(s.cron) }))
    .filter((x): x is { schedule: ScheduleRecord; parsed: ParsedCron } => x.parsed !== null);

  if (activeSchedules.length === 0) {
    return { buckets, totalExpected: 0 };
  }

  const startMin = Math.floor(nowMs / 60_000) * 60_000 + 60_000;
  for (let ts = startMin; ts <= windowEnd; ts += 60_000) {
    const d = new Date(ts);
    const bucketIdx = Math.floor((ts - currentHourStart) / 3_600_000);
    if (bucketIdx < 0 || bucketIdx >= hours) continue;

    for (const { schedule, parsed } of activeSchedules) {
      if (cronMatchesUtcDate(parsed, d)) {
        const b = buckets[bucketIdx];
        b.count += 1;
        b.workflows[schedule.workflow_name] = (b.workflows[schedule.workflow_name] ?? 0) + 1;
        totalExpected += 1;
      }
    }
  }

  return { buckets, totalExpected };
}

export function formatCountdown(targetMs: number, nowMs: number): string {
  const diffSec = Math.max(0, Math.floor((targetMs - nowMs) / 1000));
  if (diffSec < 60) return `in ${diffSec}s`;
  const mins = Math.floor(diffSec / 60);
  const secs = diffSec % 60;
  if (mins < 60) return `in ${mins}m ${String(secs).padStart(2, '0')}s`;
  const hrs = Math.floor(mins / 60);
  const remMins = mins % 60;
  if (hrs < 24) return `in ${hrs}h ${remMins}m`;
  const days = Math.floor(hrs / 24);
  const remHrs = hrs % 24;
  return `in ${days}d ${remHrs}h`;
}
