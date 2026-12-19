const eastern = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});

export function compactTimestamp(value: unknown, fallback = '—'): string {
  if (typeof value !== 'string' || !value.trim()) return fallback;
  // Some historical records contain a date only. Keep the date without making up a time.
  if (/^\d{4}-\d{2}-\d{2}$/.test(value)) return value.replaceAll('-', '');
  const timestamp = Date.parse(/(?:Z|[+-]\d{2}:?\d{2})$/i.test(value) ? value : `${value}Z`);
  if (!Number.isFinite(timestamp)) return fallback;
  const parts = Object.fromEntries(eastern.formatToParts(timestamp).map(({ type, value }) => [type, value]));
  return `${parts.year}${parts.month}${parts.day} ${parts.hour}${parts.minute}.${parts.second}`;
}
