import { describe, expect, it } from 'vitest';
import { compactTimestamp } from './compactTimestamp';

describe('compactTimestamp', () => {
  it('formats New York time across winter and summer offsets', () => {
    expect(compactTimestamp('2026-12-03T18:51:24Z')).toBe('20261203 1351.24');
    expect(compactTimestamp('2026-07-03T17:51:24Z')).toBe('20260703 1351.24');
    expect(compactTimestamp('2026-03-08T06:59:59Z')).toBe('20260308 0159.59');
    expect(compactTimestamp('2026-03-08T07:00:00Z')).toBe('20260308 0300.00');
    expect(compactTimestamp('2026-12-04T01:00:00Z')).toBe('20261203 2000.00');
  });

  it('preserves date precision and marks missing or malformed values', () => {
    expect(compactTimestamp('2026-12-03')).toBe('20261203');
    expect(compactTimestamp(null, 'Pending')).toBe('Pending');
    expect(compactTimestamp('malformed')).toBe('—');
  });
});
