/**
 * Exponential backoff with "equal jitter": half the delay is fixed, half random.
 * Jitter spreads retries of events that failed together (e.g. during a
 * downstream outage) so they do not all come back at the same instant.
 *
 * @param attemptInBudget 1-based attempt number within the current retry budget
 */
export function backoffSeconds(
  attemptInBudget: number,
  baseSeconds: number,
  maxSeconds: number,
  random: () => number = Math.random,
): number {
  const exp = Math.min(maxSeconds, baseSeconds * 2 ** Math.max(0, attemptInBudget - 1));
  return exp / 2 + (random() * exp) / 2;
}
