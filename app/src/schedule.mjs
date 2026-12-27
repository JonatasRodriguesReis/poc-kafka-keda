// How many messages to send now. Derived from elapsed time rather than from a tick count,
// so a timer that fires late catches up and the run still sends exactly rate * durationSec.
export function messagesDue(elapsedMs, rate, durationSec, alreadySent) {
  const target = Math.min(Math.floor((elapsedMs * rate) / 1000), rate * durationSec);
  return Math.max(target - alreadySent, 0);
}
