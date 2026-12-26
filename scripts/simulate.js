/**
 * Tomato Load & Dispatch Simulator (Stub for G2)
 *
 * Planned behavior:
 *  - Seed 100 riders, restaurants, and customers via `POST /api/eval/actors`
 *  - Continuously send 5-second GPS pings for 100 moving riders via `POST /api/riders/:id/location`
 *  - Place 200 concurrent/burst orders via `POST /api/orders` with unique `Idempotency-Key` headers
 *  - Sign and send `payment.succeeded` webhooks via `POST /api/payments/webhook`
 *  - Mark orders `READY`, poll rider offers, accept offers, and advance through `PICKED_UP -> DELIVERED`
 *  - Emit latency histograms (p50/p95/p99), error counts, and invariant checks
 */

async function main() {
  // TODO(G2): Implement 200 orders & 100 moving riders simulator.
  console.log('[simulate] Stub ready — implement G2 load simulator in a future slice.');
}

main().catch((err) => {
  console.error('[simulate] Failed:', err);
  process.exitCode = 1;
});
