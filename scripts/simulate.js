import 'dotenv/config';
import crypto from 'node:crypto';

/**
 * Tomato G2 Load & Dispatch Simulator (200 orders / 100 moving riders)
 *
 * Env overrides:
 *   SIM_BASE_URL          default: http://localhost:3000
 *   SIM_ORDERS            default: 200
 *   SIM_RIDERS            default: 100
 *   SIM_RESTAURANTS       default: 10
 *   SIM_CUSTOMERS         default: 50
 *   SIM_TICK_MS           default: 5000
 *   SIM_BURST_CONCURRENCY default: 20
 *   SIM_TIMEOUT_MS        default: 180000
 *   WEBHOOK_SECRET        default: whsec_aiopen_r2_test
 */

const BASE_URL = (process.env.SIM_BASE_URL || 'http://localhost:3000').replace(/\/+$/, '');
const TOTAL_ORDERS = Number(process.env.SIM_ORDERS || 200);
const TOTAL_RIDERS = Number(process.env.SIM_RIDERS || 100);
const TOTAL_RESTAURANTS = Number(process.env.SIM_RESTAURANTS || 10);
const TOTAL_CUSTOMERS = Number(process.env.SIM_CUSTOMERS || 50);
const TICK_MS = Number(process.env.SIM_TICK_MS || 5_000);
const BURST_CONCURRENCY = Number(process.env.SIM_BURST_CONCURRENCY || 20);
const TIMEOUT_MS = Number(process.env.SIM_TIMEOUT_MS || 180_000);
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const CENTER = { lat: 12.9716, lng: 77.5946 };

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function randomOffset(maxDeg = 0.02) {
  return (Math.random() - 0.5) * 2 * maxDeg;
}

function moveToward(current, target, stepDeg = 0.004) {
  const dLat = target.lat - current.lat;
  const dLng = target.lng - current.lng;
  const dist = Math.hypot(dLat, dLng);
  if (dist <= stepDeg || dist === 0) {
    return { lat: target.lat, lng: target.lng, arrived: true };
  }
  return {
    lat: Number((current.lat + (dLat / dist) * stepDeg).toFixed(6)),
    lng: Number((current.lng + (dLng / dist) * stepDeg).toFixed(6)),
    arrived: false,
  };
}

function percentile(values, p) {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return Math.round(sorted[Math.max(0, idx)]);
}

function signWebhook(rawBody) {
  const ts = Math.floor(Date.now() / 1_000);
  const hmac = crypto
    .createHmac('sha256', WEBHOOK_SECRET)
    .update(`${ts}.${rawBody}`)
    .digest('hex');
  return `t=${ts},v1=${hmac}`;
}

async function apiJson(path, { method = 'GET', token, headers = {}, body } = {}) {
  const rawBody =
    body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body);
  const res = await fetch(`${BASE_URL}${path}`, {
    method,
    headers: {
      ...(rawBody !== undefined ? { 'Content-Type': 'application/json' } : {}),
      ...(token ? { Authorization: `Bearer ${token}` } : {}),
      ...headers,
    },
    body: rawBody,
  });

  const text = await res.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch {
    json = text;
  }
  return { status: res.status, body: json };
}

async function runPool(items, concurrency, workerFn) {
  let index = 0;
  const runners = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (index < items.length) {
      const current = items[index];
      index += 1;
      await workerFn(current);
    }
  });
  await Promise.all(runners);
}

/**
 * Open a lightweight live SSE listener on GET /api/orders/:id/track and count frames.
 */
function startSseCounter(orderId, token, stats, abortController) {
  (async () => {
    try {
      const res = await fetch(
        `${BASE_URL}/api/orders/${orderId}/track?token=${encodeURIComponent(token)}`,
        { signal: abortController.signal },
      );
      if (!res.ok || !res.body) return;
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';

      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const frames = buffer.split('\n\n');
        buffer = frames.pop() ?? '';
        for (const frame of frames) {
          if (frame.split('\n').some((line) => line.startsWith('data: '))) {
            stats.sseEvents += 1;
          }
        }
      }
    } catch (err) {
      if (err?.name !== 'AbortError') {
        console.warn('[simulate] SSE listener stopped:', err.message);
      }
    }
  })();
}

async function main() {
  console.log(
    `[simulate] Starting G2 simulation against ${BASE_URL}: ${TOTAL_ORDERS} orders, ${TOTAL_RIDERS} riders, tick=${TICK_MS}ms`,
  );

  // 1. Seed actors via eval hook
  const seedRes = await apiJson('/api/eval/actors', {
    method: 'POST',
    body: {
      riders: TOTAL_RIDERS,
      restaurants: TOTAL_RESTAURANTS,
      customers: TOTAL_CUSTOMERS,
      near: CENTER,
      rider_capacity: 2,
    },
  });

  if (seedRes.status !== 201 && seedRes.status !== 200) {
    throw new Error(`Failed to seed actors (${seedRes.status}): ${JSON.stringify(seedRes.body)}`);
  }

  const { riders, restaurants, customers } = seedRes.body;

  // In-memory state & invariant trackers
  const stats = {
    created: 0,
    paid: 0,
    ready: 0,
    assigned: 0,
    delivered: 0,
    ignoredOffers: 0,
    sseEvents: 0,
    doubleAssignments: 0,
    capacityViolations: 0,
    assignmentLatenciesMs: [],
  };

  const ordersById = new Map(); // id -> { id, customer, restaurant, delivery, readyAt, assignedTo, status }
  const orderWinners = new Map(); // orderId -> riderId
  const ignoredOnce = new Set(); // offerId ignored once (~5% simulated timeout cascade)
  const riderStates = riders.map((rider) => ({
    ...rider,
    pos: { lat: CENTER.lat + randomOffset(0.015), lng: CENTER.lng + randomOffset(0.015) },
    patrolTarget: { lat: CENTER.lat + randomOffset(0.025), lng: CENTER.lng + randomOffset(0.025) },
    activeOrders: [], // { orderId, stage: 'TO_PICKUP'|'TO_DROPOFF', target, ticks }
  }));

  const abortController = new AbortController();
  let stopped = false;

  // Initial location ping so all riders are online before READY burst
  await runPool(riderStates, 25, async (r) => {
    await apiJson(`/api/riders/${r.id}/location`, {
      method: 'POST',
      token: r.token,
      body: { lat: r.pos.lat, lng: r.pos.lng },
    });
  });

  // 2. Live movement tick loop
  const movementTimer = setInterval(async () => {
    if (stopped) return;
    await runPool(riderStates, 25, async (r) => {
      if (stopped) return;
      const head = r.activeOrders[0];
      const target = head ? head.target : r.patrolTarget;
      const next = moveToward(r.pos, target, 0.005);
      r.pos = { lat: next.lat, lng: next.lng };

      if (!head && next.arrived) {
        r.patrolTarget = {
          lat: CENTER.lat + randomOffset(0.025),
          lng: CENTER.lng + randomOffset(0.025),
        };
      }

      await apiJson(`/api/riders/${r.id}/location`, {
        method: 'POST',
        token: r.token,
        body: { lat: r.pos.lat, lng: r.pos.lng },
      });
    });
  }, TICK_MS);
  movementTimer.unref?.();

  // 3. Place orders in controlled bursts, pay via HMAC webhook, and mark READY
  let sseStarted = false;
  const orderIndices = Array.from({ length: TOTAL_ORDERS }, (_, i) => i);

  await runPool(orderIndices, BURST_CONCURRENCY, async (idx) => {
    const customer = customers[idx % customers.length];
    const restaurant = restaurants[idx % restaurants.length];
    const delivery = {
      lat: Number((CENTER.lat + randomOffset(0.02)).toFixed(6)),
      lng: Number((CENTER.lng + randomOffset(0.02)).toFixed(6)),
    };

    const createRes = await apiJson('/api/orders', {
      method: 'POST',
      token: customer.token,
      headers: { 'Idempotency-Key': `sim-order-${idx}-${Date.now()}` },
      body: {
        restaurant_id: restaurant.id,
        items: [{ name: 'Simulator Combo', price: 15.5, quantity: 1 }],
        total: 15.5,
        delivery_lat: delivery.lat,
        delivery_lng: delivery.lng,
      },
    });
    if (createRes.status !== 201 && createRes.status !== 200) {
      throw new Error(`Order create failed (${createRes.status}): ${JSON.stringify(createRes.body)}`);
    }

    const orderId = createRes.body.id;
    stats.created += 1;

    if (!sseStarted) {
      sseStarted = true;
      startSseCounter(orderId, customer.token, stats, abortController);
    }

    const rawWebhook = JSON.stringify({
      id: `sim-evt-${idx}-${orderId}`,
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: 15.5 },
    });
    const payRes = await apiJson('/api/payments/webhook', {
      method: 'POST',
      headers: { 'X-Signature': signWebhook(rawWebhook) },
      body: rawWebhook,
    });
    if (payRes.status === 200) {
      stats.paid += 1;
    }

    const readyAt = Date.now();
    const readyRes = await apiJson(`/api/orders/${orderId}/status`, {
      method: 'POST',
      token: restaurant.token,
      body: { status: 'READY' },
    });
    if (readyRes.status === 200) {
      stats.ready += 1;
      ordersById.set(orderId, {
        id: orderId,
        customer,
        restaurant,
        delivery,
        readyAt,
        status: 'READY',
      });
    }
  });

  // 4. Rider polling, accepting (~5% simulated ignore rate), pickup & delivery loop
  const deadline = Date.now() + TIMEOUT_MS;
  while (Date.now() < deadline && stats.delivered < stats.ready) {
    await runPool(riderStates, 25, async (r) => {
      // Advance assigned orders toward PICKED_UP -> DELIVERED
      for (const task of [...r.activeOrders]) {
        task.ticks += 1;
        const orderMeta = ordersById.get(task.orderId);
        if (!orderMeta) continue;

        if (task.stage === 'TO_PICKUP' && task.ticks >= 1) {
          const pickupRes = await apiJson(`/api/orders/${task.orderId}/status`, {
            method: 'POST',
            token: r.token,
            body: { status: 'PICKED_UP' },
          });
          if (pickupRes.status === 200) {
            task.stage = 'TO_DROPOFF';
            task.target = orderMeta.delivery;
            task.ticks = 0;
            orderMeta.status = 'PICKED_UP';
          }
        } else if (task.stage === 'TO_DROPOFF' && task.ticks >= 1) {
          const deliverRes = await apiJson(`/api/orders/${task.orderId}/status`, {
            method: 'POST',
            token: r.token,
            body: { status: 'DELIVERED' },
          });
          if (deliverRes.status === 200) {
            r.activeOrders = r.activeOrders.filter((t) => t.orderId !== task.orderId);
            orderMeta.status = 'DELIVERED';
            stats.delivered += 1;
          }
        }
      }

      // Poll pending dispatch offers
      const offersRes = await apiJson(`/api/riders/${r.id}/offers`, {
        token: r.token,
      });
      const offers = offersRes.body?.offers ?? [];

      for (const offer of offers) {
        if (!ignoredOnce.has(offer.offer_id) && Math.random() < 0.05) {
          ignoredOnce.add(offer.offer_id);
          stats.ignoredOffers += 1;
          continue;
        }

        const acceptRes = await apiJson(`/api/riders/${r.id}/offers/${offer.offer_id}/accept`, {
          method: 'POST',
          token: r.token,
        });

        if (acceptRes.status === 200) {
          const orderMeta = ordersById.get(offer.order_id);
          const previousWinner = orderWinners.get(offer.order_id);
          if (previousWinner && previousWinner !== r.id) {
            stats.doubleAssignments += 1;
          }
          orderWinners.set(offer.order_id, r.id);

          stats.assigned += 1;
          if (orderMeta) {
            stats.assignmentLatenciesMs.push(Date.now() - orderMeta.readyAt);
          }

          r.activeOrders.push({
            orderId: offer.order_id,
            stage: 'TO_PICKUP',
            target: { lat: CENTER.lat, lng: CENTER.lng },
            ticks: 0,
          });
          if (r.activeOrders.length > r.capacity) {
            stats.capacityViolations += 1;
          }
        }
      }
    });

    await sleep(Math.min(1_000, Math.max(200, Math.floor(TICK_MS / 5))));
  }

  // 5. Clean teardown
  stopped = true;
  clearInterval(movementTimer);
  abortController.abort();

  // 6. Summary report
  const p50 = percentile(stats.assignmentLatenciesMs, 50);
  const p95 = percentile(stats.assignmentLatenciesMs, 95);

  console.log('\n================ Tomato G2 Simulation Report ================');
  console.log(`Base URL:              ${BASE_URL}`);
  console.log(`Orders Created:        ${stats.created}/${TOTAL_ORDERS}`);
  console.log(`Orders Paid:           ${stats.paid}`);
  console.log(`Orders READY:          ${stats.ready}`);
  console.log(`Orders Assigned:       ${stats.assigned}`);
  console.log(`Orders Delivered:      ${stats.delivered}`);
  console.log(`Simulated Ignores:     ${stats.ignoredOffers}`);
  console.log(`Assignment Latency:    p50=${p50}ms | p95=${p95}ms`);
  console.log(`SSE Events Received:   ${stats.sseEvents}`);
  console.log(`doubleAssignments:     ${stats.doubleAssignments}`);
  console.log(`capacityViolations:    ${stats.capacityViolations}`);
  console.log('=============================================================\n');

  if (stats.doubleAssignments > 0 || stats.capacityViolations > 0) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error('[simulate] Fatal error:', err);
  process.exitCode = 1;
});
