import { beforeEach, describe, expect, it, vi } from "vitest";
import request from "supertest";

// Provide valid baseline env vars before importing app/env in unit/smoke tests.
process.env.NODE_ENV = "test";
process.env.DATABASE_URL =
	"postgresql://postgres:postgres@localhost:5432/tomato_test";
process.env.REDIS_URL = "redis://localhost:6379";
process.env.JWT_SECRET = "test-jwt-secret-key-at-least-16-chars";
process.env.WEBHOOK_SECRET = "whsec_aiopen_r2_test";
process.env.ENABLE_EVAL_ROUTES = "true";

const mockCheckDbHealth = vi.fn();
const mockCheckRedisHealth = vi.fn();

vi.mock("../src/config/db.js", () => ({
	checkDbHealth: mockCheckDbHealth,
	pool: { query: vi.fn(), end: vi.fn(), connect: vi.fn() },
	query: vi.fn(),
	withTransaction: vi.fn(),
	closeDb: vi.fn(),
	getSslConfig: vi.fn(() => false),
}));

vi.mock("../src/config/redis.js", () => ({
	checkRedisHealth: mockCheckRedisHealth,
	REDIS_KEYS: {
		RIDERS_GEO: "riders:geo",
		riderHeartbeat: (id) => `rider:heartbeat:${id}`,
		riderActiveOrders: (id) => `rider:active_orders:${id}`,
		orderTrackChannel: (id) => `order:track:${id}`,
	},
	redis: { ping: vi.fn(), on: vi.fn(), status: "wait", disconnect: vi.fn() },
	redisSub: { on: vi.fn(), status: "wait", disconnect: vi.fn() },
	bullConnection: { on: vi.fn(), status: "wait", disconnect: vi.fn() },
	createBullConnection: vi.fn(),
	connectRedis: vi.fn(),
	closeRedis: vi.fn(),
}));

const { default: app } = await import("../src/app.js");

describe("Baseline app smoke tests", () => {
	beforeEach(() => {
		mockCheckDbHealth.mockReset();
		mockCheckRedisHealth.mockReset();
	});

	it("GET /health returns 200 when Postgres and Redis are healthy", async () => {
		mockCheckDbHealth.mockResolvedValue({ ok: true, latencyMs: 4 });
		mockCheckRedisHealth.mockResolvedValue({ ok: true, latencyMs: 2 });

		const res = await request(app).get("/health");

		expect(res.status).toBe(200);
		expect(res.body.status).toBe("ok");
		expect(res.body.checks.postgres.ok).toBe(true);
		expect(res.body.checks.redis.ok).toBe(true);
	});

	it("GET /health returns 503 when a dependency is unhealthy", async () => {
		mockCheckDbHealth.mockResolvedValue({ ok: true, latencyMs: 4 });
		mockCheckRedisHealth.mockResolvedValue({
			ok: false,
			latencyMs: 12,
			error: "Connection refused",
		});

		const res = await request(app).get("/health");

		expect(res.status).toBe(503);
		expect(res.body.status).toBe("degraded");
		expect(res.body.checks.redis.ok).toBe(false);
	});

	it("GET /docs serves interactive Swagger UI HTML", async () => {
		const res = await request(app).get("/docs/");

		expect(res.status).toBe(200);
		expect(res.headers["content-type"]).toMatch(/text\/html/);
		expect(res.text).toContain("Tomato API Docs");
	});

	it("Unknown routes return standard JSON 404 error envelope", async () => {
		const res = await request(app).get("/api/does-not-exist");

		expect(res.status).toBe(404);
		expect(res.body).toEqual({
			error: {
				code: "NOT_FOUND",
				message: "Route GET /api/does-not-exist not found",
				details: null,
			},
		});
	});

	it("Malformed JSON returns standard JSON 400 error envelope", async () => {
		const res = await request(app)
			.post("/api/payments/webhook")
			.set("Content-Type", "application/json")
			.send("{invalid-json");

		expect(res.status).toBe(400);
		expect(res.body.error.code).toBe("INVALID_JSON");
	});
});
