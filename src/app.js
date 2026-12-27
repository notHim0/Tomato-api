import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import cors from 'cors';
import helmet from 'helmet';
import swaggerUi from 'swagger-ui-express';
import YAML from 'yamljs';
import { env } from './config/env.js';
import { checkDbHealth } from './config/db.js';
import { checkRedisHealth } from './config/redis.js';
import { captureRawBody } from './middleware/rawBody.js';
import { requestContext } from './middleware/requestId.js';
import { errorHandler, notFoundHandler } from './middleware/errorHandler.js';
import evalRoutes from './modules/eval/eval.routes.js';
import ordersRoutes from './modules/orders/orders.routes.js';
import trackingRoutes from './modules/tracking/tracking.routes.js';
import ridersRoutes from './modules/riders/riders.routes.js';
import dispatchRoutes from './modules/dispatch/dispatch.routes.js';
import paymentsRoutes from './modules/payments/payments.routes.js';
import supportRoutes from './modules/support/support.routes.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const openApiPath = path.join(__dirname, 'docs', 'openapi.yaml');
const openApiSpec = YAML.load(openApiPath);

const app = express();

// Trust first reverse proxy (Railway / Render) so req.ip reflects real client IP.
app.set('trust proxy', 1);

// Correlation ID & safe structured HTTP request logging (placed before routes)
app.use(requestContext);

// Security headers & CORS (disable CSP strictly on /docs so Swagger UI inline assets load cleanly)
const apiHelmet = helmet();
const docsHelmet = helmet({ contentSecurityPolicy: false });
app.use((req, res, next) =>
  req.path.startsWith('/docs') ? docsHelmet(req, res, next) : apiHelmet(req, res, next),
);
app.use(
  cors({
    origin:
      env.CORS_ORIGIN === '*'
        ? true
        : env.CORS_ORIGIN.split(',').map((origin) => origin.trim()),
    allowedHeaders: [
      'Content-Type',
      'Authorization',
      'Idempotency-Key',
      'X-Signature',
      'X-Request-Id',
    ],
    methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
    exposedHeaders: [
      'X-Request-Id',
      'X-RateLimit-Limit',
      'X-RateLimit-Remaining',
      'X-RateLimit-Reset',
      'Retry-After',
    ],
  }),
);

// Parse JSON while preserving exact raw bytes on POST /api/payments/webhook for HMAC verification.
app.use(
  express.json({
    limit: '1mb',
    verify: captureRawBody,
  }),
);

// Health check verifying PostgreSQL + Redis connectivity
app.get('/health', async (_req, res) => {
  const [postgres, redis] = await Promise.all([checkDbHealth(), checkRedisHealth()]);
  const healthy = postgres.ok && redis.ok;

  return res.status(healthy ? 200 : 503).json({
    status: healthy ? 'ok' : 'degraded',
    uptime_seconds: Math.round(process.uptime()),
    timestamp: new Date().toISOString(),
    checks: {
      postgres,
      redis,
    },
  });
});

// Interactive OpenAPI 3.0 documentation (CSP already disabled above for /docs)
app.use(
  '/docs',
  swaggerUi.serve,
  swaggerUi.setup(openApiSpec, {
    customSiteTitle: 'Tomato API Docs',
  }),
);

// Feature module routes
app.use('/api/eval', evalRoutes);
app.use('/api/orders', ordersRoutes);
app.use('/api/orders', trackingRoutes);
app.use('/api/riders', ridersRoutes);
app.use('/api/dispatch', dispatchRoutes);
app.use('/api/payments', paymentsRoutes);
app.use('/api/support', supportRoutes);

// 404 & central error envelope middleware
app.use(notFoundHandler);
app.use(errorHandler);

export default app;
