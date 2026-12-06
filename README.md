# Streamline Ingestion Runner

GitHub Actions background worker for the shared Streamline PostgreSQL ingestion queue. The public API runs separately on Render.

## Commands

```bash
cp .env.example .env
npm ci
npm run check          # prisma generate + tsc + node --test
RUN_CRON_SCHEDULER=false npm run start:worker
```

Configure Actions secrets using `.env.example`. Apply backend migrations before running a worker that uses new columns.
