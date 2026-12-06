const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const repoRoot = path.resolve(__dirname, '..');

function gitTrackedFiles() {
  return execFileSync('git', ['ls-files', '-z'], { cwd: repoRoot, encoding: 'utf8' })
    .split('\0')
    .filter(Boolean);
}

function parseScalarFields(schemaText) {
  const models = {};
  for (const match of schemaText.matchAll(/model\s+(\w+)\s*\{([\s\S]*?)\n\}/g)) {
    const [, name, body] = match;
    const fields = {};
    for (const rawLine of body.split('\n')) {
      const line = rawLine.replace(/\/\/.*$/, '').trim();
      if (!line || line.startsWith('@@')) continue;
      const parts = line.split(/\s+/);
      if (parts.length < 2) continue;
      const [fieldName, fieldType] = parts;
      // Only compare scalar/enum fields (skip relation fields pointing to other models or @relation)
      if (line.includes('@relation') || /\[\]$/.test(fieldType) && !/^(String|Int|Float|Boolean|DateTime|Json)\[\]$/.test(fieldType)) {
        continue;
      }
      if (/^(String|Int|BigInt|Float|Decimal|Boolean|DateTime|Json|Bytes|Ingestion|Netflix|SharedRoom|Taste)/.test(fieldType)) {
        fields[fieldName] = fieldType;
      }
    }
    models[name] = fields;
  }
  return models;
}

test('tracked files exclude private dotenv files and common credential patterns', () => {
  const gitignore = fs.readFileSync(path.join(repoRoot, '.gitignore'), 'utf8');
  assert.match(gitignore, /^\.env$/m, '.gitignore must ignore .env');

  const tracked = gitTrackedFiles();
  for (const file of tracked) {
    assert.ok(
      !/(^|\/)\.env(\.(?!example$).*|$)/.test(file),
      `Tracked secret env file is forbidden: ${file}`
    );
  }

  const secretPatterns = [
    { name: 'OpenAI key', regex: /\bsk-(?:proj-)?[A-Za-z0-9_-]{24,}\b/ },
    { name: 'Resend key', regex: /\bre_[A-Za-z0-9]{20,}\b/ },
    { name: 'GitHub token', regex: /\bgh[pousr]_[A-Za-z0-9]{20,}\b/ },
    { name: 'Private key block', regex: /-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----/ },
  ];

  for (const file of tracked) {
    if (file === 'package-lock.json') continue;
    const fullPath = path.join(repoRoot, file);
    if (!fs.existsSync(fullPath)) continue;
    const content = fs.readFileSync(fullPath, 'utf8');
    for (const { name, regex } of secretPatterns) {
      assert.ok(!regex.test(content), `Potential ${name} found in tracked file ${file}`);
    }
  }
});

test('GitHub Actions workflows never call /api/ingest/drain and run worker with RUN_CRON_SCHEDULER=false', () => {
  const workflowDir = path.join(repoRoot, '.github/workflows');
  const files = fs.readdirSync(workflowDir).filter((f) => f.endsWith('.yml') || f.endsWith('.yaml'));
  assert.ok(files.length > 0, 'Expected GitHub Actions workflow files');

  for (const file of files) {
    const content = fs.readFileSync(path.join(workflowDir, file), 'utf8');
    assert.doesNotMatch(
      content,
      /\/api\/ingest\/drain/,
      `Workflow ${file} must never call protected /api/ingest/drain`
    );
    if (content.includes('start:worker')) {
      assert.match(
        content,
        /RUN_CRON_SCHEDULER:\s*['"]?false['"]?/,
        `Worker workflow ${file} must set RUN_CRON_SCHEDULER: false`
      );
    }
  }
});

test('Prisma schema mirrors required ingestion columns and stays in sync with sibling backend schema when present', () => {
  const runnerSchemaText = fs.readFileSync(path.join(repoRoot, 'prisma/schema.prisma'), 'utf8');
  const runnerModels = parseScalarFields(runnerSchemaText);

  assert.equal(runnerModels.Movie?.plotFull, 'String?');
  assert.equal(runnerModels.Movie?.tagline, 'String?');
  assert.equal(runnerModels.Movie?.runtimeMinutes, 'Int?');
  assert.ok(runnerModels.IngestionJob, 'IngestionJob model must exist');
  assert.ok(runnerModels.NetflixTop10Entry, 'NetflixTop10Entry model must exist');
  assert.ok(runnerModels.NetflixTitleMatch, 'NetflixTitleMatch model must exist');

  const siblingBackendSchema = path.resolve(repoRoot, '../backend-discovery-sync-release/prisma/schema.prisma');
  if (fs.existsSync(siblingBackendSchema)) {
    const backendModels = parseScalarFields(fs.readFileSync(siblingBackendSchema, 'utf8'));
    for (const [modelName, runnerFields] of Object.entries(runnerModels)) {
      assert.ok(backendModels[modelName], `Shared model ${modelName} missing from backend schema`);
      assert.deepEqual(
        runnerFields,
        backendModels[modelName],
        `Scalar fields of shared Prisma model ${modelName} drifted from backend schema`
      );
    }
  }
});
