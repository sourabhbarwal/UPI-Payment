'use strict';

const { spawnSync } = require('node:child_process');
const { readdirSync } = require('node:fs');
const { join } = require('node:path');

const testFiles = readdirSync('test/integration')
  .filter((name) => name.endsWith('.test.js'))
  .map((name) => join('test/integration', name));

const result = spawnSync(
  process.execPath,
  ['--test', ...testFiles],
  {
    stdio: 'inherit',
    env: { ...process.env, RUN_INTEGRATION_TESTS: '1' },
  },
);

if (result.error) {
  console.error('Failed to launch integration tests:', result.error);
  process.exitCode = 1;
} else {
  process.exitCode = result.status === null ? 1 : result.status;
}
