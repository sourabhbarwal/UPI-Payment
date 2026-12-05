'use strict';

const { spawnSync } = require('node:child_process');

const scenarios = [
  {
    name: 'successful debit and credit',
    env: { DEMO_EXPECT_STATUS: 'CREDIT_SUCCESS', DEMO_EXPECT_RESPONSE: 'SUCCESS' },
  },
  {
    name: 'credit retry succeeds',
    env: {
      DEMO_BANK_FAIL_CREDIT_COUNT: '1',
      DEMO_EXPECT_RETRY_COUNT: '1',
      DEMO_EXPECT_STATUS: 'CREDIT_SUCCESS',
      DEMO_EXPECT_RESPONSE: 'SUCCESS',
    },
  },
  {
    name: 'debit decline',
    env: {
      DEMO_BANK_FAIL_DEBIT: 'true',
      DEMO_EXPECT_STATUS: 'DEBIT_FAILED',
      DEMO_EXPECT_RESPONSE: 'FAILED',
    },
  },
  {
    name: 'credit retries lead to successful refund',
    env: {
      DEMO_BANK_FAIL_CREDIT_COUNT: '4',
      DEMO_EXPECT_RETRY_COUNT: '3',
      DEMO_EXPECT_STATUS: 'REFUNDED',
      DEMO_EXPECT_RESPONSE: 'FAILED',
    },
  },
  {
    name: 'failed refund is surfaced for manual intervention',
    env: {
      DEMO_BANK_FAIL_CREDIT_COUNT: '4',
      DEMO_BANK_FAIL_REFUND: 'true',
      DEMO_EXPECT_RETRY_COUNT: '3',
      DEMO_EXPECT_STATUS: 'MANUAL_INTERVENTION_REQUIRED',
      DEMO_EXPECT_RESPONSE: 'MANUAL_INTERVENTION_REQUIRED',
    },
  },
];

let allPassed = true;
for (const scenario of scenarios) {
  console.log(`\n--- Scenario: ${scenario.name} ---`);
  const result = spawnSync(
    process.execPath,
    ['scripts/run-demo.js'],
    {
      stdio: 'inherit',
      env: {
        ...process.env,
        DEMO_BANK_FAIL_DEBIT: 'false',
        DEMO_BANK_FAIL_CREDIT_COUNT: '0',
        DEMO_BANK_FAIL_REFUND: 'false',
        ...scenario.env,
      },
    },
  );

  if (result.error) {
    console.error(`Could not run scenario "${scenario.name}":`, result.error);
    process.exitCode = 1;
    allPassed = false;
    break;
  }
  if (result.status !== 0) {
    console.error(`Scenario "${scenario.name}" failed with exit code ${result.status}.`);
    process.exitCode = result.status === null ? 1 : result.status;
    allPassed = false;
    break;
  }
}

if (allPassed) console.log('\nAll local payment scenarios passed.');
