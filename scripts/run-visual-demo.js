'use strict';

const { spawn } = require('node:child_process');
const path = require('node:path');

const root = path.resolve(__dirname, '..');
const children = [];
let stopping = false;
let resolveShutdown;
const shutdownRequested = new Promise((resolve) => {
  resolveShutdown = resolve;
});

function requestShutdown() {
  if (stopping) return;
  stopping = true;
  resolveShutdown();
}

process.once('SIGINT', requestShutdown);
process.once('SIGTERM', requestShutdown);

function startProcess(label, args) {
  const child = spawn(process.execPath, args, {
    cwd: root,
    env: process.env,
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  const state = { label, child, output: '', waiters: [], exited: false };
  children.push(state);

  const receive = (chunk) => {
    const text = chunk.toString();
    state.output = `${state.output}${text}`.slice(-20000);
    process.stdout.write(`[${label}] ${text}`);
    for (const waiter of [...state.waiters]) {
      if (waiter.matches(state.output)) waiter.resolve();
    }
  };

  child.stdout.on('data', receive);
  child.stderr.on('data', receive);
  child.on('error', (error) => {
    state.failure = error;
    for (const waiter of [...state.waiters]) waiter.reject(error);
    if (!stopping) {
      process.exitCode = 1;
      console.error(`[${label}] Could not start process:`, error);
      requestShutdown();
    }
  });
  child.on('exit', (code, signal) => {
    state.exited = true;
    const error = new Error(`${label} exited before readiness (code=${code}, signal=${signal})`);
    for (const waiter of [...state.waiters]) waiter.reject(error);
    if (!stopping) {
      process.exitCode = 1;
      console.error(`[${label}] ${error.message}`);
      requestShutdown();
    }
  });

  return state;
}

function waitForOutput(state, matches, timeoutMs = 60000) {
  if (matches(state.output)) return Promise.resolve();
  if (state.failure) return Promise.reject(state.failure);
  if (state.exited) {
    return Promise.reject(new Error(`${state.label} exited before becoming ready`));
  }

  return new Promise((resolve, reject) => {
    let timer;
    const remove = () => {
      clearTimeout(timer);
      const index = state.waiters.indexOf(waiter);
      if (index >= 0) state.waiters.splice(index, 1);
    };
    const waiter = {
      matches: (output) => matches(output),
      resolve: () => {
        remove();
        resolve();
      },
      reject: (error) => {
        remove();
        reject(error);
      },
    };
    timer = setTimeout(() => {
      waiter.reject(new Error(`Timed out waiting for ${state.label} to become ready`));
    }, timeoutMs);
    state.waiters.push(waiter);
    if (matches(state.output)) waiter.resolve();
  });
}

async function stopProcess(state) {
  if (!state || state.exited || state.child.exitCode !== null || state.child.signalCode !== null) return;

  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      state.child.kill();
      reject(new Error(`${state.label} did not stop after the shutdown request`));
    }, 10000);
    state.child.once('exit', () => {
      clearTimeout(timer);
      resolve();
    });
    state.child.send('shutdown', (error) => {
      if (error && !state.exited) {
        clearTimeout(timer);
        reject(error);
      }
    });
  });
}

async function stopAll() {
  const results = await Promise.allSettled([...children].reverse().map(stopProcess));
  for (const result of results) {
    if (result.status === 'rejected') {
      process.exitCode = 1;
      console.error('Showcase shutdown failed:', result.reason);
    }
  }
}

async function main() {
  try {
    const core = startProcess('core', ['scripts/start.js']);
    await waitForOutput(
      core,
      (output) => (output.match(/Consumer has joined the group/g) || []).length >= 3,
    );

    const bank = startProcess('bank', ['scripts/run-bank-simulator.js']);
    await waitForOutput(bank, (output) => output.includes('Bank simulator is ready.'));

    const dashboard = startProcess('dashboard', ['scripts/dashboard.js']);
    await waitForOutput(dashboard, (output) => output.includes('Dashboard listening on'));

    console.log('Showcase is ready. Open the dashboard URL printed above; press Ctrl+C to stop.');
    await shutdownRequested;
  } catch (error) {
    if (!stopping) {
      process.exitCode = 1;
      console.error('Could not start the visual showcase:', error);
    }
    requestShutdown();
  } finally {
    await stopAll();
    console.log('Visual showcase stopped.');
  }
}

main();
