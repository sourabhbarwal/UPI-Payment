'use strict';

const paymentForm = document.getElementById('paymentForm');
const amountInput = document.getElementById('amount');
const submitButton = document.getElementById('submitPayment');
const refreshButton = document.getElementById('refreshButton');
const formMessage = document.getElementById('formMessage');
const activityMessage = document.getElementById('activityMessage');
const transactionList = document.getElementById('transactionList');
const apiStatus = document.getElementById('apiStatus');
const apiStatusText = document.getElementById('apiStatusText');

const STATUS_DETAILS = {
  CREDIT_SUCCESS: { label: 'Completed', className: 'status-success' },
  DEBIT_PENDING: { label: 'Debit pending', className: 'status-pending' },
  CREDIT_PENDING: { label: 'Credit pending', className: 'status-pending' },
  REFUNDING: { label: 'Refunding', className: 'status-pending' },
  DEBIT_FAILED: { label: 'Debit declined', className: 'status-failure' },
  REFUNDED: { label: 'Refunded', className: 'status-neutral' },
  FAILED: { label: 'Failed', className: 'status-failure' },
  MANUAL_INTERVENTION_REQUIRED: { label: 'Needs review', className: 'status-attention' },
};

let transactions = [];
let selectedTransactionId = null;
let pendingTransactionId = null;
let refreshTask = null;

async function requestJson(url, options) {
  const response = await fetch(url, options);
  let body;
  try {
    body = await response.json();
  } catch {
    throw new Error('The local API returned an unreadable response.');
  }
  if (!response.ok) throw new Error(body.error || `Request failed (${response.status}).`);
  return body;
}

function statusDetails(status) {
  return STATUS_DETAILS[status] || { label: status || 'Unknown', className: 'status-neutral' };
}

function createStatusBadge(status) {
  const badge = document.createElement('span');
  const details = statusDetails(status);
  badge.className = `status-badge ${details.className}`;
  badge.textContent = details.label;
  return badge;
}

function formatAmount(minorUnits) {
  try {
    const rupees = Number(BigInt(minorUnits)) / 100;
    return new Intl.NumberFormat('en-IN', {
      style: 'currency',
      currency: 'INR',
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    }).format(rupees);
  } catch {
    return '₹—';
  }
}

function formatDate(value) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '—' : date.toLocaleString('en-IN');
}

function setApiStatus(connected) {
  apiStatus.classList.toggle('online', connected);
  apiStatus.classList.toggle('offline', !connected);
  apiStatusText.textContent = connected ? 'Local API connected' : 'Local API unavailable';
}

function setMessage(element, message, isError = false) {
  element.textContent = message;
  element.classList.toggle('error', isError);
}

function updateStats() {
  document.getElementById('statTotal').textContent = String(transactions.length);
  document.getElementById('statSuccess').textContent = String(
    transactions.filter((transaction) => transaction.status === 'CREDIT_SUCCESS').length,
  );
  document.getElementById('statProcessing').textContent = String(
    transactions.filter((transaction) => (
      ['DEBIT_PENDING', 'CREDIT_PENDING', 'REFUNDING'].includes(transaction.status)
    )).length,
  );
  document.getElementById('statAttention').textContent = String(
    transactions.filter((transaction) => transaction.status === 'MANUAL_INTERVENTION_REQUIRED').length,
  );
}

function createTransactionRow(transaction) {
  const row = document.createElement('button');
  row.type = 'button';
  row.className = 'transaction-row';
  row.classList.toggle('selected', transaction.transaction_id === selectedTransactionId);
  row.setAttribute('aria-pressed', String(transaction.transaction_id === selectedTransactionId));
  row.addEventListener('click', () => {
    selectedTransactionId = transaction.transaction_id;
    renderTransactions();
  });

  const summary = document.createElement('span');
  summary.className = 'transaction-main';
  const title = document.createElement('strong');
  title.textContent = 'Demo Payer → Demo Payee';
  const time = document.createElement('small');
  time.textContent = formatDate(transaction.created_at);
  summary.append(title, time);

  const status = createStatusBadge(transaction.status);
  status.classList.add('transaction-status');

  const amount = document.createElement('span');
  amount.className = 'transaction-amount';
  amount.textContent = formatAmount(transaction.amount);

  row.append(summary, status, amount);
  return row;
}

function renderDetails(transaction) {
  const empty = document.getElementById('detailEmpty');
  const content = document.getElementById('detailContent');
  empty.hidden = Boolean(transaction);
  content.hidden = !transaction;
  if (!transaction) return;

  document.getElementById('detailAmount').textContent = formatAmount(transaction.amount);
  const status = document.getElementById('detailStatus');
  const details = statusDetails(transaction.status);
  status.className = `status-badge ${details.className}`;
  status.textContent = details.label;
  document.getElementById('detailId').textContent = transaction.transaction_id;
  document.getElementById('detailPayer').textContent = transaction.payer_account_id;
  document.getElementById('detailPayee').textContent = transaction.payee_account_id;
  document.getElementById('detailRetries').textContent = String(transaction.retry_count || 0);
  document.getElementById('detailDebitRef').textContent = transaction.debit_bank_ref || 'Not recorded';
  document.getElementById('detailCreditRef').textContent = transaction.credit_bank_ref || 'Not recorded';
  document.getElementById('detailUpdated').textContent = formatDate(transaction.updated_at);

  const failureBox = document.getElementById('failureBox');
  failureBox.hidden = !transaction.failure_reason;
  document.getElementById('detailFailure').textContent = transaction.failure_reason || '';
}

function renderTransactions() {
  updateStats();
  transactionList.replaceChildren();

  if (transactions.length === 0) {
    const empty = document.createElement('div');
    empty.className = 'empty-state';
    const icon = document.createElement('span');
    icon.className = 'empty-graphic';
    icon.setAttribute('aria-hidden', 'true');
    icon.textContent = '↗';
    const title = document.createElement('strong');
    title.textContent = 'No transactions yet';
    const hint = document.createElement('span');
    hint.textContent = 'Submit a simulated payment to get started.';
    empty.append(icon, title, hint);
    transactionList.append(empty);
    renderDetails(null);
    return;
  }

  if (pendingTransactionId && transactions.some(
    (transaction) => transaction.transaction_id === pendingTransactionId,
  )) {
    selectedTransactionId = pendingTransactionId;
    pendingTransactionId = null;
  } else if (!pendingTransactionId && !transactions.some(
    (transaction) => transaction.transaction_id === selectedTransactionId,
  )) {
    selectedTransactionId = transactions[0].transaction_id;
  }

  for (const transaction of transactions) {
    transactionList.append(createTransactionRow(transaction));
  }
  renderDetails(transactions.find(
    (transaction) => transaction.transaction_id === selectedTransactionId,
  ));
}

async function refreshTransactions(force = false) {
  if (refreshTask) {
    if (!force) return refreshTask;
    await refreshTask;
  }

  refreshTask = (async () => {
    try {
      const result = await requestJson('/api/transactions?limit=50');
      transactions = result.transactions;
      renderTransactions();
      setMessage(activityMessage, '');
      setApiStatus(true);
    } catch (error) {
      setMessage(activityMessage, error.message, true);
      setApiStatus(false);
    }
  })();

  try {
    await refreshTask;
  } finally {
    refreshTask = null;
  }
}

async function checkApi() {
  try {
    await requestJson('/api/health');
    setApiStatus(true);
  } catch {
    setApiStatus(false);
  }
}

paymentForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  if (!paymentForm.reportValidity()) return;

  submitButton.disabled = true;
  submitButton.firstElementChild.textContent = 'Publishing request…';
  setMessage(formMessage, '');
  try {
    const result = await requestJson('/api/payments', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ amount: amountInput.value }),
    });
    selectedTransactionId = result.transactionId;
    pendingTransactionId = result.transactionId;
    setMessage(formMessage, 'Request published. Waiting for the simulated bank response.');
    await refreshTransactions(true);
  } catch (error) {
    setMessage(formMessage, error.message, true);
  } finally {
    submitButton.disabled = false;
    submitButton.firstElementChild.textContent = 'Run simulated payment';
  }
});

refreshButton.addEventListener('click', refreshTransactions);
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) {
    checkApi();
    refreshTransactions();
  }
});

checkApi();
refreshTransactions();
setInterval(() => {
  if (!document.hidden) {
    checkApi();
    refreshTransactions();
  }
}, 2500);
