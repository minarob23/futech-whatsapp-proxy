import 'dotenv/config';
import pino from 'pino';
import { PromptQueue } from './queue.js';
import {
  DEFAULT_WHATSAPP_OPTIONS,
  createWhatsAppClient,
  normalizeConfiguredJid,
  normalizePhoneDigits,
} from './whatsapp.js';

function parsePositiveInt(raw, fallback) {
  if (raw === undefined || raw === null || raw === '') return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function parseNonNegativeInt(raw, fallback) {
  if (raw === undefined || raw === null || raw === '') return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

function parseOptionalNonNegativeInt(raw) {
  if (raw === undefined || raw === null || raw === '') return null;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
}

function parseBoolean(raw, fallback) {
  if (raw === undefined || raw === null || raw === '') return fallback;
  const normalized = String(raw).trim().toLowerCase();
  if (normalized === 'true' || normalized === '1' || normalized === 'yes') return true;
  if (normalized === 'false' || normalized === '0' || normalized === 'no') return false;
  return fallback;
}

function parseString(raw, fallback) {
  if (raw === undefined || raw === null) return fallback;
  const trimmed = String(raw).trim();
  return trimmed || fallback;
}

const config = {
  targetJid: process.env.TARGET_JID || '',
  groupJid: process.env.GROUP_JID || '',
  botPhoneNumber: process.env.BOT_PHONE_NUMBER || '',
  pairingMode: parseString(process.env.PAIRING_MODE, DEFAULT_WHATSAPP_OPTIONS.pairingMode),
  triggerPrefix: parseString(process.env.TRIGGER_PREFIX, '!ai'),
  replyPrefix: typeof process.env.REPLY_PREFIX === 'string' ? process.env.REPLY_PREFIX.trim() : '',
  timeoutMessage: parseString(
    process.env.TIMEOUT_MESSAGE,
    '⏳ No response received within {seconds} seconds. Please try again.'
  ),
  allowSelfGroupTriggers: parseBoolean(
    process.env.ALLOW_SELF_GROUP_TRIGGERS,
    DEFAULT_WHATSAPP_OPTIONS.allowSelfGroupTriggers
  ),
  authDir: parseString(process.env.AUTH_DIR, 'auth_info_baileys'),
  responseTimeoutMs: parsePositiveInt(process.env.RESPONSE_TIMEOUT_MS, 30_000),
  queueDelayMs: parseOptionalNonNegativeInt(process.env.QUEUE_DELAY_MS),
  queueMinDelayMs: parseNonNegativeInt(process.env.QUEUE_MIN_DELAY_MS, 1500),
  queueMaxDelayMs: parseNonNegativeInt(process.env.QUEUE_MAX_DELAY_MS, 2000),
  notifyOnTimeout: parseBoolean(process.env.NOTIFY_ON_TIMEOUT, true),
  connectWaitTimeoutMs: parsePositiveInt(
    process.env.CONNECT_WAIT_TIMEOUT_MS,
    DEFAULT_WHATSAPP_OPTIONS.connectWaitTimeoutMs
  ),
  baseReconnectDelayMs: parsePositiveInt(
    process.env.BASE_RECONNECT_DELAY_MS,
    DEFAULT_WHATSAPP_OPTIONS.baseReconnectDelayMs
  ),
  maxReconnectDelayMs: parsePositiveInt(
    process.env.MAX_RECONNECT_DELAY_MS,
    DEFAULT_WHATSAPP_OPTIONS.maxReconnectDelayMs
  ),
  restartReconnectDelayMs: parseNonNegativeInt(
    process.env.RESTART_RECONNECT_DELAY_MS,
    DEFAULT_WHATSAPP_OPTIONS.restartReconnectDelayMs
  ),
  versionFetchTimeoutMs: parsePositiveInt(
    process.env.VERSION_FETCH_TIMEOUT_MS,
    DEFAULT_WHATSAPP_OPTIONS.versionFetchTimeoutMs
  ),
  maxStoredMessages: parsePositiveInt(
    process.env.MAX_STORED_MESSAGES,
    DEFAULT_WHATSAPP_OPTIONS.maxStoredMessages
  ),
  keyStoreBatchSize: parsePositiveInt(
    process.env.KEY_STORE_BATCH_SIZE,
    DEFAULT_WHATSAPP_OPTIONS.keyStoreBatchSize
  ),
  markOnlineOnConnect: parseBoolean(
    process.env.MARK_ONLINE_ON_CONNECT,
    DEFAULT_WHATSAPP_OPTIONS.markOnlineOnConnect
  ),
  syncFullHistory: parseBoolean(
    process.env.SYNC_FULL_HISTORY,
    DEFAULT_WHATSAPP_OPTIONS.syncFullHistory
  ),
  generateHighQualityLinkPreview: parseBoolean(
    process.env.GENERATE_LINK_PREVIEW,
    DEFAULT_WHATSAPP_OPTIONS.generateHighQualityLinkPreview
  ),
  logLevel: parseString(process.env.LOG_LEVEL, 'info'),
  baileysLogLevel: parseString(process.env.BAILEYS_LOG_LEVEL, 'warn'),
};

const logger = pino({
  level: config.logLevel,
  serializers: {
    err: pino.stdSerializers.err,
    error: pino.stdSerializers.err,
    ackErr: pino.stdSerializers.err,
    e: pino.stdSerializers.err,
  },
});

let queue;
let whatsapp;
let isShuttingDown = false;

async function shutdown(reason, exitCode = 0) {
  if (isShuttingDown) return;
  isShuttingDown = true;

  logger.info({ reason }, 'Shutting down WhatsApp Proxy Bot...');
  queue?.stop();
  await whatsapp?.stop();
  process.exit(exitCode);
}

whatsapp = createWhatsAppClient({
  authDir: config.authDir,
  groupJid: config.groupJid,
  targetJid: config.targetJid,
  botPhoneNumber: config.botPhoneNumber,
  pairingMode: config.pairingMode,
  triggerPrefix: config.triggerPrefix,
  allowSelfGroupTriggers: config.allowSelfGroupTriggers,
  maxStoredMessages: config.maxStoredMessages,
  connectWaitTimeoutMs: config.connectWaitTimeoutMs,
  baseReconnectDelayMs: config.baseReconnectDelayMs,
  maxReconnectDelayMs: config.maxReconnectDelayMs,
  restartReconnectDelayMs: config.restartReconnectDelayMs,
  versionFetchTimeoutMs: config.versionFetchTimeoutMs,
  keyStoreBatchSize: config.keyStoreBatchSize,
  markOnlineOnConnect: config.markOnlineOnConnect,
  syncFullHistory: config.syncFullHistory,
  generateHighQualityLinkPreview: config.generateHighQualityLinkPreview,
  logger,
  baileysLogLevel: config.baileysLogLevel,
  onGroupTrigger: ({ prompt, originalMsg }) => {
    queue.enqueue({ prompt, originalMsg });
  },
  onTargetMessage: ({ text }) => {
    queue.handleTargetReply(text);
  },
  onLoggedOut: ({ reason }) => {
    shutdown(reason || 'loggedOut', 0).catch((err) => {
      logger.error({ err }, 'Error during logout shutdown');
      process.exitCode = 1;
    });
  },
});

queue = new PromptQueue({
  sendToTarget: (prompt) => whatsapp.sendToTarget(prompt),
  sendToGroup: (text, originalMsg) => whatsapp.sendToGroup(text, originalMsg),
  logger: logger.child({ module: 'queue' }),
  responseTimeoutMs: config.responseTimeoutMs,
  minDelayMs: config.queueMinDelayMs,
  maxDelayMs: config.queueMaxDelayMs,
  delayMs: config.queueDelayMs,
  notifyOnTimeout: config.notifyOnTimeout,
  replyPrefix: config.replyPrefix,
  timeoutMessage: config.timeoutMessage,
});

process.on('SIGINT', () => {
  shutdown('SIGINT', 0);
});

process.on('SIGTERM', () => {
  shutdown('SIGTERM', 0);
});

process.on('unhandledRejection', (err) => {
  logger.error({ err }, 'Unhandled promise rejection');
});

process.on('uncaughtException', (err) => {
  logger.fatal({ err }, 'Uncaught exception; shutting down');
  shutdown('uncaughtException', 1);
});

async function main() {
  const configuredGroup = normalizeConfiguredJid(config.groupJid, 'g.us');
  const configuredTarget = normalizeConfiguredJid(config.targetJid, 's.whatsapp.net');
  const configuredBotPhone = normalizePhoneDigits(config.botPhoneNumber);

  logger.info(
    {
      groupJid: configuredGroup || '(unset - setup helper active)',
      targetJid: configuredTarget || '(unset)',
      botPhoneNumber: configuredBotPhone || '(unset)',
      pairingMode: config.pairingMode,
      triggerPrefix: config.triggerPrefix,
      replyPrefix: config.replyPrefix || '(none)',
      responseTimeoutMs: config.responseTimeoutMs,
      authDir: config.authDir,
    },
    'Starting FuTech WhatsApp Proxy Bot'
  );

  if (!configuredGroup) {
    logger.warn(
      'GROUP_JID is not set yet. Participating groups and incoming group JIDs will be logged once connected.'
    );
  }

  await whatsapp.connect();
}

main().catch((err) => {
  logger.fatal({ err }, 'Failed to start WhatsApp Proxy Bot');
  shutdown('startupFailure', 1);
});
