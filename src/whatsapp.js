import { readdir, stat, unlink } from 'node:fs/promises';
import { join } from 'node:path';
import makeWASocket, {
  Browsers,
  DisconnectReason,
  extractMessageContent,
  fetchLatestBaileysVersion,
  isJidGroup,
  isLidUser,
  jidNormalizedUser,
  makeCacheableSignalKeyStore,
  useMultiFileAuthState,
} from '@whiskeysockets/baileys';
import pino from 'pino';
import qrcode from 'qrcode-terminal';

export const DEFAULT_WHATSAPP_OPTIONS = {
  maxStoredMessages: 500,
  connectWaitTimeoutMs: 15_000,
  baseReconnectDelayMs: 2000,
  maxReconnectDelayMs: 30_000,
  restartReconnectDelayMs: 500,
  versionFetchTimeoutMs: 5000,
  keyStoreBatchSize: 64,
  markOnlineOnConnect: true,
  syncFullHistory: false,
  generateHighQualityLinkPreview: false,
  allowSelfGroupTriggers: true,
  pairingMode: 'qr',
};

/**
 * Removes truncated 0-byte JSON files left behind in auth_info_baileys if an
 * earlier concurrent write hit Windows EMFILE limits, while preserving valid auth files.
 * @param {string} authDir
 * @param {object} [logger]
 * @param {number} [batchSize=64]
 * @returns {Promise<number>}
 */
export async function cleanupEmptyAuthFiles(
  authDir,
  logger,
  batchSize = DEFAULT_WHATSAPP_OPTIONS.keyStoreBatchSize
) {
  let entries;
  try {
    entries = await readdir(authDir, { withFileTypes: true });
  } catch (err) {
    if (err?.code === 'ENOENT') return 0;
    throw err;
  }

  const safeBatchSize = Math.max(1, batchSize);
  const jsonFiles = entries
    .filter((entry) => entry.isFile() && entry.name.endsWith('.json'))
    .map((entry) => join(authDir, entry.name));

  let removedCount = 0;
  for (let i = 0; i < jsonFiles.length; i += safeBatchSize) {
    const slice = jsonFiles.slice(i, i + safeBatchSize);
    await Promise.all(
      slice.map(async (filePath) => {
        try {
          const info = await stat(filePath);
          if (info.size === 0) {
            await unlink(filePath);
            removedCount += 1;
          }
        } catch {
          // Ignore transient missing/locked file during cleanup
        }
      })
    );
  }

  if (removedCount > 0) {
    logger?.info({ authDir, removedCount }, 'Cleaned up truncated 0-byte auth files');
  }
  return removedCount;
}

/**
 * Wraps Baileys' multi-file SignalKeyStore so large initial-sync bursts (e.g. thousands
 * of LID mappings) are flushed in bounded batches instead of opening >8,192 files at once.
 * @param {object} rawKeys
 * @param {number} [batchSize=64]
 */
export function createBatchedKeyStore(rawKeys, batchSize = DEFAULT_WHATSAPP_OPTIONS.keyStoreBatchSize) {
  const safeBatchSize = Math.max(1, batchSize);
  let opChain = Promise.resolve();

  const enqueue = (fn) => {
    const run = opChain.then(fn, fn);
    opChain = run.catch(() => {});
    return run;
  };

  return {
    async get(type, ids) {
      if (!Array.isArray(ids) || ids.length === 0) return {};
      return enqueue(async () => {
        if (ids.length <= safeBatchSize) {
          return rawKeys.get(type, ids);
        }
        const merged = {};
        for (let i = 0; i < ids.length; i += safeBatchSize) {
          const slice = ids.slice(i, i + safeBatchSize);
          const partial = await rawKeys.get(type, slice);
          Object.assign(merged, partial);
        }
        return merged;
      });
    },

    async set(data) {
      if (!data || typeof data !== 'object') return;
      return enqueue(async () => {
        let currentChunk = {};
        let currentCount = 0;

        for (const category of Object.keys(data)) {
          const entries = data[category];
          if (!entries || typeof entries !== 'object') continue;

          for (const id of Object.keys(entries)) {
            if (!currentChunk[category]) {
              currentChunk[category] = {};
            }
            currentChunk[category][id] = entries[id];
            currentCount += 1;

            if (currentCount >= safeBatchSize) {
              await rawKeys.set(currentChunk);
              currentChunk = {};
              currentCount = 0;
            }
          }
        }

        if (currentCount > 0) {
          await rawKeys.set(currentChunk);
        }
      });
    },

    async clear() {
      if (typeof rawKeys.clear === 'function') {
        return enqueue(() => rawKeys.clear());
      }
    },
  };
}

/**
 * Checks whether a JID value looks configured rather than empty or a placeholder.
 * @param {string | undefined | null} jid
 * @returns {boolean}
 */
export function isConfiguredJid(jid) {
  if (typeof jid !== 'string') return false;
  const trimmed = jid.trim();
  if (!trimmed || /x{3,}/i.test(trimmed)) return false;
  return trimmed.includes('@');
}

/**
 * Normalizes a configured JID or phone number into a canonical WhatsApp JID.
 * Returns an empty string if unset or still using an example placeholder.
 * @param {string | undefined | null} rawValue
 * @param {'s.whatsapp.net' | 'g.us'} [defaultServer='s.whatsapp.net']
 * @returns {string}
 */
export function normalizeConfiguredJid(rawValue, defaultServer = 's.whatsapp.net') {
  if (typeof rawValue !== 'string') return '';
  const trimmed = rawValue.trim().replace(/^\+/, '');
  if (!trimmed || /x{3,}/i.test(trimmed)) return '';

  if (trimmed.includes('@')) {
    return jidNormalizedUser(trimmed);
  }

  if (/^\d+$/.test(trimmed)) {
    return `${trimmed}@${defaultServer}`;
  }

  return '';
}

/**
 * Normalizes a phone number into international digits (for pairing code requests).
 * Returns an empty string if unset or still using a placeholder.
 * @param {string | undefined | null} rawValue
 * @returns {string}
 */
export function normalizePhoneDigits(rawValue) {
  if (typeof rawValue !== 'string') return '';
  const trimmed = rawValue.trim();
  if (!trimmed || /x{3,}/i.test(trimmed)) return '';
  const digits = trimmed.replace(/[^\d]/g, '');
  return digits.length >= 6 ? digits : '';
}

/**
 * Extracts readable text from a Baileys WAMessage, handling wrapped types
 * (ephemeral, edited, view-once, buttons, interactive/business templates).
 * @param {object} msg
 * @returns {string | null}
 */
export function extractMessageText(msg) {
  const content = extractMessageContent(msg?.message);
  if (!content) return null;

  const candidates = [
    content.conversation,
    content.extendedTextMessage?.text,
    content.imageMessage?.caption,
    content.videoMessage?.caption,
    content.documentMessage?.caption,
  ];

  for (const text of candidates) {
    if (typeof text === 'string' && text.trim()) {
      return text.trim();
    }
  }

  if (content.interactiveMessage) {
    const parts = [
      content.interactiveMessage.header?.title,
      content.interactiveMessage.body?.text,
      content.interactiveMessage.footer?.text,
    ]
      .filter((part) => typeof part === 'string' && part.trim())
      .map((part) => part.trim());

    if (parts.length > 0) {
      return parts.join('\n\n');
    }
  }

  if (content.listMessage) {
    const parts = [content.listMessage.title, content.listMessage.description]
      .filter((part) => typeof part === 'string' && part.trim())
      .map((part) => part.trim());

    if (parts.length > 0) {
      return parts.join('\n\n');
    }
  }

  return null;
}

/**
 * Extracts the prompt if a message starts with the configured trigger prefix
 * (case-insensitive) followed by whitespace.
 * @param {string | null | undefined} text
 * @param {string} [triggerPrefix='!ai']
 * @returns {string | null}
 */
export function extractPrompt(text, triggerPrefix = '!ai') {
  if (typeof text !== 'string') return null;

  const prefix = typeof triggerPrefix === 'string' ? triggerPrefix.trim() : '!ai';
  if (!prefix) return null;

  const normalizedText = text.trimStart();
  if (normalizedText.length <= prefix.length) return null;

  if (normalizedText.slice(0, prefix.length).toLowerCase() !== prefix.toLowerCase()) {
    return null;
  }

  if (!/\s/.test(normalizedText[prefix.length])) {
    return null;
  }

  const prompt = normalizedText.slice(prefix.length).trim();
  return prompt.length > 0 ? prompt : null;
}

/**
 * Checks if a WAMessage belongs to a target JID, accounting for device suffixes
 * and WhatsApp LID / PN alternate fields in Baileys v7.
 * @param {object} msg
 * @param {string} targetJid
 * @param {(lid: string) => Promise<string | null | undefined>} [resolvePnForLid]
 * @returns {Promise<boolean>}
 */
export async function doesMessageMatchJid(msg, targetJid, resolvePnForLid) {
  const sanitizedTarget = typeof targetJid === 'string' ? targetJid.trim().replace(/^\+/, '') : '';
  const normalizedTarget = jidNormalizedUser(sanitizedTarget);
  if (!normalizedTarget) return false;

  const remoteJid = msg?.key?.remoteJid;
  if (!remoteJid) return false;

  if (jidNormalizedUser(remoteJid) === normalizedTarget) {
    return true;
  }

  const remoteJidAlt = msg?.key?.remoteJidAlt;
  if (remoteJidAlt && jidNormalizedUser(remoteJidAlt) === normalizedTarget) {
    return true;
  }

  if (isLidUser(remoteJid) && typeof resolvePnForLid === 'function') {
    try {
      const pn = await resolvePnForLid(remoteJid);
      if (pn && jidNormalizedUser(pn) === normalizedTarget) {
        return true;
      }
    } catch {
      // Ignore LID lookup failures and treat as non-match
    }
  }

  return false;
}

function getStoreKey(key) {
  if (!key?.id || !key?.remoteJid) return '';
  return `${jidNormalizedUser(key.remoteJid)}:${key.id}`;
}

/**
 * Builds the `messages.upsert` router so both other group members and self-sent
 * trigger commands work safely while avoiding bot reply loops and 1-on-1 echoes.
 * @param {object} deps
 */
export function createIncomingMessageHandler({
  normalizedGroupJid = '',
  normalizedTargetJid = '',
  triggerPrefix = '!ai',
  allowSelfGroupTriggers = DEFAULT_WHATSAPP_OPTIONS.allowSelfGroupTriggers,
  logger = pino({ level: 'info' }),
  sentMessageIds = new Set(),
  cacheMessage,
  logIncomingGroupJid,
  onGroupTrigger,
  onTargetMessage,
}) {
  return async function routeUpsert(sock, upsert) {
    const { messages = [], type } = upsert;
    if (type !== 'notify') return;

    for (const msg of messages) {
      try {
        cacheMessage?.(msg);

        if (!msg.message) continue;
        if (msg.key?.id && sentMessageIds.has(msg.key.id)) continue;

        const isFromMe = Boolean(msg.key?.fromMe);
        if (isFromMe && !allowSelfGroupTriggers) continue;

        const remoteJid = msg.key?.remoteJid;
        if (!remoteJid || remoteJid === 'status@broadcast') continue;

        if (!isFromMe && !normalizedGroupJid && isJidGroup(remoteJid)) {
          await logIncomingGroupJid?.(sock, remoteJid, msg);
        }

        if (!isFromMe && normalizedTargetJid && !isJidGroup(remoteJid)) {
          const resolvePnForLid = (lid) => sock?.signalRepository?.lidMapping?.getPNForLID(lid);
          const fromTarget = await doesMessageMatchJid(msg, normalizedTargetJid, resolvePnForLid);

          if (fromTarget) {
            const text = extractMessageText(msg);
            if (text) {
              onTargetMessage?.({ text, message: msg });
            }
            continue;
          }
        }

        if (isJidGroup(remoteJid)) {
          const normalizedRemoteGroup = jidNormalizedUser(remoteJid);
          const text = extractMessageText(msg);
          const prompt = extractPrompt(text, triggerPrefix);
          if (!prompt) continue;

          if (!normalizedGroupJid) {
            continue;
          }

          if (normalizedRemoteGroup !== normalizedGroupJid) {
            logger.info(
              {
                receivedGroupJid: normalizedRemoteGroup,
                configuredGroupJid: normalizedGroupJid,
                fromMe: isFromMe,
              },
              'Ignored trigger from another group (does not match GROUP_JID)'
            );
            continue;
          }

          if (!normalizedTargetJid) {
            logger.warn(
              { groupJid: normalizedGroupJid },
              'Received trigger in target group, but TARGET_JID is not configured in .env'
            );
            continue;
          }

          onGroupTrigger?.({ prompt, originalMsg: msg });
        }
      } catch (err) {
        logger.error({ err, messageId: msg?.key?.id }, 'Error handling incoming WhatsApp message');
      }
    }
  };
}

/**
 * Creates and manages the Baileys WhatsApp connection, auth persistence,
 * QR/pairing-code display, auto-reconnection, and group/1-on-1 message routing.
 * @param {object} config
 */
export function createWhatsAppClient({
  authDir = 'auth_info_baileys',
  groupJid = '',
  targetJid = '',
  botPhoneNumber = '',
  pairingMode = DEFAULT_WHATSAPP_OPTIONS.pairingMode,
  triggerPrefix = '!ai',
  allowSelfGroupTriggers = DEFAULT_WHATSAPP_OPTIONS.allowSelfGroupTriggers,
  maxStoredMessages = DEFAULT_WHATSAPP_OPTIONS.maxStoredMessages,
  connectWaitTimeoutMs = DEFAULT_WHATSAPP_OPTIONS.connectWaitTimeoutMs,
  baseReconnectDelayMs = DEFAULT_WHATSAPP_OPTIONS.baseReconnectDelayMs,
  maxReconnectDelayMs = DEFAULT_WHATSAPP_OPTIONS.maxReconnectDelayMs,
  restartReconnectDelayMs = DEFAULT_WHATSAPP_OPTIONS.restartReconnectDelayMs,
  versionFetchTimeoutMs = DEFAULT_WHATSAPP_OPTIONS.versionFetchTimeoutMs,
  keyStoreBatchSize = DEFAULT_WHATSAPP_OPTIONS.keyStoreBatchSize,
  markOnlineOnConnect = DEFAULT_WHATSAPP_OPTIONS.markOnlineOnConnect,
  syncFullHistory = DEFAULT_WHATSAPP_OPTIONS.syncFullHistory,
  generateHighQualityLinkPreview = DEFAULT_WHATSAPP_OPTIONS.generateHighQualityLinkPreview,
  logger = pino({ level: 'info' }),
  baileysLogLevel = 'warn',
  onGroupTrigger,
  onTargetMessage,
  onConnected,
  onLoggedOut,
}) {
  const normalizedGroupJid = normalizeConfiguredJid(groupJid, 'g.us');
  const normalizedTargetJid = normalizeConfiguredJid(targetJid, 's.whatsapp.net');
  const normalizedBotPhone = normalizePhoneDigits(botPhoneNumber);
  const normalizedPairingMode =
    typeof pairingMode === 'string' && pairingMode.trim().toLowerCase() === 'code' ? 'code' : 'qr';
  const baileysLogger = logger.child({ module: 'baileys' }, { level: baileysLogLevel });

  const messageStore = new Map();
  const sentMessageIds = new Set();
  const groupSubjectCache = new Map();
  const connectedWaiters = [];

  let currentSock = null;
  let isConnected = false;
  let isShuttingDown = false;
  let isLoggedOut = false;
  let hasCleanedAuthDir = false;
  let reconnectAttempts = 0;
  let reconnectTimer = null;

  function cacheMessage(msg) {
    if (!msg?.key?.id || !msg?.key?.remoteJid) return;
    const storeKey = getStoreKey(msg.key);
    if (!storeKey) return;

    if (messageStore.has(storeKey)) {
      messageStore.delete(storeKey);
    } else if (messageStore.size >= maxStoredMessages) {
      const oldestKey = messageStore.keys().next().value;
      messageStore.delete(oldestKey);
    }
    messageStore.set(storeKey, msg);
  }

  function trackSentMessage(sent) {
    if (!sent) return;
    cacheMessage(sent);
    const id = sent.key?.id;
    if (!id) return;
    if (sentMessageIds.size >= maxStoredMessages) {
      const oldestId = sentMessageIds.values().next().value;
      sentMessageIds.delete(oldestId);
    }
    sentMessageIds.add(id);
  }

  function resolveConnectedWaiters() {
    while (connectedWaiters.length > 0) {
      const waiter = connectedWaiters.shift();
      clearTimeout(waiter.timer);
      waiter.resolve();
    }
  }

  function rejectConnectedWaiters(err) {
    while (connectedWaiters.length > 0) {
      const waiter = connectedWaiters.shift();
      clearTimeout(waiter.timer);
      waiter.reject(err);
    }
  }

  async function waitUntilConnected(timeoutMs = connectWaitTimeoutMs) {
    if (isConnected && currentSock) {
      return currentSock;
    }
    if (isShuttingDown || isLoggedOut) {
      throw new Error('WhatsApp client is stopped or logged out');
    }

    await new Promise((resolve, reject) => {
      const entry = {
        resolve,
        reject,
        timer: null,
      };
      entry.timer = setTimeout(() => {
        const idx = connectedWaiters.indexOf(entry);
        if (idx >= 0) connectedWaiters.splice(idx, 1);
        reject(new Error(`WhatsApp socket did not reconnect within ${timeoutMs}ms`));
      }, timeoutMs);
      connectedWaiters.push(entry);
    });

    if (!currentSock || !isConnected) {
      throw new Error('WhatsApp socket unavailable');
    }
    return currentSock;
  }

  function scheduleReconnect(delayMs) {
    if (isShuttingDown || isLoggedOut) return;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
    }
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connect().catch((err) => {
        logger.error({ err }, 'Reconnect attempt failed; retrying with backoff');
        reconnectAttempts += 1;
        const nextDelay = Math.min(baseReconnectDelayMs * 2 ** reconnectAttempts, maxReconnectDelayMs);
        scheduleReconnect(nextDelay);
      });
    }, delayMs);
  }

  async function logParticipatingGroups(sock) {
    try {
      const groups = await sock.groupFetchAllParticipating();
      const entries = Object.values(groups || {});
      console.log('\n[Setup Helper] GROUP_JID is not set in .env.');
      if (entries.length === 0) {
        console.log('No participating groups found yet. Send a message in the group to log its JID.\n');
        return;
      }
      console.log('Participating WhatsApp Groups:');
      for (const group of entries) {
        groupSubjectCache.set(group.id, group.subject);
        console.log(`  - "${group.subject}" -> ${group.id}`);
      }
      console.log('Copy your group JID into .env as GROUP_JID=<group_jid>\n');
    } catch (err) {
      logger.warn({ err }, 'Could not fetch participating groups on startup');
    }
  }

  async function logIncomingGroupJid(sock, remoteJid, msg) {
    let subject = groupSubjectCache.get(remoteJid);
    if (!subject) {
      try {
        const meta = await sock.groupMetadata(remoteJid);
        subject = meta?.subject || 'Unknown Group';
        groupSubjectCache.set(remoteJid, subject);
      } catch {
        subject = 'Unknown Group';
      }
    }

    const sender = msg.pushName || msg.key?.participant || 'unknown';
    console.log(`[Setup Helper] Incoming message in Group "${subject}" (${remoteJid}) from ${sender}`);
  }

  const routeUpsert = createIncomingMessageHandler({
    normalizedGroupJid,
    normalizedTargetJid,
    triggerPrefix,
    allowSelfGroupTriggers,
    logger,
    sentMessageIds,
    cacheMessage,
    logIncomingGroupJid,
    onGroupTrigger,
    onTargetMessage,
  });

  async function handleIncomingUpsert(sock, upsert) {
    if (sock !== currentSock) return;
    await routeUpsert(sock, upsert);
  }

  async function connect() {
    if (isShuttingDown || isLoggedOut) return;

    if (!hasCleanedAuthDir) {
      hasCleanedAuthDir = true;
      await cleanupEmptyAuthFiles(authDir, logger, keyStoreBatchSize);
    }

    const { state, saveCreds } = await useMultiFileAuthState(authDir);
    const safeKeys = createBatchedKeyStore(state.keys, keyStoreBatchSize);
    const { version, isLatest } = await fetchLatestBaileysVersion({
      signal: AbortSignal.timeout(versionFetchTimeoutMs),
    });

    logger.info({ version, isLatest }, 'Initializing WhatsApp connection');

    const sock = makeWASocket({
      version,
      logger: baileysLogger,
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(safeKeys, baileysLogger),
      },
      browser: Browsers.appropriate('Chrome'),
      markOnlineOnConnect,
      syncFullHistory,
      generateHighQualityLinkPreview,
      getMessage: async (key) => {
        const stored = messageStore.get(getStoreKey(key));
        return stored?.message || undefined;
      },
    });

    currentSock = sock;
    let pairingCodeRequested = false;

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
      if (sock !== currentSock) return;

      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        if (normalizedPairingMode === 'code' && !state.creds.registered) {
          if (normalizedBotPhone) {
            if (!pairingCodeRequested) {
              pairingCodeRequested = true;
              try {
                const code = await sock.requestPairingCode(normalizedBotPhone);
                console.log(`\nWhatsApp Pairing Code for ${normalizedBotPhone}: ${code}\n`);
              } catch (err) {
                logger.error({ err }, 'Failed to request pairing code; falling back to QR');
                console.log('\nScan this QR code with your secondary WhatsApp account:\n');
                qrcode.generate(qr, { small: true });
              }
            }
          } else {
            logger.warn('PAIRING_MODE=code requires BOT_PHONE_NUMBER in .env; showing QR code instead');
            console.log('\nScan this QR code with your secondary WhatsApp account:\n');
            qrcode.generate(qr, { small: true });
          }
        } else {
          console.log('\nScan this QR code with your secondary WhatsApp account:\n');
          qrcode.generate(qr, { small: true });
        }
      }

      if (connection === 'open') {
        isConnected = true;
        reconnectAttempts = 0;
        logger.info({ userId: sock.user?.id }, 'WhatsApp connection is open and ready');

        if (!normalizedGroupJid) {
          await logParticipatingGroups(sock);
        }
        if (!normalizedTargetJid) {
          logger.warn('TARGET_JID is not configured in .env yet; forwarding is paused until set.');
        } else if (!isLidUser(normalizedTargetJid)) {
          sock.signalRepository?.lidMapping?.getLIDForPN?.(normalizedTargetJid).catch((err) => {
            logger.debug({ err, targetJid: normalizedTargetJid }, 'Could not pre-resolve target LID mapping');
          });
        }

        resolveConnectedWaiters();
        onConnected?.();
      }

      if (connection === 'close') {
        isConnected = false;

        if (isShuttingDown) {
          logger.info('WhatsApp connection closed cleanly');
          return;
        }

        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const errorMessage = lastDisconnect?.error?.message || 'Connection closed';

        if (statusCode === DisconnectReason.loggedOut) {
          isLoggedOut = true;
          logger.error(
            { statusCode },
            `Session logged out. Remove "${authDir}" and restart to link again.`
          );
          rejectConnectedWaiters(new Error('WhatsApp session logged out'));
          onLoggedOut?.({ statusCode, reason: 'loggedOut' });
          return;
        }

        if (statusCode === DisconnectReason.connectionReplaced) {
          isLoggedOut = true;
          logger.error(
            { statusCode },
            'Connection replaced by another active session. Stopping to avoid reconnect loop.'
          );
          rejectConnectedWaiters(new Error('WhatsApp connection replaced'));
          onLoggedOut?.({ statusCode, reason: 'connectionReplaced' });
          return;
        }

        const delayMs =
          statusCode === DisconnectReason.restartRequired
            ? restartReconnectDelayMs
            : Math.min(baseReconnectDelayMs * 2 ** reconnectAttempts, maxReconnectDelayMs);
        reconnectAttempts += 1;

        logger.warn(
          { statusCode, errorMessage, reconnectInMs: delayMs, attempt: reconnectAttempts },
          'WhatsApp connection closed; scheduling reconnect'
        );
        scheduleReconnect(delayMs);
      }
    });

    sock.ev.on('messages.upsert', async (upsert) => {
      await handleIncomingUpsert(sock, upsert);
    });
  }

  async function sendToTarget(text) {
    if (!normalizedTargetJid) {
      throw new Error('TARGET_JID is not configured');
    }
    const sock = await waitUntilConnected();
    const sent = await sock.sendMessage(normalizedTargetJid, { text });
    trackSentMessage(sent);
    return sent;
  }

  async function sendToGroup(text, originalMsg) {
    const targetGroupJid = normalizedGroupJid || originalMsg?.key?.remoteJid;
    if (!targetGroupJid) {
      throw new Error('GROUP_JID is not configured');
    }
    const sock = await waitUntilConnected();
    const sent = await sock.sendMessage(
      targetGroupJid,
      { text },
      originalMsg ? { quoted: originalMsg } : undefined
    );
    trackSentMessage(sent);
    return sent;
  }

  async function stop() {
    isShuttingDown = true;
    isConnected = false;

    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }

    rejectConnectedWaiters(new Error('WhatsApp client shutting down'));

    if (currentSock) {
      try {
        await currentSock.end(undefined);
      } catch (err) {
        logger.debug({ err }, 'Ignoring error while ending socket during shutdown');
      }
      currentSock = null;
    }
  }

  return {
    connect,
    stop,
    sendToTarget,
    sendToGroup,
    get isConnected() {
      return isConnected;
    },
    get config() {
      return {
        authDir,
        groupJid: normalizedGroupJid,
        targetJid: normalizedTargetJid,
        botPhoneNumber: normalizedBotPhone,
        pairingMode: normalizedPairingMode,
        triggerPrefix,
        allowSelfGroupTriggers,
      };
    },
  };
}
