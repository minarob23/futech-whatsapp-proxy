import { readFile, readdir, rm, stat, unlink } from 'node:fs/promises';
import { join } from 'node:path';
import makeWASocket, {
  Browsers,
  DisconnectReason,
  extractMessageContent,
  fetchLatestBaileysVersion,
  isHostedLidUser,
  isHostedPnUser,
  isJidGroup,
  isLidUser,
  jidDecode,
  jidNormalizedUser,
  makeCacheableSignalKeyStore,
  useMultiFileAuthState,
  WAMessageStatus,
} from '@whiskeysockets/baileys';
import pino from 'pino';
import qrcode from 'qrcode-terminal';
import { useMongoAuthState } from './auth-store.js';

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
  forwardGroupContext: true,
  groupContextStyle: 'natural',
  groupMetadataTtlMs: 300_000,
  maxGroupContextMembers: 0,
  pairingMode: 'qr',
  authStoreMode: 'auto',
  mongoDbName: 'futech_whatsapp',
  mongoCollection: 'baileys_auth',
  mongoBatchSize: 500,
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
 * Checks whether a Baileys `creds` object represents a completed QR or pairing-code link.
 * Note: `requestPairingCode()` writes `creds.me.id` before the user enters the code,
 * so we require `creds.registered === true` or both `creds.me.id` and `creds.account`.
 * @param {object | null | undefined} creds
 * @returns {boolean}
 */
export function isAuthCredsPaired(creds) {
  if (!creds || typeof creds !== 'object') return false;
  if (creds.registered === true) return true;
  const hasMeId = typeof creds.me?.id === 'string' && creds.me.id.trim().length > 0;
  const hasAccount = Boolean(creds.account && typeof creds.account === 'object');
  return hasMeId && hasAccount;
}

/**
 * Deletes `authDir` when it exists without a completed QR/pairing-code session,
 * preserving valid paired sessions across restarts and shutdowns.
 * @param {string} authDir
 * @param {object} [logger]
 * @returns {Promise<boolean>} True if the directory was deleted
 */
export async function cleanupUnpairedAuthDir(authDir, logger) {
  if (typeof authDir !== 'string' || !authDir.trim()) return false;

  try {
    await stat(authDir);
  } catch (err) {
    if (err?.code === 'ENOENT') return false;
    throw err;
  }

  let paired = false;
  try {
    const rawCreds = await readFile(join(authDir, 'creds.json'), 'utf8');
    const creds = rawCreds ? JSON.parse(rawCreds) : null;
    paired = isAuthCredsPaired(creds);
  } catch {
    paired = false;
  }

  if (paired) {
    return false;
  }

  await rm(authDir, { recursive: true, force: true, maxRetries: 3, retryDelay: 100 });
  logger?.info({ authDir }, 'Removed incomplete/unpaired auth directory');
  return true;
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
 * Normalizes the pairing mode setting into 'qr', 'code', or 'both'.
 * @param {string | undefined | null} rawValue
 * @returns {'qr' | 'code' | 'both'}
 */
export function normalizePairingMode(rawValue) {
  if (typeof rawValue !== 'string') return 'qr';
  const normalized = rawValue.trim().toLowerCase();
  if (normalized === 'code' || normalized === 'both') return normalized;
  if (normalized === 'qr+code' || normalized === 'code+qr' || normalized === 'all') return 'both';
  return 'qr';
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
 * (case-insensitive) followed by whitespace, or starts with `@mention` tokens
 * followed by the standalone trigger prefix (preserving the `@mention` in the prompt).
 * @param {string | null | undefined} text
 * @param {string} [triggerPrefix='!ai']
 * @returns {string | null}
 */
export function extractPrompt(text, triggerPrefix = '!ai') {
  if (typeof text !== 'string') return null;

  const prefix = typeof triggerPrefix === 'string' ? triggerPrefix.trim() : '!ai';
  if (!prefix) return null;

  const normalizedText = text.trim();
  if (normalizedText.length <= prefix.length) return null;

  if (normalizedText.slice(0, prefix.length).toLowerCase() === prefix.toLowerCase()) {
    if (!/\s/.test(normalizedText[prefix.length])) {
      return null;
    }
    const prompt = normalizedText.slice(prefix.length).trim();
    return prompt.length > 0 ? prompt : null;
  }

  if (normalizedText.startsWith('@')) {
    const escapedPrefix = escapeRegExp(prefix);
    const triggerMatch = normalizedText.match(new RegExp(`(^|\\s)${escapedPrefix}(?=\\s|$)`, 'i'));
    if (triggerMatch && triggerMatch.index !== undefined) {
      const before = normalizedText.slice(0, triggerMatch.index).trim();
      const after = normalizedText.slice(triggerMatch.index + triggerMatch[0].length).trim();
      const combined = [before, after].filter(Boolean).join(' ').trim();
      return combined.length > 0 ? combined : null;
    }
  }

  return null;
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

  const normalizedRemote = jidNormalizedUser(remoteJid);
  if (normalizedRemote === normalizedTarget) {
    return true;
  }

  if (
    isHostedPnUser(normalizedRemote) &&
    !isAnyLidUser(normalizedTarget) &&
    getJidUserPart(normalizedRemote) === getJidUserPart(normalizedTarget)
  ) {
    return true;
  }

  const remoteJidAlt = msg?.key?.remoteJidAlt;
  if (remoteJidAlt && jidNormalizedUser(remoteJidAlt) === normalizedTarget) {
    return true;
  }

  if (isAnyLidUser(remoteJid) && typeof resolvePnForLid === 'function') {
    try {
      const pn = await resolvePnForLid(remoteJid);
      if (pn) {
        const normalizedPn = jidNormalizedUser(pn);
        if (
          normalizedPn === normalizedTarget ||
          (isHostedPnUser(normalizedPn) &&
            !isAnyLidUser(normalizedTarget) &&
            getJidUserPart(normalizedPn) === getJidUserPart(normalizedTarget))
        ) {
          return true;
        }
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

function getJidUserPart(jid) {
  if (typeof jid !== 'string' || !jid) return '';
  const atIndex = jid.indexOf('@');
  return atIndex >= 0 ? jid.slice(0, atIndex) : jid;
}

function isSameExactDeviceJid(jidA, jidB) {
  if (typeof jidA !== 'string' || typeof jidB !== 'string') return false;
  const a = jidDecode(jidA);
  const b = jidDecode(jidB);
  if (!a || !b) return false;
  return a.user === b.user && a.server === b.server && (a.device || 0) === (b.device || 0);
}

/**
 * Removes the bot's own exact active device JIDs from per-device group recipient lists
 * to work around Baileys v7 `extractDeviceJids` omitting `jidDecode(myLid)` when filtering self.
 * @param {string[]} recipientJids
 * @param {Array<string | undefined | null>} ownJids
 * @returns {string[]}
 */
export function filterOwnDeviceRecipients(recipientJids, ownJids) {
  if (!Array.isArray(recipientJids) || recipientJids.length === 0) return [];
  const validOwn = (Array.isArray(ownJids) ? ownJids : []).filter(
    (jid) => typeof jid === 'string' && jid.trim()
  );
  if (validOwn.length === 0) return recipientJids;
  return recipientJids.filter((jid) => !validOwn.some((own) => isSameExactDeviceJid(jid, own)));
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function isAnyLidUser(jid) {
  return Boolean(jid && (isLidUser(jid) || isHostedLidUser(jid)));
}

function getParticipantRole(participant) {
  if (!participant || typeof participant !== 'object') return '';
  if (participant.admin === 'superadmin' || participant.isSuperAdmin) return 'superadmin';
  if (participant.admin === 'admin' || participant.isAdmin) return 'admin';
  return 'member';
}

function findMatchingParticipant(participants, candidateJids) {
  if (!Array.isArray(participants) || participants.length === 0 || candidateJids.length === 0) {
    return null;
  }
  const candidateKeys = new Set();
  for (const jid of candidateJids) {
    if (typeof jid !== 'string' || !jid.trim()) continue;
    const normalized = jidNormalizedUser(jid.trim());
    if (!normalized) continue;
    candidateKeys.add(normalized);
    const user = getJidUserPart(normalized);
    if (user) {
      candidateKeys.add(`${isAnyLidUser(normalized) ? 'lid' : 'pn'}:${user}`);
    }
  }
  return (
    participants.find((participant) => {
      const ids = [participant?.id, participant?.lid, participant?.phoneNumber]
        .filter((jid) => typeof jid === 'string' && jid.trim())
        .map((jid) => jidNormalizedUser(jid.trim()));
      return ids.some((id) => {
        if (candidateKeys.has(id)) return true;
        const user = getJidUserPart(id);
        if (!user) return false;
        return candidateKeys.has(`${isAnyLidUser(id) ? 'lid' : 'pn'}:${user}`);
      });
    }) || null
  );
}

/**
 * Extracts `contextInfo` from an incoming Baileys WAMessage regardless of wrapper type.
 * @param {object | null | undefined} msg
 * @returns {object | null}
 */
export function extractMessageContextInfo(msg) {
  const content = extractMessageContent(msg?.message);
  if (!content || typeof content !== 'object') return null;

  for (const value of Object.values(content)) {
    if (value && typeof value === 'object' && value.contextInfo && typeof value.contextInfo === 'object') {
      return value.contextInfo;
    }
  }
  return null;
}

/**
 * Formats a WhatsApp JID into a human-readable phone number (+digits) when it is
 * a PN JID, or returns the normalized JID otherwise (e.g., for LID JIDs).
 * @param {string | undefined | null} jid
 * @returns {string}
 */
export function formatJidDisplay(jid) {
  if (typeof jid !== 'string') return '';
  const trimmed = jid.trim().replace(/^\+/, '');
  if (!trimmed) return '';
  const normalized = jidNormalizedUser(trimmed);
  if (!normalized) return '';
  if (normalized.endsWith('@s.whatsapp.net')) {
    const user = normalized.slice(0, normalized.indexOf('@'));
    if (/^\d+$/.test(user)) {
      return `+${user}`;
    }
  }
  return normalized;
}

function lookupCachedName(contactNameCache, jids) {
  if (!contactNameCache || typeof contactNameCache.get !== 'function') return '';
  for (const jid of jids) {
    if (!jid) continue;
    const found = contactNameCache.get(jid);
    if (typeof found === 'string' && found.trim()) {
      return found.trim();
    }
  }
  return '';
}

/**
 * Resolves a WhatsApp participant's canonical PN/LID JID, display name, and group role.
 * @param {object | null | undefined} sock
 * @param {Array<string | null | undefined>} candidateJids
 * @param {object} [options]
 * @returns {Promise<{ jid: string, lid: string, rawUsers: string[], displayId: string, name: string, role: string, inGroup: boolean }>}
 */
export async function resolveUserIdentity(
  sock,
  candidateJids,
  { participants = [], contactNameCache, fallbackName = '' } = {}
) {
  const normalizedCandidates = [
    ...new Set(
      (Array.isArray(candidateJids) ? candidateJids : [candidateJids])
        .filter((jid) => typeof jid === 'string' && jid.trim())
        .map((jid) => jidNormalizedUser(jid.trim().replace(/^\+/, '')))
        .filter(Boolean)
    ),
  ];

  const matchedParticipant = findMatchingParticipant(participants, normalizedCandidates);
  const participantIds = matchedParticipant
    ? [matchedParticipant.phoneNumber, matchedParticipant.id, matchedParticipant.lid]
        .filter((jid) => typeof jid === 'string' && jid.trim())
        .map((jid) => jidNormalizedUser(jid.trim()))
    : [];

  const allKnownJids = [...new Set([...normalizedCandidates, ...participantIds])];
  let resolvedJid = allKnownJids.find((jid) => !isAnyLidUser(jid)) || allKnownJids[0] || '';
  const lidJid = allKnownJids.find((jid) => isAnyLidUser(jid)) || '';

  if (
    resolvedJid &&
    isAnyLidUser(resolvedJid) &&
    lidJid &&
    typeof sock?.signalRepository?.lidMapping?.getPNForLID === 'function'
  ) {
    try {
      const pn = await sock.signalRepository.lidMapping.getPNForLID(lidJid);
      if (pn) {
        resolvedJid = jidNormalizedUser(pn);
      }
    } catch {
      // Ignore LID lookup failures and fall back to raw LID
    }
  }

  const finalJids = [...new Set([resolvedJid, lidJid, ...allKnownJids].filter(Boolean))];
  const rawUsers = [...new Set(finalJids.map((jid) => getJidUserPart(jid)).filter(Boolean))];

  const cleanFallback = typeof fallbackName === 'string' ? fallbackName.trim() : '';
  const participantName =
    (typeof matchedParticipant?.name === 'string' && matchedParticipant.name.trim()) ||
    (typeof matchedParticipant?.notify === 'string' && matchedParticipant.notify.trim()) ||
    (typeof matchedParticipant?.verifiedName === 'string' && matchedParticipant.verifiedName.trim()) ||
    '';
  const cachedName = lookupCachedName(contactNameCache, finalJids);

  const name = cleanFallback || participantName || cachedName;
  const displayId = formatJidDisplay(resolvedJid);
  const role = matchedParticipant ? getParticipantRole(matchedParticipant) : '';

  return {
    jid: resolvedJid,
    lid: lidJid,
    rawUsers,
    displayId,
    name,
    role,
    inGroup: Boolean(matchedParticipant),
  };
}

function formatIdentityLabel(identity, { includeRole = false } = {}) {
  if (!identity) return '';
  const name = typeof identity.name === 'string' ? identity.name.trim() : '';
  const displayId = typeof identity.displayId === 'string' ? identity.displayId.trim() : '';

  let label = '';
  if (name && displayId && name !== displayId) {
    label = `${name} (${displayId})`;
  } else {
    label = name || displayId;
  }

  if (label && includeRole && identity.role) {
    label = `${label} [${identity.role}]`;
  }
  return label;
}

async function loadGroupMetadataAndSender(sock, msg, { getGroupMetadata, contactNameCache } = {}) {
  const rawRemoteJid = msg?.key?.remoteJid;
  const groupJid = rawRemoteJid ? jidNormalizedUser(rawRemoteJid) : '';
  const isFromMe = Boolean(msg?.key?.fromMe);

  let groupMetadata = null;
  if (groupJid && isJidGroup(groupJid)) {
    try {
      if (typeof getGroupMetadata === 'function') {
        groupMetadata = await getGroupMetadata(groupJid);
      } else if (typeof sock?.groupMetadata === 'function') {
        groupMetadata = await sock.groupMetadata(groupJid);
      }
    } catch {
      groupMetadata = null;
    }
  }

  const groupName = typeof groupMetadata?.subject === 'string' ? groupMetadata.subject.trim() : '';
  const participants = Array.isArray(groupMetadata?.participants) ? groupMetadata.participants : [];
  const rawPushName = typeof msg?.pushName === 'string' ? msg.pushName.trim() : '';
  const fallbackUserName = isFromMe && typeof sock?.user?.name === 'string' ? sock.user.name.trim() : '';

  const sender = await resolveUserIdentity(
    sock,
    [msg?.key?.participantAlt, msg?.key?.participant, isFromMe ? sock?.user?.id : ''],
    {
      participants,
      contactNameCache,
      fallbackName: rawPushName || fallbackUserName,
    }
  );

  return { groupJid, groupName, participants, sender };
}

/**
 * Resolves group name, group JID, and sender display info for a group WAMessage.
 * Gracefully falls back when metadata or LID mappings are unavailable.
 * @param {object | null | undefined} sock
 * @param {object | null | undefined} msg
 * @param {object} [options]
 * @param {(groupJid: string) => Promise<object | null | undefined>} [options.getGroupMetadata]
 * @param {Map<string, string>} [options.contactNameCache]
 * @returns {Promise<{ groupName: string, groupJid: string, senderName: string, senderId: string }>}
 */
export async function resolveGroupMessageContext(sock, msg, { getGroupMetadata, contactNameCache } = {}) {
  const { groupName, groupJid, sender } = await loadGroupMetadataAndSender(sock, msg, {
    getGroupMetadata,
    contactNameCache,
  });

  return {
    groupName,
    groupJid,
    senderName: sender.name,
    senderId: sender.displayId,
  };
}

/**
 * Resolves full group context: group metadata, target bot membership/role in the group,
 * sender identity, resolved @mentions, quoted message author/text, and member list.
 * @param {object | null | undefined} sock
 * @param {object | null | undefined} msg
 * @param {object} [options]
 * @returns {Promise<object>}
 */
export async function resolveRichGroupContext(
  sock,
  msg,
  {
    getGroupMetadata,
    targetJid = '',
    contactNameCache,
    maxMembers = DEFAULT_WHATSAPP_OPTIONS.maxGroupContextMembers,
  } = {}
) {
  const { groupJid, groupName, participants, sender } = await loadGroupMetadataAndSender(sock, msg, {
    getGroupMetadata,
    contactNameCache,
  });

  const normalizedTarget = normalizeConfiguredJid(targetJid, 's.whatsapp.net');
  let targetMember = null;
  let targetLid = '';
  const targetCandidates = [];
  if (normalizedTarget) {
    targetCandidates.push(normalizedTarget);
    if (!isLidUser(normalizedTarget) && typeof sock?.signalRepository?.lidMapping?.getLIDForPN === 'function') {
      try {
        let lid = await sock.signalRepository.lidMapping.getLIDForPN(normalizedTarget);
        if (!lid && typeof sock?.getUSyncDevices === 'function') {
          await sock.getUSyncDevices([normalizedTarget], true, false).catch(() => {});
          lid = await sock.signalRepository.lidMapping.getLIDForPN(normalizedTarget);
        }
        if (lid) {
          targetLid = jidNormalizedUser(lid);
          targetCandidates.push(targetLid);
        }
      } catch {
        // Ignore LID lookup failure
      }
    }

    let targetIdentity = await resolveUserIdentity(sock, targetCandidates, {
      participants,
      contactNameCache,
    });

    if (!targetIdentity.inGroup && participants.length > 0) {
      const lidOnlyParticipants = participants
        .filter((p) => p?.id && isLidUser(jidNormalizedUser(p.id)) && !p?.phoneNumber)
        .sort((a, b) => {
          const aAdmin = getParticipantRole(a) !== 'member' ? 0 : 1;
          const bAdmin = getParticipantRole(b) !== 'member' ? 0 : 1;
          return aAdmin - bAdmin;
        });

      const lidMapping = sock?.signalRepository?.lidMapping;
      if (lidOnlyParticipants.length > 0 && typeof lidMapping?.getPNsForLIDs === 'function') {
        try {
          const lidIds = lidOnlyParticipants.map((p) => jidNormalizedUser(p.id));
          const pairs = await lidMapping.getPNsForLIDs(lidIds);
          const matchedPair = Array.isArray(pairs)
            ? pairs.find((pair) => pair?.pn && jidNormalizedUser(pair.pn) === normalizedTarget)
            : null;
          if (matchedPair?.lid) {
            targetLid = jidNormalizedUser(matchedPair.lid);
            targetCandidates.push(targetLid);
            targetIdentity = await resolveUserIdentity(sock, targetCandidates, {
              participants,
              contactNameCache,
            });
          }
        } catch {
          // Ignore batch LID lookup failure
        }
      } else if (lidOnlyParticipants.length > 0 && typeof lidMapping?.getPNForLID === 'function') {
        for (const participant of lidOnlyParticipants) {
          try {
            const normalizedLid = jidNormalizedUser(participant.id);
            const pn = await lidMapping.getPNForLID(normalizedLid);
            if (pn && jidNormalizedUser(pn) === normalizedTarget) {
              targetLid = normalizedLid;
              targetCandidates.push(targetLid);
              targetIdentity = await resolveUserIdentity(sock, targetCandidates, {
                participants,
                contactNameCache,
              });
              break;
            }
          } catch {
            // Ignore individual LID lookup error
          }
        }
      }
    }

    if (targetIdentity.inGroup) {
      targetMember = targetIdentity;
    }
  }

  const contextInfo = extractMessageContextInfo(msg);
  const rawMentionedJids = Array.isArray(contextInfo?.mentionedJid) ? contextInfo.mentionedJid : [];
  const uniqueMentionedJids = [
    ...new Set(
      rawMentionedJids
        .filter((jid) => typeof jid === 'string' && jid.trim())
        .map((jid) => jidNormalizedUser(jid.trim()))
    ),
  ];

  const mentions = [];
  for (const mentionedJid of uniqueMentionedJids) {
    const identity = await resolveUserIdentity(sock, [mentionedJid], {
      participants,
      contactNameCache,
    });
    const isTarget = Boolean(
      normalizedTarget &&
        (identity.jid === normalizedTarget ||
          (targetMember && identity.lid && identity.lid === targetMember.lid))
    );
    mentions.push({ ...identity, isTarget });
  }

  let quoted = null;
  if (contextInfo?.quotedMessage) {
    const quotedText = extractMessageText({ message: contextInfo.quotedMessage });
    const quotedAuthor = contextInfo.participant
      ? await resolveUserIdentity(sock, [contextInfo.participant], {
          participants,
          contactNameCache,
        })
      : null;
    if (quotedText || quotedAuthor) {
      quoted = {
        authorLabel: formatIdentityLabel(quotedAuthor),
        text: quotedText || '',
      };
    }
  }

  const totalMembers = participants.length;
  let members = [];
  if (totalMembers > 0 && maxMembers > 0) {
    const mentionedSet = new Set(mentions.flatMap((m) => [m.jid, m.lid].filter(Boolean)));
    const targetSet = new Set(targetCandidates);
    const senderSet = new Set([sender.jid, sender.lid].filter(Boolean));

    const scoreParticipant = (p) => {
      const ids = [p?.phoneNumber, p?.id, p?.lid]
        .filter((jid) => typeof jid === 'string' && jid.trim())
        .map((jid) => jidNormalizedUser(jid.trim()));
      if (ids.some((id) => targetSet.has(id))) return 0;
      const role = getParticipantRole(p);
      if (role === 'superadmin') return 1;
      if (role === 'admin') return 2;
      if (ids.some((id) => senderSet.has(id) || mentionedSet.has(id))) return 3;
      return 4;
    };

    const sortedParticipants = [...participants].sort((a, b) => scoreParticipant(a) - scoreParticipant(b));
    const sliced = sortedParticipants.slice(0, maxMembers);
    members = await Promise.all(
      sliced.map((participant) =>
        resolveUserIdentity(sock, [participant.phoneNumber, participant.id, participant.lid], {
          participants: [participant],
          contactNameCache,
        })
      )
    );
  }

  return {
    groupName,
    groupJid,
    senderName: sender.name,
    senderId: sender.displayId,
    senderRole: sender.role,
    targetLid,
    targetMember,
    mentions,
    quoted,
    members,
    totalMembers,
  };
}

/**
 * Replaces raw `@<lid_or_phone>` tokens in a prompt with readable `@Name (+phone)` labels.
 * @param {string} prompt
 * @param {Array<object>} [mentions]
 * @returns {string}
 */
export function enrichPromptMentions(prompt, mentions) {
  if (typeof prompt !== 'string' || !prompt) return '';
  if (!Array.isArray(mentions) || mentions.length === 0) return prompt;

  const replacementByUser = new Map();
  for (const mention of mentions) {
    const label = formatIdentityLabel(mention);
    if (!label || !Array.isArray(mention?.rawUsers)) continue;
    for (const rawUser of mention.rawUsers) {
      if (rawUser) {
        replacementByUser.set(rawUser, `@${label}`);
      }
    }
  }

  if (replacementByUser.size === 0) return prompt;

  const pattern = [...replacementByUser.keys()]
    .sort((a, b) => b.length - a.length)
    .map(escapeRegExp)
    .join('|');
  const regex = new RegExp(`@(${pattern})(?![\\dA-Za-z_])`, 'g');

  return prompt.replace(regex, (fullMatch, matchedUser) => replacementByUser.get(matchedUser) || fullMatch);
}

/**
 * Normalizes the group context formatting style into 'natural', 'structured', or 'raw'.
 * @param {string | undefined | null} rawValue
 * @returns {'natural' | 'structured' | 'raw'}
 */
export function normalizeGroupContextStyle(rawValue) {
  if (typeof rawValue !== 'string') return 'natural';
  const normalized = rawValue.trim().toLowerCase();
  if (normalized === 'structured') return 'structured';
  if (normalized === 'raw' || normalized === 'none' || normalized === 'off') return 'raw';
  return 'natural';
}

/**
 * Prepends WhatsApp group context to a forwarded prompt using either a conversational
 * 'natural' header (avoids bracketed system-like tags that AI filters may block),
 * a 'structured' metadata block, or 'raw' (prompt only with enriched mentions).
 * @param {string} prompt
 * @param {object} [context]
 * @param {object} [options]
 * @param {'natural' | 'structured' | 'raw'} [options.style]
 * @returns {string}
 */
export function formatTargetPrompt(
  prompt,
  context,
  { style = DEFAULT_WHATSAPP_OPTIONS.groupContextStyle } = {}
) {
  const cleanPrompt = typeof prompt === 'string' ? prompt.trim() : '';
  if (!cleanPrompt) return '';

  const enrichedPrompt = enrichPromptMentions(cleanPrompt, context?.mentions);
  const resolvedStyle = normalizeGroupContextStyle(style);
  if (!context || typeof context !== 'object' || resolvedStyle === 'raw') {
    return enrichedPrompt;
  }

  const groupName = typeof context.groupName === 'string' ? context.groupName.trim() : '';
  const groupJid = typeof context.groupJid === 'string' ? context.groupJid.trim() : '';
  const senderName = typeof context.senderName === 'string' ? context.senderName.trim() : '';
  const senderId = typeof context.senderId === 'string' ? context.senderId.trim() : '';
  const senderRole = typeof context.senderRole === 'string' ? context.senderRole.trim() : '';

  if (resolvedStyle === 'natural') {
    const senderLabel = formatIdentityLabel({ name: senderName, displayId: senderId });
    const groupLabel = groupName || groupJid;
    const parts = [];
    if (senderLabel && groupLabel) {
      parts.push(`${senderLabel} في جروب "${groupLabel}"`);
    } else if (senderLabel) {
      parts.push(senderLabel);
    } else if (groupLabel) {
      parts.push(`في جروب "${groupLabel}"`);
    }

    if (context.quoted && (context.quoted.text || context.quoted.authorLabel)) {
      const rawQuoted = typeof context.quoted.text === 'string' ? context.quoted.text.trim() : '';
      const clippedQuoted = rawQuoted.length > 240 ? `${rawQuoted.slice(0, 237)}...` : rawQuoted;
      const authorPrefix = context.quoted.authorLabel ? `${context.quoted.authorLabel}: ` : '';
      if (clippedQuoted) {
        parts.push(`(ردًا على ${authorPrefix}"${clippedQuoted}")`);
      } else if (context.quoted.authorLabel) {
        parts.push(`(ردًا على ${context.quoted.authorLabel})`);
      }
    }

    if (parts.length === 0) {
      return enrichedPrompt;
    }

    return `${parts.join(' ')}:\n${enrichedPrompt}`;
  }

  const lines = [];
  if (groupName && groupJid) {
    lines.push(`Group: ${groupName} (${groupJid})`);
  } else if (groupName) {
    lines.push(`Group: ${groupName}`);
  } else if (groupJid) {
    lines.push(`Group: ${groupJid}`);
  }

  if (context.targetMember?.inGroup) {
    const targetLabel = formatIdentityLabel(context.targetMember);
    const roleLabel = context.targetMember.role || 'member';
    lines.push(`Your WhatsApp Number in This Group: ${targetLabel} (role: ${roleLabel})`);
  }

  let senderLine = '';
  if (senderName && senderId && senderName !== senderId) {
    senderLine = `${senderName} (${senderId})`;
  } else {
    senderLine = senderName || senderId;
  }
  if (senderLine) {
    lines.push(`Sender: ${senderRole ? `${senderLine} [${senderRole}]` : senderLine}`);
  }

  if (Array.isArray(context.mentions) && context.mentions.length > 0) {
    const mentionLabels = context.mentions
      .map((mention) => {
        const base = formatIdentityLabel(mention, { includeRole: true });
        if (!base) return '';
        return mention.isTarget ? `${base} (this AI / target bot)` : base;
      })
      .filter(Boolean);
    if (mentionLabels.length > 0) {
      lines.push(`Mentioned: ${mentionLabels.join(', ')}`);
    }
  }

  if (context.quoted && (context.quoted.text || context.quoted.authorLabel)) {
    const rawQuoted = typeof context.quoted.text === 'string' ? context.quoted.text.trim() : '';
    const clippedQuoted = rawQuoted.length > 400 ? `${rawQuoted.slice(0, 397)}...` : rawQuoted;
    const authorPrefix = context.quoted.authorLabel ? `${context.quoted.authorLabel}: ` : '';
    if (clippedQuoted) {
      lines.push(`Replying to ${authorPrefix}"${clippedQuoted}"`);
    } else if (context.quoted.authorLabel) {
      lines.push(`Replying to ${context.quoted.authorLabel}`);
    }
  }

  if (Array.isArray(context.members) && context.members.length > 0) {
    const memberLabels = context.members
      .map((member) => formatIdentityLabel(member, { includeRole: true }))
      .filter(Boolean);
    if (memberLabels.length > 0) {
      const total = typeof context.totalMembers === 'number' && context.totalMembers > 0
        ? context.totalMembers
        : memberLabels.length;
      const suffix = total > memberLabels.length ? `, ... (+${total - memberLabels.length} more)` : '';
      lines.push(`Group Members (${total}): ${memberLabels.join(', ')}${suffix}`);
    }
  } else if (typeof context.totalMembers === 'number' && context.totalMembers > 0) {
    lines.push(`Group Size: ${context.totalMembers} members`);
  }

  if (lines.length === 0) {
    return enrichedPrompt;
  }

  return `[Forwarded from WhatsApp Group]\n${lines.join('\n')}\n\n${enrichedPrompt}`;
}

/**
 * Converts `@+digits` or `@digits` references in an outgoing group reply into native
 * WhatsApp `mentions` JIDs when those numbers match participants in the group.
 * @param {string} text
 * @param {object | null | undefined} groupMetadata
 * @returns {{ text: string, mentions?: string[] }}
 */
export function buildOutgoingGroupMessage(text, groupMetadata) {
  if (typeof text !== 'string' || !text) {
    return { text: '' };
  }

  const participants = Array.isArray(groupMetadata?.participants) ? groupMetadata.participants : [];
  if (participants.length === 0) {
    return { text };
  }

  const preferLid = groupMetadata?.addressingMode === 'lid';
  const participantByDigits = new Map();

  for (const participant of participants) {
    const normalizedId = participant?.id ? jidNormalizedUser(participant.id) : '';
    const normalizedLid = participant?.lid ? jidNormalizedUser(participant.lid) : '';
    const normalizedPn = participant?.phoneNumber ? jidNormalizedUser(participant.phoneNumber) : '';

    let mentionJid = '';
    if (preferLid) {
      mentionJid =
        (normalizedLid && isLidUser(normalizedLid) && normalizedLid) ||
        (normalizedId && isLidUser(normalizedId) && normalizedId) ||
        normalizedPn ||
        normalizedId;
    } else {
      mentionJid =
        (normalizedPn && !isLidUser(normalizedPn) && normalizedPn) ||
        (normalizedId && !isLidUser(normalizedId) && normalizedId) ||
        normalizedId ||
        normalizedLid;
    }

    if (!mentionJid) continue;
    const mentionUser = getJidUserPart(mentionJid);
    if (!mentionUser) continue;

    for (const jid of [normalizedPn, normalizedId, normalizedLid]) {
      const digits = getJidUserPart(jid);
      if (digits && /^\d+$/.test(digits)) {
        participantByDigits.set(digits, { mentionJid, mentionUser });
      }
    }
  }

  if (participantByDigits.size === 0) {
    return { text };
  }

  const mentions = new Set();
  const formattedText = text.replace(/@\+?(\d{7,16})(?![\dA-Za-z_])/g, (fullMatch, digits) => {
    const match = participantByDigits.get(digits);
    if (!match) return fullMatch;
    mentions.add(match.mentionJid);
    return `@${match.mentionUser}`;
  });

  if (mentions.size === 0) {
    return { text };
  }

  return {
    text: formattedText,
    mentions: [...mentions],
  };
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
  maxStoredMessages = DEFAULT_WHATSAPP_OPTIONS.maxStoredMessages,
  logger = pino({ level: 'info' }),
  sentMessageIds = new Set(),
  cacheMessage,
  logIncomingGroupJid,
  onGroupTrigger,
  onTargetMessage,
}) {
  const seenMessageKeys = new Set();

  function markSeenMessage(msg) {
    const storeKey = getStoreKey(msg?.key);
    if (!storeKey) return false;
    if (seenMessageKeys.has(storeKey)) return true;
    if (seenMessageKeys.size >= maxStoredMessages) {
      const oldest = seenMessageKeys.values().next().value;
      seenMessageKeys.delete(oldest);
    }
    seenMessageKeys.add(storeKey);
    return false;
  }

  return async function routeUpsert(sock, upsert) {
    const { messages = [], type } = upsert;
    if (type !== 'notify') {
      if (Array.isArray(messages)) {
        for (const msg of messages) {
          const remoteJid = msg?.key?.remoteJid;
          if (!msg?.message || !remoteJid) continue;

          if (isJidGroup(remoteJid)) {
            if (normalizedGroupJid && jidNormalizedUser(remoteJid) === normalizedGroupJid) {
              const prompt = extractPrompt(extractMessageText(msg), triggerPrefix);
              if (prompt) {
                logger.info(
                  {
                    upsertType: type,
                    groupJid: remoteJid,
                    participant: msg.key?.participantAlt || msg.key?.participant,
                    fromMe: Boolean(msg.key?.fromMe),
                    messageId: msg.key?.id,
                  },
                  'Observed trigger in GROUP_JID outside notify upsert (skipped historical/append sync)'
                );
              }
            }
            continue;
          }

          if (normalizedTargetJid && !msg.key?.fromMe) {
            const resolvePnForLid = (lid) => sock?.signalRepository?.lidMapping?.getPNForLID(lid);
            const matched = await doesMessageMatchJid(msg, normalizedTargetJid, resolvePnForLid).catch(
              () => false
            );
            if (matched) {
              logger.info(
                {
                  upsertType: type,
                  messageId: msg.key?.id,
                  remoteJid,
                  remoteJidAlt: msg.key?.remoteJidAlt,
                },
                'Observed 1-on-1 message from TARGET_JID outside notify upsert'
              );
            }
          }
        }
      }
      return;
    }

    for (const msg of messages) {
      try {
        cacheMessage?.(msg);

        if (!msg.message) {
          const stubRemoteJid = msg.key?.remoteJid;
          if (
            stubRemoteJid &&
            stubRemoteJid !== 'status@broadcast' &&
            msg.messageStubType !== undefined
          ) {
            if (
              isJidGroup(stubRemoteJid) &&
              (!normalizedGroupJid || jidNormalizedUser(stubRemoteJid) === normalizedGroupJid)
            ) {
              logger.info(
                {
                  groupJid: stubRemoteJid,
                  participant: msg.key?.participantAlt || msg.key?.participant,
                  fromMe: Boolean(msg.key?.fromMe),
                  messageId: msg.key?.id,
                  stubType: msg.messageStubType,
                  stubParams: msg.messageStubParameters,
                },
                'Received undecrypted/stub message in GROUP_JID (waiting for sender key/retry)'
              );
            } else if (!msg.key?.fromMe && normalizedTargetJid && !isJidGroup(stubRemoteJid)) {
              logger.info(
                {
                  remoteJid: stubRemoteJid,
                  remoteJidAlt: msg.key?.remoteJidAlt,
                  messageId: msg.key?.id,
                  stubType: msg.messageStubType,
                  stubParams: msg.messageStubParameters,
                },
                'Received non-content message stub in 1-on-1 chat'
              );
            }
          }
          continue;
        }
        if (msg.key?.id && sentMessageIds.has(msg.key.id)) continue;
        if (markSeenMessage(msg)) continue;

        const isFromMe = Boolean(msg.key?.fromMe);
        if (isFromMe && !allowSelfGroupTriggers) continue;

        const remoteJid = msg.key?.remoteJid;
        if (!remoteJid || remoteJid === 'status@broadcast') continue;

        if (!isFromMe && !normalizedGroupJid && isJidGroup(remoteJid)) {
          await logIncomingGroupJid?.(sock, remoteJid, msg);
        }

        if (!isFromMe && normalizedTargetJid && !isJidGroup(remoteJid)) {
          const resolvePnForLid = (lid) => sock?.signalRepository?.lidMapping?.getPNForLID(lid);
          let fromTarget = await doesMessageMatchJid(msg, normalizedTargetJid, resolvePnForLid);
          if (
            !fromTarget &&
            isAnyLidUser(remoteJid) &&
            !isAnyLidUser(normalizedTargetJid) &&
            typeof sock?.signalRepository?.lidMapping?.getLIDForPN === 'function'
          ) {
            try {
              const targetLid = await sock.signalRepository.lidMapping.getLIDForPN(normalizedTargetJid);
              if (targetLid && jidNormalizedUser(targetLid) === jidNormalizedUser(remoteJid)) {
                fromTarget = true;
              }
            } catch {
              // Ignore LID lookup failure
            }
          }

          if (fromTarget) {
            const text = extractMessageText(msg);
            if (text) {
              onTargetMessage?.({ text, message: msg });
            } else {
              logger.info(
                {
                  messageId: msg.key?.id,
                  remoteJid,
                  messageKeys: Object.keys(extractMessageContent(msg.message) || {}),
                },
                'Received non-text message from TARGET_JID'
              );
            }
            continue;
          }

          logger.info(
            {
              remoteJid,
              remoteJidAlt: msg.key?.remoteJidAlt,
              messageId: msg.key?.id,
            },
            'Ignored 1-on-1 message that did not match TARGET_JID'
          );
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
  authStoreMode = DEFAULT_WHATSAPP_OPTIONS.authStoreMode,
  mongoUri = '',
  mongoDbName = DEFAULT_WHATSAPP_OPTIONS.mongoDbName,
  mongoCollection = DEFAULT_WHATSAPP_OPTIONS.mongoCollection,
  mongoBatchSize = DEFAULT_WHATSAPP_OPTIONS.mongoBatchSize,
  groupJid = '',
  targetJid = '',
  botPhoneNumber = '',
  pairingMode = DEFAULT_WHATSAPP_OPTIONS.pairingMode,
  triggerPrefix = '!ai',
  allowSelfGroupTriggers = DEFAULT_WHATSAPP_OPTIONS.allowSelfGroupTriggers,
  forwardGroupContext = DEFAULT_WHATSAPP_OPTIONS.forwardGroupContext,
  groupContextStyle = DEFAULT_WHATSAPP_OPTIONS.groupContextStyle,
  groupMetadataTtlMs = DEFAULT_WHATSAPP_OPTIONS.groupMetadataTtlMs,
  maxGroupContextMembers = DEFAULT_WHATSAPP_OPTIONS.maxGroupContextMembers,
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
  const normalizedPairingMode = normalizePairingMode(pairingMode);
  const normalizedGroupContextStyle = normalizeGroupContextStyle(groupContextStyle);
  const normalizedAuthStoreMode =
    typeof authStoreMode === 'string' ? authStoreMode.trim().toLowerCase() : 'auto';
  const cleanMongoUri = typeof mongoUri === 'string' ? mongoUri.trim() : '';
  const useMongo =
    normalizedAuthStoreMode === 'mongo' || (normalizedAuthStoreMode !== 'file' && Boolean(cleanMongoUri));
  const baileysLogger = logger.child({ module: 'baileys' }, { level: baileysLogLevel });

  const messageStore = new Map();
  const sentMessageIds = new Set();
  const groupMetadataCache = new Map();
  const contactNameCache = new Map();
  const pendingGroupSends = new Map();
  const pendingTargetSends = new Map();
  const connectedWaiters = [];

  let currentSock = null;
  let authHandle = null;
  let isConnected = false;
  let isShuttingDown = false;
  let isLoggedOut = false;
  let hasCleanedAuthDir = false;
  let hasConnectedInSession = false;
  let reconnectAttempts = 0;
  let reconnectTimer = null;

  function rememberContactName(jids, name) {
    const cleanName = typeof name === 'string' ? name.trim() : '';
    if (!cleanName) return;

    for (const rawJid of jids) {
      if (typeof rawJid !== 'string' || !rawJid.trim()) continue;
      const normalized = jidNormalizedUser(rawJid.trim());
      if (!normalized || isJidGroup(normalized)) continue;

      if (contactNameCache.has(normalized)) {
        contactNameCache.delete(normalized);
      } else if (contactNameCache.size >= 2000) {
        const oldest = contactNameCache.keys().next().value;
        contactNameCache.delete(oldest);
      }
      contactNameCache.set(normalized, cleanName);
    }
  }

  function cacheMessage(msg) {
    if (msg?.pushName) {
      rememberContactName(
        [
          msg.key?.participantAlt,
          msg.key?.participant,
          msg.key?.remoteJid && !isJidGroup(msg.key.remoteJid) ? msg.key.remoteJid : '',
          msg.key?.remoteJidAlt && !isJidGroup(msg.key.remoteJidAlt) ? msg.key.remoteJidAlt : '',
        ],
        msg.pushName
      );
    }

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

  async function getGroupMetadata(sock, jid) {
    const normalizedId = typeof jid === 'string' ? jidNormalizedUser(jid) : '';
    if (!normalizedId || !isJidGroup(normalizedId)) return null;

    const cached = groupMetadataCache.get(normalizedId);
    if (cached && Date.now() - cached.fetchedAt < groupMetadataTtlMs) {
      return cached.metadata;
    }

    try {
      const metadata = await sock.groupMetadata(normalizedId);
      if (metadata) {
        groupMetadataCache.set(normalizedId, { metadata, fetchedAt: Date.now() });
      }
      return metadata || null;
    } catch (err) {
      logger.debug({ err, groupJid: normalizedId }, 'Could not fetch group metadata');
      return cached?.metadata || null;
    }
  }

  async function logTargetGroupDiagnostics(sock) {
    if (!normalizedGroupJid || !normalizedTargetJid) return;
    try {
      const targetCandidates = [normalizedTargetJid];
      let targetLid = '';
      if (!isAnyLidUser(normalizedTargetJid)) {
        let lid = await sock.signalRepository?.lidMapping?.getLIDForPN?.(normalizedTargetJid).catch(() => null);
        if (!lid && typeof sock.getUSyncDevices === 'function') {
          await sock.getUSyncDevices([normalizedTargetJid], true, false).catch(() => {});
          lid = await sock.signalRepository?.lidMapping?.getLIDForPN?.(normalizedTargetJid).catch(() => null);
        }
        if (lid) {
          targetLid = jidNormalizedUser(lid);
          targetCandidates.push(targetLid);
        }
      }

      const configuredMeta = await getGroupMetadata(sock, normalizedGroupJid);
      const configuredMatch = findMatchingParticipant(configuredMeta?.participants, targetCandidates);
      if (configuredMatch) {
        logger.info(
          {
            groupJid: normalizedGroupJid,
            groupName: configuredMeta?.subject || '(unknown)',
            targetJid: normalizedTargetJid,
            targetLid: targetLid || null,
            targetInGroup: true,
            targetRole: getParticipantRole(configuredMatch),
            membersCount: configuredMeta?.participants?.length || 0,
          },
          'Verified TARGET_JID membership in configured GROUP_JID'
        );
        return;
      }

      const groups = await sock.groupFetchAllParticipating().catch(() => ({}));
      const foundInOtherGroups = [];
      const now = Date.now();
      for (const group of Object.values(groups || {})) {
        if (!group?.id) continue;
        const gid = jidNormalizedUser(group.id);
        groupMetadataCache.set(gid, { metadata: group, fetchedAt: now });
        if (gid === normalizedGroupJid) continue;
        const match = findMatchingParticipant(group.participants, targetCandidates);
        if (match) {
          foundInOtherGroups.push({
            groupJid: gid,
            subject: group.subject || '(unknown)',
            role: getParticipantRole(match),
          });
        }
      }

      logger.warn(
        {
          configuredGroupJid: normalizedGroupJid,
          configuredGroupName: configuredMeta?.subject || '(unknown)',
          targetJid: normalizedTargetJid,
          targetLid: targetLid || null,
          targetInGroup: false,
          membersCount: configuredMeta?.participants?.length || 0,
          foundInOtherGroups,
        },
        'TARGET_JID was not found in configured GROUP_JID participants'
      );
    } catch (err) {
      logger.debug({ err }, 'Could not complete TARGET_JID group membership diagnostic');
    }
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
      const now = Date.now();
      for (const group of entries) {
        if (group?.id) {
          groupMetadataCache.set(jidNormalizedUser(group.id), { metadata: group, fetchedAt: now });
        }
        console.log(`  - "${group.subject}" -> ${group.id}`);
      }
      console.log('Copy your group JID into .env as GROUP_JID=<group_jid>\n');
    } catch (err) {
      logger.warn({ err }, 'Could not fetch participating groups on startup');
    }
  }

  async function logIncomingGroupJid(sock, remoteJid, msg) {
    const meta = await getGroupMetadata(sock, remoteJid);
    const subject = meta?.subject || 'Unknown Group';
    const sender = msg.pushName || msg.key?.participant || 'unknown';
    console.log(`[Setup Helper] Incoming message in Group "${subject}" (${remoteJid}) from ${sender}`);
  }

  const routeUpsert = createIncomingMessageHandler({
    normalizedGroupJid,
    normalizedTargetJid,
    triggerPrefix,
    allowSelfGroupTriggers,
    maxStoredMessages,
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

  async function loadAuthState() {
    if (useMongo) {
      if (!cleanMongoUri) {
        throw new Error('AUTH_STORE=mongo requires MONGODB_URI to be set');
      }
      if (!authHandle) {
        authHandle = await useMongoAuthState({
          uri: cleanMongoUri,
          dbName: mongoDbName,
          collectionName: mongoCollection,
          batchSize: mongoBatchSize,
          logger,
        });
      }
      return {
        state: authHandle.state,
        saveCreds: authHandle.saveCreds,
        safeKeys: authHandle.state.keys,
      };
    }

    if (!hasCleanedAuthDir) {
      hasCleanedAuthDir = true;
      const removedUnpaired = await cleanupUnpairedAuthDir(authDir, logger);
      if (!removedUnpaired) {
        await cleanupEmptyAuthFiles(authDir, logger, keyStoreBatchSize);
      }
    }
    const { state, saveCreds } = await useMultiFileAuthState(authDir);
    return {
      state,
      saveCreds,
      safeKeys: createBatchedKeyStore(state.keys, keyStoreBatchSize),
    };
  }

  async function connect() {
    if (isShuttingDown || isLoggedOut) return;

    const { state, saveCreds, safeKeys } = await loadAuthState();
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
      patchMessageBeforeSending: (message, recipientJids) => {
        if (!Array.isArray(recipientJids)) {
          return message;
        }
        const filtered = filterOwnDeviceRecipients(recipientJids, [
          currentSock?.user?.id || state.creds?.me?.id,
          currentSock?.user?.lid || state.creds?.me?.lid,
        ]);
        if (filtered.length === 0 || filtered.length === recipientJids.length) {
          return message;
        }
        return filtered.map((recipientJid) => ({ recipientJid, message }));
      },
      getMessage: async (key) => {
        const stored = messageStore.get(getStoreKey(key));
        return stored?.message || undefined;
      },
    });

    currentSock = sock;
    let pairingCodeRequested = false;

    const renderQrCode = (qrText) => {
      console.log('\nScan this QR code with your secondary WhatsApp account:\n');
      qrcode.generate(qrText, { small: true });
    };

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
      if (sock !== currentSock) return;

      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        const wantsCode =
          (normalizedPairingMode === 'code' || normalizedPairingMode === 'both') &&
          !state.creds.registered;
        const wantsQr = normalizedPairingMode === 'qr' || normalizedPairingMode === 'both';

        if (wantsQr) {
          renderQrCode(qr);
        }

        if (wantsCode) {
          if (normalizedBotPhone) {
            if (!pairingCodeRequested) {
              pairingCodeRequested = true;
              try {
                const code = await sock.requestPairingCode(normalizedBotPhone);
                console.log(`\nWhatsApp Pairing Code for ${normalizedBotPhone}: ${code}\n`);
              } catch (err) {
                logger.error({ err }, 'Failed to request pairing code; falling back to QR');
                if (!wantsQr) {
                  renderQrCode(qr);
                }
              }
            }
          } else {
            logger.warn(
              `PAIRING_MODE=${normalizedPairingMode} requires BOT_PHONE_NUMBER in .env; showing QR code instead`
            );
            if (!wantsQr) {
              renderQrCode(qr);
            }
          }
        } else if (!wantsQr) {
          renderQrCode(qr);
        }
      }

      if (connection === 'open') {
        isConnected = true;
        hasConnectedInSession = true;
        reconnectAttempts = 0;
        logger.info({ userId: sock.user?.id }, 'WhatsApp connection is open and ready');

        if (!normalizedGroupJid) {
          await logParticipatingGroups(sock);
        }
        if (!normalizedTargetJid) {
          logger.warn('TARGET_JID is not configured in .env yet; forwarding is paused until set.');
        } else {
          if (!isLidUser(normalizedTargetJid)) {
            sock.signalRepository?.lidMapping?.getLIDForPN?.(normalizedTargetJid).catch((err) => {
              logger.debug({ err, targetJid: normalizedTargetJid }, 'Could not pre-resolve target LID mapping');
            });
          }
          if (normalizedGroupJid) {
            void logTargetGroupDiagnostics(sock);
          }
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

    sock.ev.on('groups.update', (updates) => {
      if (sock !== currentSock || !Array.isArray(updates)) return;
      for (const update of updates) {
        if (update?.id) {
          groupMetadataCache.delete(jidNormalizedUser(update.id));
        }
      }
    });

    sock.ev.on('group-participants.update', (update) => {
      if (sock !== currentSock || !update?.id) return;
      groupMetadataCache.delete(jidNormalizedUser(update.id));
    });

    const handleContacts = (contacts) => {
      if (sock !== currentSock || !Array.isArray(contacts)) return;
      for (const contact of contacts) {
        const bestName = contact?.name || contact?.notify || contact?.verifiedName;
        if (bestName) {
          rememberContactName([contact.id, contact.lid, contact.phoneNumber], bestName);
        }
      }
    };

    sock.ev.on('contacts.upsert', handleContacts);
    sock.ev.on('contacts.update', handleContacts);

    sock.ev.on('messages.update', async (updates) => {
      if (sock !== currentSock || !Array.isArray(updates)) return;
      for (const item of updates) {
        const msgId = item?.key?.id;
        const stubParams = item?.update?.messageStubParameters;
        const statusCode = item?.update?.status;

        if (msgId && pendingTargetSends.has(msgId)) {
          const statusNames = {
            [WAMessageStatus.ERROR]: 'ERROR',
            [WAMessageStatus.PENDING]: 'PENDING',
            [WAMessageStatus.SERVER_ACK]: 'SERVER_ACK',
            [WAMessageStatus.DELIVERY_ACK]: 'DELIVERY_ACK',
            [WAMessageStatus.READ]: 'READ',
            [WAMessageStatus.PLAYED]: 'PLAYED',
          };
          const statusLabel = statusNames[statusCode] || (statusCode !== undefined ? String(statusCode) : null);
          if (statusLabel || stubParams) {
            logger.info(
              {
                messageId: msgId,
                remoteJid: item?.key?.remoteJid,
                status: statusLabel,
                stubParams,
              },
              'Target message status update'
            );
          }
        }

        const isSmaxInvalid = Array.isArray(stubParams) && stubParams.includes('479');
        if (!msgId || !isSmaxInvalid) continue;

        const pending = pendingGroupSends.get(msgId);
        if (!pending) continue;
        clearTimeout(pending.timer);
        pendingGroupSends.delete(msgId);

        logger.warn(
          { msgId, groupJid: pending.targetGroupJid },
          'Group message rejected with 479; refreshing sender key and retrying once without quote'
        );

        try {
          await sock.authState?.keys?.set?.({
            'sender-key-memory': { [pending.targetGroupJid]: null },
          });
        } catch {
          // Ignore sender-key cleanup error
        }

        if (sock !== currentSock || isShuttingDown) continue;
        try {
          const retriedSent = await sock.sendMessage(pending.targetGroupJid, pending.messagePayload);
          trackSentMessage(retriedSent);
        } catch (retryErr) {
          logger.error(
            { err: retryErr, msgId, groupJid: pending.targetGroupJid },
            'Retry send to group after 479 failed'
          );
        }
      }
    });
  }

  async function sendToTarget(text, originalMsg) {
    if (!normalizedTargetJid) {
      throw new Error('TARGET_JID is not configured');
    }
    const sock = await waitUntilConnected();
    let outgoingText = text;
    if (forwardGroupContext && originalMsg?.key?.remoteJid && isJidGroup(originalMsg.key.remoteJid)) {
      const context = await resolveRichGroupContext(sock, originalMsg, {
        getGroupMetadata: (jid) => getGroupMetadata(sock, jid),
        targetJid: normalizedTargetJid,
        contactNameCache,
        maxMembers: maxGroupContextMembers,
      });
      outgoingText = formatTargetPrompt(text, context, { style: normalizedGroupContextStyle });
      logger.info(
        {
          groupJid: context.groupJid,
          groupName: context.groupName || '(unknown)',
          contextStyle: normalizedGroupContextStyle,
          targetLid: context.targetLid || null,
          targetInGroup: Boolean(context.targetMember?.inGroup),
          targetRole: context.targetMember?.role || null,
          mentionsCount: context.mentions?.length || 0,
          membersCount: context.totalMembers || 0,
        },
        'Forwarding group prompt with context to target chat'
      );
    }
    const sent = await sock.sendMessage(normalizedTargetJid, { text: outgoingText });
    trackSentMessage(sent);
    if (sent?.key?.id) {
      const targetMsgId = sent.key.id;
      if (pendingTargetSends.size >= 50) {
        const oldestId = pendingTargetSends.keys().next().value;
        const oldestTimer = pendingTargetSends.get(oldestId);
        if (oldestTimer) clearTimeout(oldestTimer);
        pendingTargetSends.delete(oldestId);
      }
      const timer = setTimeout(() => {
        pendingTargetSends.delete(targetMsgId);
      }, 120_000);
      timer.unref?.();
      pendingTargetSends.set(targetMsgId, timer);
    }
    return sent;
  }

  async function sendToGroup(text, originalMsg) {
    const targetGroupJid = normalizedGroupJid || originalMsg?.key?.remoteJid;
    if (!targetGroupJid) {
      throw new Error('GROUP_JID is not configured');
    }
    const sock = await waitUntilConnected();
    const groupMetadata = isJidGroup(targetGroupJid) ? await getGroupMetadata(sock, targetGroupJid) : null;
    const messagePayload = buildOutgoingGroupMessage(text, groupMetadata);
    const sent = await sock.sendMessage(
      targetGroupJid,
      messagePayload,
      originalMsg ? { quoted: originalMsg } : undefined
    );
    trackSentMessage(sent);

    if (originalMsg && sent?.key?.id && isJidGroup(targetGroupJid)) {
      const sentId = sent.key.id;
      if (pendingGroupSends.size >= 50) {
        const oldestId = pendingGroupSends.keys().next().value;
        const oldest = pendingGroupSends.get(oldestId);
        if (oldest?.timer) clearTimeout(oldest.timer);
        pendingGroupSends.delete(oldestId);
      }
      const timer = setTimeout(() => {
        pendingGroupSends.delete(sentId);
      }, 30_000);
      timer.unref?.();
      pendingGroupSends.set(sentId, { targetGroupJid, messagePayload, timer });
    }

    return sent;
  }

  async function stop() {
    isShuttingDown = true;
    isConnected = false;

    for (const pending of pendingGroupSends.values()) {
      clearTimeout(pending.timer);
    }
    pendingGroupSends.clear();

    for (const timer of pendingTargetSends.values()) {
      clearTimeout(timer);
    }
    pendingTargetSends.clear();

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

    if (authHandle?.close) {
      try {
        await authHandle.close();
      } catch (err) {
        logger.debug({ err }, 'Ignoring error while closing MongoDB auth store');
      }
      authHandle = null;
    }

    if (!useMongo && !hasConnectedInSession) {
      try {
        await cleanupUnpairedAuthDir(authDir, logger);
      } catch (err) {
        logger.debug({ err, authDir }, 'Ignoring error while cleaning up unpaired auth directory');
      }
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
        authStore: useMongo ? 'mongo' : 'file',
        groupJid: normalizedGroupJid,
        targetJid: normalizedTargetJid,
        botPhoneNumber: normalizedBotPhone,
        pairingMode: normalizedPairingMode,
        triggerPrefix,
        allowSelfGroupTriggers,
        forwardGroupContext,
        groupContextStyle: normalizedGroupContextStyle,
        maxGroupContextMembers,
      };
    },
  };
}
