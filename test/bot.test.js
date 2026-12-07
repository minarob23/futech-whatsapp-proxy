import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { proto } from '@whiskeysockets/baileys';
import { createMongoAuthStateFromCollection } from '../src/auth-store.js';
import { PromptQueue, formatReply, formatTimeoutMessage } from '../src/queue.js';
import { startHealthServer } from '../src/server.js';
import {
  buildOutgoingGroupMessage,
  cleanupEmptyAuthFiles,
  cleanupUnpairedAuthDir,
  createBatchedKeyStore,
  createIncomingMessageHandler,
  doesMessageMatchJid,
  enrichPromptMentions,
  extractMessageContextInfo,
  extractMessageText,
  extractPrompt,
  filterOwnDeviceRecipients,
  formatJidDisplay,
  formatTargetPrompt,
  isAuthCredsPaired,
  isConfiguredJid,
  normalizeConfiguredJid,
  normalizeGroupContextStyle,
  normalizePairingMode,
  normalizePhoneDigits,
  resolveGroupMessageContext,
  resolveRichGroupContext,
} from '../src/whatsapp.js';

const silentLogger = {
  info() {},
  warn() {},
  error() {},
  debug() {},
};

test('formatReply returns raw response by default and supports optional replyPrefix', () => {
  assert.equal(formatReply('Hello world'), 'Hello world');
  assert.equal(formatReply('Hello world', ''), 'Hello world');
  assert.equal(formatReply('Hello world', '🤖 *AI:*'), '🤖 *AI:*\n\nHello world');
  assert.equal(
    formatTimeoutMessage(30_000),
    '⏳ No response received within 30 seconds. Please try again.'
  );
  assert.equal(formatTimeoutMessage(15_000, 'Timeout after {seconds}s'), 'Timeout after 15s');
});

test('extractPrompt parses case-insensitive prefix and requires whitespace boundary', () => {
  assert.equal(extractPrompt('!ai What is Baileys?'), 'What is Baileys?');
  assert.equal(extractPrompt('!AI   explain ESM  '), 'explain ESM');
  assert.equal(extractPrompt('!Ai\nwrite a haiku'), 'write a haiku');
  assert.equal(extractPrompt('  !ai leading spaces'), 'leading spaces');

  assert.equal(extractPrompt('!airdrop free tokens'), null);
  assert.equal(extractPrompt('!ai'), null);
  assert.equal(extractPrompt('!ai    '), null);
  assert.equal(extractPrompt('hello !ai world'), null);
  assert.equal(extractPrompt(null), null);

  assert.equal(extractPrompt('/ask summarize this', '/ask'), 'summarize this');
  assert.equal(extractPrompt('/asking something', '/ask'), null);

  assert.equal(extractPrompt('@Alex Taylor <ai> تعرفه', '<ai>'), '@Alex Taylor تعرفه');
  assert.equal(extractPrompt('@111222333444 <ai> تعرفه', '<ai>'), '@111222333444 تعرفه');
  assert.equal(extractPrompt('@Alex <ai>', '<ai>'), '@Alex');
  assert.equal(extractPrompt('@Alex <ai>bot hello', '<ai>'), null);
  assert.equal(extractPrompt('@Alex hello<ai> world', '<ai>'), null);
});

test('extractMessageText supports plain, extended, ephemeral, and interactive messages', () => {
  assert.equal(extractMessageText({ message: { conversation: '  hello  ' } }), 'hello');
  assert.equal(
    extractMessageText({ message: { extendedTextMessage: { text: 'extended reply' } } }),
    'extended reply'
  );
  assert.equal(
    extractMessageText({
      message: {
        ephemeralMessage: {
          message: { extendedTextMessage: { text: 'disappearing text' } },
        },
      },
    }),
    'disappearing text'
  );
  assert.equal(
    extractMessageText({
      message: {
        interactiveMessage: {
          header: { title: 'Title' },
          body: { text: 'Body text' },
        },
      },
    }),
    'Title\n\nBody text'
  );
  assert.equal(extractMessageText({ message: { stickerMessage: {} } }), null);
  assert.equal(extractMessageText({}), null);
});

test('normalizeConfiguredJid, normalizePhoneDigits, and isConfiguredJid reject placeholders and normalize inputs', () => {
  assert.equal(isConfiguredJid('1XXXXXXXXXX@s.whatsapp.net'), false);
  assert.equal(isConfiguredJid('120363XXXXXXXXXX@g.us'), false);
  assert.equal(isConfiguredJid(''), false);
  assert.equal(isConfiguredJid('120363012345678901@g.us'), true);

  assert.equal(normalizeConfiguredJid('1XXXXXXXXXX@s.whatsapp.net'), '');
  assert.equal(normalizeConfiguredJid('120363XXXXXXXXXX@g.us', 'g.us'), '');
  assert.equal(normalizeConfiguredJid('15551234567:2@s.whatsapp.net'), '15551234567@s.whatsapp.net');
  assert.equal(normalizeConfiguredJid('+15551234567@s.whatsapp.net'), '15551234567@s.whatsapp.net');
  assert.equal(normalizeConfiguredJid('+15551234567'), '15551234567@s.whatsapp.net');
  assert.equal(normalizeConfiguredJid('120363012345678901@g.us', 'g.us'), '120363012345678901@g.us');

  assert.equal(normalizePhoneDigits('+1 555-010-9999'), '15550109999');
  assert.equal(normalizePhoneDigits('20XXXXXXXXXX'), '');
  assert.equal(normalizePhoneDigits(''), '');

  assert.equal(normalizePairingMode('both'), 'both');
  assert.equal(normalizePairingMode('QR+Code'), 'both');
  assert.equal(normalizePairingMode('CODE'), 'code');
  assert.equal(normalizePairingMode('qr'), 'qr');
  assert.equal(normalizePairingMode(undefined), 'qr');
});

test('doesMessageMatchJid handles direct, device, remoteJidAlt, and LID mapping', async () => {
  const target = '15551234567@s.whatsapp.net';

  assert.equal(
    await doesMessageMatchJid({ key: { remoteJid: '15551234567:0@s.whatsapp.net' } }, target),
    true
  );
  assert.equal(
    await doesMessageMatchJid({ key: { remoteJid: '15551234567@s.whatsapp.net' } }, `+${target}`),
    true
  );
  assert.equal(
    await doesMessageMatchJid(
      { key: { remoteJid: '9999999999@lid', remoteJidAlt: '15551234567@s.whatsapp.net' } },
      target
    ),
    true
  );
  assert.equal(
    await doesMessageMatchJid(
      { key: { remoteJid: '9999999999@lid' } },
      target,
      async (lid) => (lid === '9999999999@lid' ? '15551234567@s.whatsapp.net' : null)
    ),
    true
  );
  assert.equal(
    await doesMessageMatchJid({ key: { remoteJid: '15559876543@s.whatsapp.net' } }, target),
    false
  );
});

test('formatJidDisplay and formatTargetPrompt format group and sender context cleanly', () => {
  assert.equal(formatJidDisplay('201012345678:4@s.whatsapp.net'), '+201012345678');
  assert.equal(formatJidDisplay('9999999999:0@lid'), '9999999999@lid');
  assert.equal(formatJidDisplay(''), '');

  assert.equal(formatTargetPrompt('Hello AI'), 'Hello AI');
  assert.equal(formatTargetPrompt('Hello AI', {}), 'Hello AI');

  assert.equal(normalizeGroupContextStyle('natural'), 'natural');
  assert.equal(normalizeGroupContextStyle('STRUCTURED'), 'structured');
  assert.equal(normalizeGroupContextStyle('off'), 'raw');
  assert.equal(normalizeGroupContextStyle(undefined), 'natural');

  assert.equal(
    formatTargetPrompt('What group is this?', {
      groupName: 'FuTech Team',
      groupJid: '120363012345678901@g.us',
      senderName: 'Ahmed',
      senderId: '+201012345678',
    }),
    'Ahmed (+201012345678) في جروب "FuTech Team":\nWhat group is this?'
  );

  assert.equal(
    formatTargetPrompt(
      'What group is this?',
      {
        groupName: 'FuTech Team',
        groupJid: '120363012345678901@g.us',
        senderName: 'Ahmed',
        senderId: '+201012345678',
      },
      { style: 'structured' }
    ),
    '[Forwarded from WhatsApp Group]\nGroup: FuTech Team (120363012345678901@g.us)\nSender: Ahmed (+201012345678)\n\nWhat group is this?'
  );

  assert.equal(
    formatTargetPrompt(
      'Ping',
      {
        groupName: '',
        groupJid: '120363012345678901@g.us',
        senderName: '+201012345678',
        senderId: '+201012345678',
      },
      { style: 'structured' }
    ),
    '[Forwarded from WhatsApp Group]\nGroup: 120363012345678901@g.us\nSender: +201012345678\n\nPing'
  );

  assert.equal(
    formatTargetPrompt(
      'Ping',
      {
        groupName: 'FuTech Team',
        senderName: 'Ahmed',
        senderId: '+201012345678',
      },
      { style: 'raw' }
    ),
    'Ping'
  );
});

test('resolveGroupMessageContext resolves group subject, participant PN/LID, and fallbacks gracefully', async () => {
  const sockWithAlt = {
    async groupMetadata(jid) {
      assert.equal(jid, '120363012345678901@g.us');
      return {
        id: jid,
        subject: 'FuTech Developers',
        participants: [],
      };
    },
  };

  const altCtx = await resolveGroupMessageContext(sockWithAlt, {
    pushName: 'Omar',
    key: {
      remoteJid: '120363012345678901@g.us',
      participant: '111222333@lid',
      participantAlt: '201099887766:1@s.whatsapp.net',
      fromMe: false,
    },
  });

  assert.deepEqual(altCtx, {
    groupName: 'FuTech Developers',
    groupJid: '120363012345678901@g.us',
    senderName: 'Omar',
    senderId: '+201099887766',
  });

  const sockWithLidAndParticipants = {
    signalRepository: {
      lidMapping: {
        async getPNForLID() {
          return null;
        },
      },
    },
    async groupMetadata() {
      return {
        subject: 'LID Group',
        participants: [
          {
            id: '444555666@lid',
            phoneNumber: '201122334455@s.whatsapp.net',
            notify: 'Sara',
          },
        ],
      };
    },
  };

  const participantCtx = await resolveGroupMessageContext(sockWithLidAndParticipants, {
    key: {
      remoteJid: '120363012345678901@g.us',
      participant: '444555666@lid',
      fromMe: false,
    },
  });

  assert.deepEqual(participantCtx, {
    groupName: 'LID Group',
    groupJid: '120363012345678901@g.us',
    senderName: 'Sara',
    senderId: '+201122334455',
  });

  const lidResolvedCtx = await resolveGroupMessageContext(
    {
      signalRepository: {
        lidMapping: {
          async getPNForLID(lid) {
            return lid === '777888999@lid' ? '201555666777@s.whatsapp.net' : null;
          },
        },
      },
      async groupMetadata() {
        return { subject: 'Mapped Group', participants: [] };
      },
    },
    {
      pushName: 'Nour',
      key: {
        remoteJid: '120363012345678901@g.us',
        participant: '777888999@lid',
        fromMe: false,
      },
    }
  );

  assert.deepEqual(lidResolvedCtx, {
    groupName: 'Mapped Group',
    groupJid: '120363012345678901@g.us',
    senderName: 'Nour',
    senderId: '+201555666777',
  });

  const selfCtx = await resolveGroupMessageContext(
    {
      user: { id: '15550109999:3@s.whatsapp.net', name: 'FuTech Bot' },
      async groupMetadata() {
        throw new Error('temporary failure');
      },
    },
    {
      key: {
        remoteJid: '120363012345678901@g.us',
        fromMe: true,
      },
    }
  );

  assert.deepEqual(selfCtx, {
    groupName: '',
    groupJid: '120363012345678901@g.us',
    senderName: 'FuTech Bot',
    senderId: '+15550109999',
  });
});

test('resolveRichGroupContext resolves target admin role, @mentions, quoted message, and members list', async () => {
  const contactNameCache = new Map([
    ['201011223344@s.whatsapp.net', 'Ahmed'],
    ['555666777@lid', 'Assistant'],
  ]);

  const sock = {
    signalRepository: {
      lidMapping: {
        async getPNForLID(lid) {
          if (lid === '555666777@lid') return '15551234567@s.whatsapp.net';
          if (lid === '888999000@lid') return '201011223344@s.whatsapp.net';
          return null;
        },
        async getLIDForPN() {
          return null;
        },
      },
    },
    async groupMetadata() {
      return {
        id: '120363012345678901@g.us',
        subject: 'FuTech',
        addressingMode: 'lid',
        participants: [
          { id: '111000222@lid', phoneNumber: '201099887766@s.whatsapp.net', admin: 'superadmin' },
          { id: '555666777@lid', admin: 'admin' },
          { id: '888999000@lid', admin: null },
        ],
      };
    },
  };

  const incomingMsg = {
    pushName: 'Mohamed',
    key: {
      remoteJid: '120363012345678901@g.us',
      participant: '111000222@lid',
      participantAlt: '201099887766@s.whatsapp.net',
      fromMe: false,
    },
    message: {
      extendedTextMessage: {
        text: '<ai> اسأل @888999000 و @555666777 عن الخطة',
        contextInfo: {
          mentionedJid: ['888999000@lid', '555666777@lid'],
          participant: '888999000@lid',
          quotedMessage: { conversation: 'متى نبدأ الاجتماع؟' },
        },
      },
    },
  };

  const ctxInfo = extractMessageContextInfo(incomingMsg);
  assert.deepEqual(ctxInfo?.mentionedJid, ['888999000@lid', '555666777@lid']);

  const rich = await resolveRichGroupContext(sock, incomingMsg, {
    targetJid: '+15551234567@s.whatsapp.net',
    contactNameCache,
    maxMembers: 10,
  });

  assert.equal(rich.groupName, 'FuTech');
  assert.equal(rich.targetMember?.inGroup, true);
  assert.equal(rich.targetMember?.role, 'admin');
  assert.equal(rich.targetMember?.displayId, '+15551234567');
  assert.equal(rich.senderName, 'Mohamed');
  assert.equal(rich.senderRole, 'superadmin');
  assert.equal(rich.mentions.length, 2);
  assert.equal(rich.mentions[0].name, 'Ahmed');
  assert.equal(rich.mentions[0].displayId, '+201011223344');
  assert.equal(rich.mentions[0].isTarget, false);
  assert.equal(rich.mentions[1].isTarget, true);
  assert.equal(rich.quoted?.authorLabel, 'Ahmed (+201011223344)');
  assert.equal(rich.quoted?.text, 'متى نبدأ الاجتماع؟');
  assert.equal(rich.totalMembers, 3);

  const formattedNatural = formatTargetPrompt('اسأل @888999000 و @555666777 عن الخطة', rich);
  assert.equal(
    formattedNatural,
    'Mohamed (+201099887766) في جروب "FuTech" (ردًا على Ahmed (+201011223344): "متى نبدأ الاجتماع؟"):\nاسأل @Ahmed (+201011223344) و @Assistant (+15551234567) عن الخطة'
  );

  const formatted = formatTargetPrompt('اسأل @888999000 و @555666777 عن الخطة', rich, {
    style: 'structured',
  });
  assert.match(formatted, /Group: FuTech \(120363012345678901@g\.us\)/);
  assert.match(formatted, /Your WhatsApp Number in This Group: Assistant \(\+15551234567\) \(role: admin\)/);
  assert.match(formatted, /Sender: Mohamed \(\+201099887766\) \[superadmin\]/);
  assert.match(formatted, /Mentioned: Ahmed \(\+201011223344\) \[member\], Assistant \(\+15551234567\) \[admin\] \(this AI \/ target bot\)/);
  assert.match(formatted, /Replying to Ahmed \(\+201011223344\): "متى نبدأ الاجتماع؟"/);
  assert.match(formatted, /Group Members \(3\):/);
  assert.match(formatted, /اسأل @Ahmed \(\+201011223344\) و @Assistant \(\+15551234567\) عن الخطة$/);
});

test('enrichPromptMentions and buildOutgoingGroupMessage handle inline mentions cleanly', () => {
  const enriched = enrichPromptMentions('Hello @12345 and @123456', [
    { name: 'Ali', displayId: '+201000000001', rawUsers: ['12345'] },
    { name: 'Sara', displayId: '+201000000002', rawUsers: ['123456'] },
  ]);
  assert.equal(enriched, 'Hello @Ali (+201000000001) and @Sara (+201000000002)');

  const lidGroupMeta = {
    addressingMode: 'lid',
    participants: [
      { id: '999888777@lid', phoneNumber: '201011223344@s.whatsapp.net' },
    ],
  };
  assert.deepEqual(
    buildOutgoingGroupMessage('أهلًا @+201011223344 راجع التقرير', lidGroupMeta),
    {
      text: 'أهلًا @999888777 راجع التقرير',
      mentions: ['999888777@lid'],
    }
  );

  const pnGroupMeta = {
    addressingMode: 'pn',
    participants: [
      { id: '201011223344@s.whatsapp.net' },
    ],
  };
  assert.deepEqual(
    buildOutgoingGroupMessage('Hello @+201011223344!', pnGroupMeta),
    {
      text: 'Hello @201011223344!',
      mentions: ['201011223344@s.whatsapp.net'],
    }
  );

  assert.deepEqual(
    buildOutgoingGroupMessage('Code @1234567 not in group', pnGroupMeta),
    { text: 'Code @1234567 not in group' }
  );
});

test('PromptQueue processes items strictly sequentially in FIFO order', async () => {
  const events = [];
  let activeInFlight = 0;
  let maxConcurrent = 0;
  let queue;

  queue = new PromptQueue({
    logger: silentLogger,
    responseTimeoutMs: 500,
    delayMs: 15,
    sendToTarget: async (prompt) => {
      activeInFlight += 1;
      maxConcurrent = Math.max(maxConcurrent, activeInFlight);
      events.push(`sent:${prompt}`);
      setTimeout(() => {
        queue.handleTargetReply(`answer:${prompt}`);
      }, 10);
    },
    sendToGroup: async (text, originalMsg) => {
      activeInFlight -= 1;
      events.push(`group:${originalMsg.key.id}:${text}`);
    },
  });

  const msg1 = { key: { id: 'm1' } };
  const msg2 = { key: { id: 'm2' } };
  const msg3 = { key: { id: 'm3' } };

  queue.enqueue({ prompt: 'first', originalMsg: msg1 });
  queue.enqueue({ prompt: 'second', originalMsg: msg2 });
  queue.enqueue({ prompt: 'third', originalMsg: msg3 });

  await queue.onIdle();

  assert.equal(maxConcurrent, 1);
  assert.deepEqual(events, [
    'sent:first',
    'group:m1:answer:first',
    'sent:second',
    'group:m2:answer:second',
    'sent:third',
    'group:m3:answer:third',
  ]);
});

test('PromptQueue passes originalMsg to sendToTarget for context formatting', async () => {
  const received = [];
  let queue;

  queue = new PromptQueue({
    logger: silentLogger,
    responseTimeoutMs: 500,
    delayMs: 0,
    sendToTarget: async (prompt, originalMsg) => {
      received.push({ prompt, originalMsg });
      queue.handleTargetReply('ok');
    },
    sendToGroup: async () => {},
  });

  const originalMsg = { key: { id: 'ctx-1', remoteJid: '120363012345678901@g.us' }, pushName: 'Ali' };
  queue.enqueue({ prompt: 'Hello', originalMsg });
  await queue.onIdle();

  assert.equal(received.length, 1);
  assert.equal(received[0].prompt, 'Hello');
  assert.equal(received[0].originalMsg, originalMsg);
});

test('PromptQueue handles immediate synchronous target reply before send resolves', async () => {
  const replies = [];
  let queue;

  queue = new PromptQueue({
    logger: silentLogger,
    responseTimeoutMs: 500,
    delayMs: 0,
    replyPrefix: '🤖',
    sendToTarget: async (prompt) => {
      queue.handleTargetReply(`fast:${prompt}`);
    },
    sendToGroup: async (text, originalMsg) => {
      replies.push({ text, id: originalMsg.key.id });
    },
  });

  queue.enqueue({ prompt: 'ping', originalMsg: { key: { id: 'm-fast' } } });
  await queue.onIdle();

  assert.deepEqual(replies, [{ id: 'm-fast', text: '🤖\n\nfast:ping' }]);
});

test('PromptQueue times out unresponsive item and continues to next item cleanly', async () => {
  const groupMessages = [];
  let queue;

  queue = new PromptQueue({
    logger: silentLogger,
    responseTimeoutMs: 50,
    delayMs: 10,
    sendToTarget: async (prompt) => {
      if (prompt === 'second') {
        setTimeout(() => queue.handleTargetReply('recovered'), 10);
      }
    },
    sendToGroup: async (text, originalMsg) => {
      groupMessages.push({ id: originalMsg.key.id, text });
    },
  });

  assert.equal(queue.handleTargetReply('stale message'), false);

  queue.enqueue({ prompt: 'first', originalMsg: { key: { id: 'm-timeout' } } });
  queue.enqueue({ prompt: 'second', originalMsg: { key: { id: 'm-ok' } } });

  await queue.onIdle();

  assert.equal(groupMessages.length, 2);
  assert.equal(groupMessages[0].id, 'm-timeout');
  assert.match(groupMessages[0].text, /No response received/i);
  assert.equal(groupMessages[1].id, 'm-ok');
  assert.equal(groupMessages[1].text, 'recovered');
});

test('PromptQueue recovers if sendToTarget throws and proceeds to next item', async () => {
  const groupMessages = [];
  let queue;

  queue = new PromptQueue({
    logger: silentLogger,
    responseTimeoutMs: 200,
    delayMs: 0,
    sendToTarget: async (prompt) => {
      if (prompt === 'fail-me') {
        throw new Error('temporary socket glitch');
      }
      queue.handleTargetReply('ok-after-error');
    },
    sendToGroup: async (text, originalMsg) => {
      groupMessages.push({ id: originalMsg.key.id, text });
    },
  });

  queue.enqueue({ prompt: 'fail-me', originalMsg: { key: { id: 'm-err' } } });
  queue.enqueue({ prompt: 'succeed', originalMsg: { key: { id: 'm-next' } } });

  await queue.onIdle();

  assert.deepEqual(groupMessages, [{ id: 'm-next', text: 'ok-after-error' }]);
});

test('createBatchedKeyStore chunks large set and get operations sequentially', async () => {
  const setChunkSizes = [];
  const getChunkSizes = [];
  const backing = new Map();

  const rawKeys = {
    async set(data) {
      let count = 0;
      for (const [cat, entries] of Object.entries(data)) {
        for (const [id, val] of Object.entries(entries)) {
          count += 1;
          backing.set(`${cat}:${id}`, val);
        }
      }
      setChunkSizes.push(count);
    },
    async get(type, ids) {
      getChunkSizes.push(ids.length);
      const out = {};
      for (const id of ids) {
        out[id] = backing.get(`${type}:${id}`);
      }
      return out;
    },
  };

  const batched = createBatchedKeyStore(rawKeys, 3);
  await batched.set({
    'lid-mapping': { a: '1', b: '2', c: '3', d: '4', e: '5' },
    session: { s1: 'x', s2: 'y' },
  });

  assert.deepEqual(setChunkSizes, [3, 3, 1]);

  const fetched = await batched.get('lid-mapping', ['a', 'b', 'c', 'd', 'e']);
  assert.deepEqual(getChunkSizes, [3, 2]);
  assert.deepEqual(fetched, { a: '1', b: '2', c: '3', d: '4', e: '5' });
});

test('cleanupEmptyAuthFiles deletes only 0-byte JSON files and preserves valid files', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'wa-auth-cleanup-'));
  try {
    await writeFile(join(dir, 'creds.json'), '{"me":{"id":"123@s.whatsapp.net"}}');
    await writeFile(join(dir, 'app-state-sync-version-regular_low.json'), '');
    await writeFile(join(dir, 'lid-mapping-1_reverse.json'), '');
    await writeFile(join(dir, 'lid-mapping-2_reverse.json'), '"999"');

    const removed = await cleanupEmptyAuthFiles(dir, silentLogger);
    assert.equal(removed, 2);

    const remaining = (await readdir(dir)).sort();
    assert.deepEqual(remaining, ['creds.json', 'lid-mapping-2_reverse.json']);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('isAuthCredsPaired and cleanupUnpairedAuthDir delete only incomplete/unpaired auth directories', async () => {
  assert.equal(isAuthCredsPaired(null), false);
  assert.equal(isAuthCredsPaired({ registered: false }), false);
  assert.equal(
    isAuthCredsPaired({ me: { id: '15550109999@s.whatsapp.net', name: '~' }, registered: false }),
    false
  );
  assert.equal(
    isAuthCredsPaired({
      me: { id: '15550109999:1@s.whatsapp.net', name: 'FuTech AI' },
      account: { details: 'abc' },
      registered: false,
    }),
    true
  );
  assert.equal(isAuthCredsPaired({ registered: true }), true);

  const missingDir = join(tmpdir(), `wa-unpaired-missing-${Date.now()}`);
  assert.equal(await cleanupUnpairedAuthDir(missingDir, silentLogger), false);

  const unpairedDir = await mkdtemp(join(tmpdir(), 'wa-unpaired-auth-'));
  await writeFile(
    join(unpairedDir, 'creds.json'),
    JSON.stringify({
      registered: false,
      pairingCode: '12345678',
      me: { id: '15550109999@s.whatsapp.net', name: '~' },
    })
  );
  await writeFile(join(unpairedDir, 'pre-key-1.json'), '{"key":1}');
  assert.equal(await cleanupUnpairedAuthDir(unpairedDir, silentLogger), true);
  await assert.rejects(stat(unpairedDir), { code: 'ENOENT' });

  const pairedDir = await mkdtemp(join(tmpdir(), 'wa-paired-auth-'));
  try {
    await writeFile(
      join(pairedDir, 'creds.json'),
      JSON.stringify({
        registered: false,
        me: { id: '15550109999:1@s.whatsapp.net', name: 'FuTech AI' },
        account: { details: 'signed' },
      })
    );
    assert.equal(await cleanupUnpairedAuthDir(pairedDir, silentLogger), false);
    const remaining = await readdir(pairedDir);
    assert.deepEqual(remaining, ['creds.json']);
  } finally {
    await rm(pairedDir, { recursive: true, force: true });
  }
});

test('createIncomingMessageHandler routes self and member group triggers while respecting allowSelfGroupTriggers', async () => {
  const triggers = [];
  const targetReplies = [];
  const infoLogs = [];
  const sentMessageIds = new Set(['bot-sent-1']);

  const handler = createIncomingMessageHandler({
    normalizedGroupJid: '120363012345678901@g.us',
    normalizedTargetJid: '15551234567@s.whatsapp.net',
    triggerPrefix: '!ai',
    allowSelfGroupTriggers: true,
    sentMessageIds,
    logger: {
      ...silentLogger,
      info(meta, msg) {
        infoLogs.push({ meta, msg });
      },
    },
    onGroupTrigger: (payload) => triggers.push(payload.prompt),
    onTargetMessage: (payload) => targetReplies.push(payload.text),
  });

  await handler(null, {
    type: 'notify',
    messages: [
      {
        key: { id: 'self-1', remoteJid: '120363012345678901@g.us', fromMe: true },
        message: { conversation: '!ai hello from my phone' },
      },
      {
        key: { id: 'other-1', remoteJid: '120363012345678901@g.us', fromMe: false },
        message: { extendedTextMessage: { text: '!ai hello from member' } },
      },
      {
        key: { id: 'bot-sent-1', remoteJid: '120363012345678901@g.us', fromMe: true },
        message: { conversation: '!ai should never loop' },
      },
      {
        key: { id: 'wrong-group-1', remoteJid: '120363098765432109@g.us', fromMe: true },
        message: { conversation: '!ai hello wrong group' },
      },
      {
        key: { id: 'target-echo', remoteJid: '15551234567@s.whatsapp.net', fromMe: true },
        message: { conversation: 'outgoing prompt echo' },
      },
      {
        key: { id: 'target-reply', remoteJid: '15551234567@s.whatsapp.net', fromMe: false },
        message: { conversation: 'Target answer' },
      },
    ],
  });

  assert.deepEqual(triggers, ['hello from my phone', 'hello from member']);
  assert.deepEqual(targetReplies, ['Target answer']);
  assert.equal(infoLogs.length, 1);
  assert.equal(infoLogs[0].meta.receivedGroupJid, '120363098765432109@g.us');
  assert.equal(infoLogs[0].meta.configuredGroupJid, '120363012345678901@g.us');

  const memberOnlyTriggers = [];
  const strictHandler = createIncomingMessageHandler({
    normalizedGroupJid: '120363012345678901@g.us',
    normalizedTargetJid: '15551234567@s.whatsapp.net',
    triggerPrefix: '!ai',
    allowSelfGroupTriggers: false,
    onGroupTrigger: (payload) => memberOnlyTriggers.push(payload.prompt),
  });

  await strictHandler(null, {
    type: 'notify',
    messages: [
      {
        key: { id: 'self-2', remoteJid: '120363012345678901@g.us', fromMe: true },
        message: { conversation: '!ai ignored self trigger' },
      },
      {
        key: { id: 'other-2', remoteJid: '120363012345678901@g.us', fromMe: false },
        message: { conversation: '!ai allowed member trigger' },
      },
    ],
  });

  assert.deepEqual(memberOnlyTriggers, ['allowed member trigger']);
});

test('createIncomingMessageHandler deduplicates retried message IDs and resolves target LID via getLIDForPN', async () => {
  const triggers = [];
  const targetReplies = [];

  const handler = createIncomingMessageHandler({
    normalizedGroupJid: '120363012345678901@g.us',
    normalizedTargetJid: '15551234567@s.whatsapp.net',
    triggerPrefix: '<ai>',
    logger: silentLogger,
    onGroupTrigger: (payload) => triggers.push(payload.prompt),
    onTargetMessage: (payload) => targetReplies.push(payload.text),
  });

  const mockSock = {
    signalRepository: {
      lidMapping: {
        async getPNForLID() {
          return null;
        },
        async getLIDForPN(pn) {
          return pn === '15551234567@s.whatsapp.net' ? '555444333222:0@lid' : null;
        },
      },
    },
  };

  await handler(mockSock, {
    type: 'notify',
    messages: [
      {
        key: { id: 'dup-1', remoteJid: '120363012345678901@g.us', fromMe: false },
        message: { conversation: '<ai> first copy' },
      },
      {
        key: { id: 'dup-1', remoteJid: '120363012345678901@g.us', fromMe: false },
        message: { conversation: '<ai> first copy' },
      },
      {
        key: { id: 'lid-reply-1', remoteJid: '555444333222@lid', fromMe: false },
        message: { conversation: 'Reply from target LID' },
      },
    ],
  });

  assert.deepEqual(triggers, ['first copy']);
  assert.deepEqual(targetReplies, ['Reply from target LID']);
});

test('createIncomingMessageHandler logs undecrypted stubs and non-notify triggers in GROUP_JID', async () => {
  const triggers = [];
  const infoLogs = [];

  const handler = createIncomingMessageHandler({
    normalizedGroupJid: '120363012345678901@g.us',
    normalizedTargetJid: '15551234567@s.whatsapp.net',
    triggerPrefix: '<ai>',
    logger: {
      ...silentLogger,
      info(meta, msg) {
        infoLogs.push({ meta, msg });
      },
    },
    onGroupTrigger: (payload) => triggers.push(payload.prompt),
  });

  await handler(null, {
    type: 'notify',
    messages: [
      {
        key: {
          id: 'cipher-1',
          remoteJid: '120363012345678901@g.us',
          participant: '123456@lid',
          participantAlt: '201000000003@s.whatsapp.net',
          fromMe: false,
        },
        messageStubType: 2,
        messageStubParameters: ['No session found to decrypt message'],
      },
      {
        key: {
          id: 'cipher-other-group',
          remoteJid: '120363098765432109@g.us',
          fromMe: false,
        },
        messageStubType: 2,
      },
    ],
  });

  await handler(null, {
    type: 'append',
    messages: [
      {
        key: {
          id: 'append-trigger-1',
          remoteJid: '120363012345678901@g.us',
          participantAlt: '201000000003@s.whatsapp.net',
          fromMe: false,
        },
        message: { conversation: '<ai> historical question' },
      },
    ],
  });

  assert.deepEqual(triggers, []);
  assert.equal(infoLogs.length, 2);
  assert.equal(infoLogs[0].msg, 'Received undecrypted/stub message in GROUP_JID (waiting for sender key/retry)');
  assert.equal(infoLogs[0].meta.participant, '201000000003@s.whatsapp.net');
  assert.equal(infoLogs[0].meta.stubType, 2);
  assert.equal(infoLogs[1].msg, 'Observed trigger in GROUP_JID outside notify upsert (skipped historical/append sync)');
  assert.equal(infoLogs[1].meta.upsertType, 'append');
  assert.equal(infoLogs[1].meta.participant, '201000000003@s.whatsapp.net');
});

test('resolveRichGroupContext finds target admin past 50 participants via getPNsForLIDs and formats Group Size when maxMembers=0', async () => {
  const participants = [];
  for (let i = 0; i < 80; i += 1) {
    participants.push({ id: `100000000${i}@lid`, admin: null });
  }
  participants.push({ id: '555444333222@lid', admin: 'admin' });

  const sock = {
    signalRepository: {
      lidMapping: {
        async getLIDForPN() {
          return null;
        },
        async getPNsForLIDs(lids) {
          return lids.includes('555444333222@lid')
            ? [{ lid: '555444333222@lid', pn: '15551234567@s.whatsapp.net' }]
            : [];
        },
      },
    },
    async groupMetadata() {
      return {
        id: '120363012345678901@g.us',
        subject: 'FuTech Large',
        participants,
      };
    },
  };

  const rich = await resolveRichGroupContext(
    sock,
    {
      pushName: 'Kareem',
      key: {
        remoteJid: '120363012345678901@g.us',
        participant: '1000000001@lid',
        participantAlt: '201055566677@s.whatsapp.net',
      },
    },
    {
      targetJid: '+15551234567@s.whatsapp.net',
      maxMembers: 0,
    }
  );

  assert.equal(rich.targetMember?.inGroup, true);
  assert.equal(rich.targetMember?.role, 'admin');
  assert.equal(rich.members.length, 0);
  assert.equal(rich.totalMembers, 81);

  const formatted = formatTargetPrompt('انت عضو ؟', rich, { style: 'structured' });
  assert.match(formatted, /Your WhatsApp Number in This Group: \+15551234567 \(role: admin\)/);
  assert.match(formatted, /Group Size: 81 members/);
  assert.doesNotMatch(formatted, /Group Members \(/);
});

test('filterOwnDeviceRecipients strips own active PN/LID device JIDs while preserving other devices', () => {
  const recipients = [
    '111222333444:6@lid',
    '111222333444:0@lid',
    '111222333444@lid',
    '15550109999:6@s.whatsapp.net',
    '555444333222:0@lid',
    '1000000001@lid',
  ];

  const filtered = filterOwnDeviceRecipients(recipients, [
    '15550109999:6@s.whatsapp.net',
    '111222333444:6@lid',
  ]);

  assert.deepEqual(filtered, [
    '111222333444:0@lid',
    '111222333444@lid',
    '555444333222:0@lid',
    '1000000001@lid',
  ]);

  assert.deepEqual(filterOwnDeviceRecipients(['111222333444@lid'], ['111222333444:0@lid']), []);
});

test('resolveRichGroupContext triggers getUSyncDevices when getLIDForPN initially returns null', async () => {
  let cachedLid = null;
  let usyncCalled = false;

  const sock = {
    async getUSyncDevices(jids) {
      usyncCalled = true;
      assert.deepEqual(jids, ['15551234567@s.whatsapp.net']);
      cachedLid = '555444333222@lid';
      return [];
    },
    signalRepository: {
      lidMapping: {
        async getLIDForPN() {
          return cachedLid;
        },
      },
    },
    async groupMetadata() {
      return {
        id: '120363012345678901@g.us',
        subject: 'FuTech',
        participants: [{ id: '555444333222@lid', admin: 'admin' }],
      };
    },
  };

  const rich = await resolveRichGroupContext(
    sock,
    {
      pushName: 'Mazen',
      key: {
        remoteJid: '120363012345678901@g.us',
        participant: '999888777@lid',
      },
    },
    { targetJid: '15551234567@s.whatsapp.net', maxMembers: 0 }
  );

  assert.equal(usyncCalled, true);
  assert.equal(rich.targetLid, '555444333222@lid');
  assert.equal(rich.targetMember?.inGroup, true);
  assert.equal(rich.targetMember?.role, 'admin');
});

test('doesMessageMatchJid and resolveRichGroupContext match @hosted and @hosted.lid participants', async () => {
  assert.equal(
    await doesMessageMatchJid(
      { key: { remoteJid: '15551234567@hosted' } },
      '15551234567@s.whatsapp.net'
    ),
    true
  );

  assert.equal(
    await doesMessageMatchJid(
      { key: { remoteJid: '555444333222@hosted.lid' } },
      '15551234567@s.whatsapp.net',
      async (lid) => (lid === '555444333222@hosted.lid' ? '15551234567@hosted' : null)
    ),
    true
  );

  const hostedGroupCtx = await resolveRichGroupContext(
    {
      signalRepository: {
        lidMapping: {
          async getLIDForPN() {
            return '555444333222@lid';
          },
        },
      },
      async groupMetadata() {
        return {
          id: '120363012345678901@g.us',
          subject: 'FuTech Hosted',
          participants: [{ id: '555444333222@hosted.lid', admin: 'admin' }],
        };
      },
    },
    {
      pushName: 'Tariq',
      key: {
        remoteJid: '120363012345678901@g.us',
        participant: '999888777@lid',
      },
    },
    { targetJid: '15551234567@s.whatsapp.net', maxMembers: 0 }
  );

  assert.equal(hostedGroupCtx.targetMember?.inGroup, true);
  assert.equal(hostedGroupCtx.targetMember?.role, 'admin');
});

function createMockMongoCollection() {
  const docs = new Map();
  const bulkBatchSizes = [];
  const findBatchSizes = [];

  return {
    docs,
    bulkBatchSizes,
    findBatchSizes,
    async findOne(filter) {
      return docs.get(filter._id) ?? null;
    },
    find(query) {
      const ids = query?._id?.$in || [];
      findBatchSizes.push(ids.length);
      return {
        async toArray() {
          return ids.map((id) => docs.get(id)).filter(Boolean);
        },
      };
    },
    async updateOne(filter, update, options) {
      const existing = docs.get(filter._id);
      if (existing || options?.upsert) {
        docs.set(filter._id, { _id: filter._id, ...(existing || {}), ...(update?.$set || {}) });
      }
    },
    async bulkWrite(ops) {
      bulkBatchSizes.push(ops.length);
      for (const op of ops) {
        if (op.updateOne) {
          const { filter, update, upsert } = op.updateOne;
          const existing = docs.get(filter._id);
          if (existing || upsert) {
            docs.set(filter._id, { _id: filter._id, ...(existing || {}), ...(update?.$set || {}) });
          }
        } else if (op.deleteOne) {
          docs.delete(op.deleteOne.filter._id);
        }
      }
    },
    async deleteMany(filter) {
      const excluded = filter?._id?.$ne;
      for (const key of [...docs.keys()]) {
        if (key !== excluded) {
          docs.delete(key);
        }
      }
    },
  };
}

test('createMongoAuthStateFromCollection persists creds, batches reads/writes, hydrates app-state keys, and handles deletes/clear', async () => {
  const collection = createMockMongoCollection();

  const firstSession = await createMongoAuthStateFromCollection(collection, {
    batchSize: 2,
    logger: silentLogger,
  });
  firstSession.state.creds.me = { id: '15550109999@s.whatsapp.net', name: 'FuTech Bot' };
  await firstSession.saveCreds();

  const syncKey = proto.Message.AppStateSyncKeyData.create({
    keyData: Uint8Array.from([1, 2, 3, 4]),
    timestamp: 12345,
  });

  await firstSession.state.keys.set({
    'lid-mapping': { p1: 'l1', p2: 'l2', p3: 'l3' },
    'app-state-sync-key': { k1: syncKey },
    session: { s1: { buf: Buffer.from('abc') } },
  });

  assert.deepEqual(collection.bulkBatchSizes, [2, 2, 1]);

  const reloaded = await createMongoAuthStateFromCollection(collection, {
    batchSize: 2,
    logger: silentLogger,
  });
  assert.equal(reloaded.state.creds.me.id, '15550109999@s.whatsapp.net');

  const lids = await reloaded.state.keys.get('lid-mapping', ['p1', 'p2', 'p3', 'missing']);
  assert.deepEqual(collection.findBatchSizes, [2, 2]);
  assert.deepEqual(lids, { p1: 'l1', p2: 'l2', p3: 'l3', missing: null });

  const keys = await reloaded.state.keys.get('app-state-sync-key', ['k1']);
  assert.equal(Buffer.from(keys.k1.keyData).toString('hex'), '01020304');

  const sessions = await reloaded.state.keys.get('session', ['s1']);
  assert.equal(Buffer.isBuffer(sessions.s1.buf), true);
  assert.equal(sessions.s1.buf.toString('utf8'), 'abc');

  await reloaded.state.keys.set({ 'lid-mapping': { p1: null } });
  const afterDelete = await reloaded.state.keys.get('lid-mapping', ['p1']);
  assert.equal(afterDelete.p1, null);

  await reloaded.state.keys.clear();
  const afterClear = await reloaded.state.keys.get('lid-mapping', ['p2']);
  assert.equal(afterClear.p2, null);

  const credsStillPresent = await createMongoAuthStateFromCollection(collection, { logger: silentLogger });
  assert.equal(credsStillPresent.state.creds.me.id, '15550109999@s.whatsapp.net');
});

test('startHealthServer serves 200 JSON on / and /health and 404 on unknown paths', async () => {
  const server = await startHealthServer({
    host: '127.0.0.1',
    port: 0,
    logger: silentLogger,
    getStatus: () => ({ whatsappConnected: true, authStore: 'mongo' }),
  });

  try {
    const resHealth = await fetch(`http://127.0.0.1:${server.port}/health`);
    assert.equal(resHealth.status, 200);
    const body = await resHealth.json();
    assert.equal(body.status, 'ok');
    assert.equal(body.whatsappConnected, true);
    assert.equal(body.authStore, 'mongo');
    assert.equal(typeof body.uptimeSeconds, 'number');

    const resRoot = await fetch(`http://127.0.0.1:${server.port}/`);
    assert.equal(resRoot.status, 200);

    const resNotFound = await fetch(`http://127.0.0.1:${server.port}/unknown`);
    assert.equal(resNotFound.status, 404);
  } finally {
    await server.close();
  }
});
