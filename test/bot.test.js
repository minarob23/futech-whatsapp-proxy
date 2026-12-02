import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { PromptQueue, formatReply, formatTimeoutMessage } from '../src/queue.js';
import {
  cleanupEmptyAuthFiles,
  createBatchedKeyStore,
  createIncomingMessageHandler,
  doesMessageMatchJid,
  extractMessageText,
  extractPrompt,
  isConfiguredJid,
  normalizeConfiguredJid,
  normalizePhoneDigits,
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
