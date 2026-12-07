const DEFAULT_TIMEOUT_MESSAGE = '⏳ No response received within {seconds} seconds. Please try again.';

/**
 * Formats the relayed target response for posting back into the group.
 * Returns the raw response text unless a custom replyPrefix is configured.
 * @param {string} responseText
 * @param {string} [replyPrefix='']
 * @returns {string}
 */
export function formatReply(responseText, replyPrefix = '') {
  const cleanPrefix = typeof replyPrefix === 'string' ? replyPrefix.trim() : '';
  return cleanPrefix ? `${cleanPrefix}\n\n${responseText}` : responseText;
}

/**
 * Formats the timeout notice posted to the group when the target chat does not reply in time.
 * @param {number} responseTimeoutMs
 * @param {string} [template=DEFAULT_TIMEOUT_MESSAGE]
 * @returns {string}
 */
export function formatTimeoutMessage(responseTimeoutMs, template = DEFAULT_TIMEOUT_MESSAGE) {
  const seconds = Math.round(responseTimeoutMs / 1000);
  const base = typeof template === 'string' && template.trim() ? template.trim() : DEFAULT_TIMEOUT_MESSAGE;
  return base.replace(/\{seconds\}/gi, String(seconds));
}

/**
 * Sequential in-memory FIFO queue that forwards group prompts to the target 1-on-1 chat
 * one at a time so responses never mix across concurrent users.
 */
export class PromptQueue {
  /**
   * @param {object} options
   * @param {(prompt: string, originalMsg?: object) => Promise<void>} options.sendToTarget
   * @param {(text: string, originalMsg: object) => Promise<void>} options.sendToGroup
   * @param {object} [options.logger]
   * @param {number} [options.responseTimeoutMs=30000]
   * @param {number} [options.minDelayMs=1500]
   * @param {number} [options.maxDelayMs=2000]
   * @param {number|null} [options.delayMs=null]
   * @param {boolean} [options.notifyOnTimeout=true]
   * @param {string} [options.replyPrefix='']
   * @param {string} [options.timeoutMessage]
   */
  constructor({
    sendToTarget,
    sendToGroup,
    logger = console,
    responseTimeoutMs = 30_000,
    minDelayMs = 1500,
    maxDelayMs = 2000,
    delayMs = null,
    notifyOnTimeout = true,
    replyPrefix = '',
    timeoutMessage = DEFAULT_TIMEOUT_MESSAGE,
  }) {
    if (typeof sendToTarget !== 'function') {
      throw new TypeError('PromptQueue requires a sendToTarget function');
    }
    if (typeof sendToGroup !== 'function') {
      throw new TypeError('PromptQueue requires a sendToGroup function');
    }

    this.sendToTarget = sendToTarget;
    this.sendToGroup = sendToGroup;
    this.logger = logger;
    this.responseTimeoutMs = responseTimeoutMs;
    this.minDelayMs = minDelayMs;
    this.maxDelayMs = maxDelayMs;
    this.delayMs = delayMs;
    this.notifyOnTimeout = notifyOnTimeout;
    this.replyPrefix = typeof replyPrefix === 'string' ? replyPrefix.trim() : '';
    this.timeoutMessage =
      typeof timeoutMessage === 'string' && timeoutMessage.trim()
        ? timeoutMessage.trim()
        : DEFAULT_TIMEOUT_MESSAGE;

    this.items = [];
    this.isProcessing = false;
    this.stopped = false;
    this.pendingWaiter = null;
    this.activeSleepCancel = null;
    this.idleResolvers = [];
  }

  /**
   * Number of waiting items not yet started.
   * @returns {number}
   */
  get size() {
    return this.items.length;
  }

  /**
   * Whether an item is currently awaiting a reply or delay cooldown.
   * @returns {boolean}
   */
  get active() {
    return this.isProcessing;
  }

  /**
   * Pushes a prompt request onto the FIFO queue.
   * @param {{ prompt: string, originalMsg: object }} entry
   * @returns {number} Current number of queued items
   */
  enqueue({ prompt, originalMsg }) {
    if (this.stopped) {
      this.logger.warn('Queue is stopped; ignoring new prompt');
      return this.items.length;
    }

    const cleanPrompt = typeof prompt === 'string' ? prompt.trim() : '';
    if (!cleanPrompt || !originalMsg) {
      return this.items.length;
    }

    this.items.push({
      prompt: cleanPrompt,
      originalMsg,
      enqueuedAt: Date.now(),
    });

    this.logger.info(
      {
        queuedCount: this.items.length,
        isProcessing: this.isProcessing,
        messageId: originalMsg.key?.id,
      },
      'Enqueued prompt for target chat'
    );

    if (!this.isProcessing) {
      this._processLoop();
    }

    return this.items.length;
  }

  /**
   * Delivers an incoming 1-on-1 text response from the target chat to the active waiter.
   * @param {string} responseText
   * @returns {boolean} True if consumed by an active request
   */
  handleTargetReply(responseText) {
    if (!this.pendingWaiter) {
      this.logger.info('Ignored message from target chat while no request is pending (timed out or direct DM)');
      return false;
    }

    const cleanReply = typeof responseText === 'string' ? responseText.trim() : '';
    if (!cleanReply) {
      return false;
    }

    this.pendingWaiter.resolve(cleanReply);
    return true;
  }

  /**
   * Resolves once the queue has finished processing all currently queued items.
   * @returns {Promise<void>}
   */
  onIdle() {
    if (!this.isProcessing && this.items.length === 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.idleResolvers.push(resolve);
    });
  }

  /**
   * Stops queue processing immediately and cancels pending waiters/timers.
   */
  stop() {
    this.stopped = true;
    this.items.length = 0;

    if (this.pendingWaiter) {
      const err = new Error('Queue stopped');
      err.code = 'QUEUE_STOPPED';
      this.pendingWaiter.reject(err);
    }

    if (this.activeSleepCancel) {
      this.activeSleepCancel();
    }
  }

  async _processLoop() {
    this.isProcessing = true;

    try {
      while (!this.stopped && this.items.length > 0) {
        const item = this.items.shift();
        await this._processItem(item);

        if (!this.stopped) {
          const waitMs = this._nextDelayMs();
          if (waitMs > 0) {
            await this._sleep(waitMs);
          }
        }
      }
    } finally {
      this.isProcessing = false;
      if (!this.stopped && this.items.length > 0) {
        this._processLoop();
        return;
      }
      const resolvers = this.idleResolvers.splice(0);
      for (const resolve of resolvers) {
        resolve();
      }
    }
  }

  async _processItem(item) {
    const messageId = item.originalMsg?.key?.id;
    this.logger.info(
      {
        messageId,
        remainingInQueue: this.items.length,
        promptPreview: item.prompt.slice(0, 80),
      },
      'Processing queued prompt'
    );

    try {
      const responseText = await this._requestTargetResponse(item.prompt, item.originalMsg);
      if (this.stopped) return;

      await this.sendToGroup(formatReply(responseText, this.replyPrefix), item.originalMsg);
      this.logger.info({ messageId }, 'Relayed response to group');
    } catch (err) {
      if (this.stopped || err?.code === 'QUEUE_STOPPED') {
        return;
      }

      if (err?.code === 'TARGET_TIMEOUT') {
        this.logger.warn(
          { messageId, timeoutMs: this.responseTimeoutMs },
          'Timed out waiting for target response; moving to next item'
        );

        if (this.notifyOnTimeout) {
          try {
            await this.sendToGroup(
              formatTimeoutMessage(this.responseTimeoutMs, this.timeoutMessage),
              item.originalMsg
            );
          } catch (sendErr) {
            this.logger.error({ err: sendErr, messageId }, 'Failed to send timeout notice to group');
          }
        }
        return;
      }

      this.logger.error({ err, messageId }, 'Failed to process prompt; moving to next item');
    }
  }

  /**
   * Registers the response waiter before sending to the target chat to avoid race conditions
   * if the reply arrives immediately.
   * @param {string} prompt
   * @param {object} [originalMsg]
   * @returns {Promise<string>}
   */
  _requestTargetResponse(prompt, originalMsg) {
    let timer = null;
    let settled = false;

    return new Promise((resolve, reject) => {
      const cleanup = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        this.pendingWaiter = null;
      };

      const finishResolve = (text) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(text);
      };

      const finishReject = (err) => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(err);
      };

      timer = setTimeout(() => {
        const timeoutErr = new Error(`Target response timed out after ${this.responseTimeoutMs}ms`);
        timeoutErr.code = 'TARGET_TIMEOUT';
        finishReject(timeoutErr);
      }, this.responseTimeoutMs);

      this.pendingWaiter = {
        resolve: finishResolve,
        reject: finishReject,
      };

      Promise.resolve()
        .then(() => this.sendToTarget(prompt, originalMsg))
        .catch((sendErr) => {
          finishReject(sendErr);
        });
    });
  }

  _nextDelayMs() {
    if (typeof this.delayMs === 'number' && Number.isFinite(this.delayMs) && this.delayMs >= 0) {
      return this.delayMs;
    }
    const min = Math.max(0, this.minDelayMs);
    const max = Math.max(min, this.maxDelayMs);
    return min + Math.floor(Math.random() * (max - min + 1));
  }

  _sleep(ms) {
    if (ms <= 0 || this.stopped) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer = null;
      const done = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        this.activeSleepCancel = null;
        resolve();
      };
      this.activeSleepCancel = done;
      timer = setTimeout(done, ms);
    });
  }
}
