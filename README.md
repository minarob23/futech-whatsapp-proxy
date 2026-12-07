# FuTech WhatsApp Proxy Bot

A lightweight Node.js bridge built with `@whiskeysockets/baileys` that forwards prompts from a **WhatsApp group** (`GROUP_JID`) to a **1-on-1 target chat** (`TARGET_JID`) using a secondary WhatsApp account, then relays replies back to the group as quoted replies.

## Features

- **Centralized `.env` Configuration:** All JIDs, phone numbers, prefixes, timeouts, delays, and socket tuning options are configured directly in `.env`.
- **Dual Auth Persistence (`src/auth-store.js` & `src/whatsapp.js`):** Supports batched local file storage in `AUTH_DIR` (`auth_info_baileys/`) or **MongoDB** when `MONGODB_URI` is set.
- **Built-in Health Server (`src/server.js`):** Optional `GET /health` and `GET /` endpoints controlled by `ENABLE_HEALTH_SERVER` in `.env`.
- **Sequential FIFO Queue (`src/queue.js`):** Processes `!ai <prompt>` requests strictly one at a time so responses never mix across concurrent users.
- **Resilient Reconnection:** Auto-reconnects with exponential backoff on transient disconnects and exits cleanly on `DisconnectReason.loggedOut`.

## Free Deployment on Bot-Hosting.net (No GitHub, No Credit Card, No Docker)

1. **Create a free Node.js server on Bot-Hosting.net** and open the **Startup** tab:
   - Select **Node.js 20** or **Node.js 22**.
   - Set **Startup File / Main File** to `src/index.js`.
2. **Prepare `.env` & upload package:**
   - Copy `.env.example` to `.env` and set `TARGET_JID`, `GROUP_JID`, `BOT_PHONE_NUMBER=20XXXXXXXXXX`, `PAIRING_MODE=code`, and `ENABLE_HEALTH_SERVER=false`.
   - Archive `package.json`, `package-lock.json`, `.env`, and `src/` into a `.zip` file, upload it in **Files**, click **Unarchive / Extract**, and delete the `.zip`.
3. **Start & Pair once:**
   - Click **Start** in **Console**.
   - Look for `WhatsApp Pairing Code for 20XXXXXXXXXX: XXXX-XXXX` in the logs and enter it on your secondary phone via **Linked Devices → Link a Device → Link with phone number instead**.

## Local Setup

1. **Install dependencies:**
   ```bash
   npm install
   ```

2. **Create `.env` from `.env.example` and start:**
   ```bash
   cp .env.example .env
   npm start
   ```

## Verification

Run the unit test suite:

```bash
npm test
```
