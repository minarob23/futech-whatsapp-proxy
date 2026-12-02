# FuTech WhatsApp Proxy Bot

A lightweight Node.js bridge built with `@whiskeysockets/baileys` that forwards prompts from a **WhatsApp group** (`GROUP_JID`) to a **1-on-1 target chat** (`TARGET_JID`) using a secondary WhatsApp account, then relays replies back to the group as quoted replies.

## Features

- **Centralized `.env` Configuration:** All JIDs, phone numbers, prefixes, timeouts, delays, and socket tuning options are configured directly in `.env`.
- **Persistent Session Auth:** Stores WhatsApp Web credentials in `AUTH_DIR` (`auth_info_baileys/`) with batched key-store I/O and startup 0-byte file cleanup.
- **Group JID Discovery:** Automatically lists participating groups on startup and logs incoming `@g.us` JIDs when `GROUP_JID` is not set.
- **Sequential FIFO Queue (`src/queue.js`):** Processes `!ai <prompt>` requests strictly one at a time so responses from `TARGET_JID` never mix across concurrent users.
- **Timeout & Rate-Limit Protection:** Applies configurable response timeout fallback (`RESPONSE_TIMEOUT_MS`) and natural delay between queue items (`QUEUE_MIN_DELAY_MS`–`QUEUE_MAX_DELAY_MS`).
- **Resilient Reconnection:** Auto-reconnects with exponential backoff on transient disconnects and exits cleanly on `DisconnectReason.loggedOut`.

## Setup

> **Prerequisite:** **Node.js 20+** is required (`@whiskeysockets/baileys` v7 enforces `node >= 20.0.0`).

1. **Install dependencies:**
   ```bash
   npm install
   ```

2. **Create `.env` from `.env.example`:**
   ```bash
   cp .env.example .env
   ```
   On Windows PowerShell:
   ```powershell
   Copy-Item .env.example .env
   ```
   Set `TARGET_JID` to the 1-on-1 target WhatsApp JID (for example `15551234567@s.whatsapp.net`), `BOT_PHONE_NUMBER` to your secondary number in international digits without `+`, and leave `GROUP_JID` blank on your first run if you do not know it yet.

3. **First-time Authentication (QR Code or Pairing Code):**
   Run the bot directly in your terminal first so the QR code or pairing code renders cleanly:
   ```bash
   npm start
   ```
   - With `PAIRING_MODE=qr` (default): on your secondary phone, open **WhatsApp → Linked Devices → Link a Device** and scan the terminal QR code.
   - With `PAIRING_MODE=code`: enter the 8-character pairing code printed for `BOT_PHONE_NUMBER`.
   - Once connected, check the console output for your group JID (`120363XXXXXXXXXX@g.us`) and add it to `.env` as `GROUP_JID`.
   - Press `Ctrl+C` and restart (`npm start`) to verify `!ai hello` works in the group.

## Running in Production with `pm2`

1. **Install `pm2` globally (if not already installed):**
   ```bash
   npm install -g pm2
   ```

2. **Start the bot (after `auth_info_baileys/` has been paired):**
   ```bash
   pm2 start src/index.js --name futech-whatsapp-proxy
   ```

3. **Useful `pm2` commands:**
   ```bash
   pm2 logs futech-whatsapp-proxy   # View live logs
   pm2 restart futech-whatsapp-proxy
   pm2 stop futech-whatsapp-proxy
   pm2 save                         # Persist process list across reboots
   pm2 startup                      # Configure OS startup hook
   ```

## Re-authenticating After Logout

If the session is logged out (`DisconnectReason.loggedOut`), the bot stops cleanly instead of looping:

```bash
pm2 stop futech-whatsapp-proxy
rm -rf auth_info_baileys
npm start   # Pair again, then Ctrl+C
pm2 start futech-whatsapp-proxy
```

On Windows PowerShell, replace `rm -rf auth_info_baileys` with:

```powershell
Remove-Item -Recurse -Force auth_info_baileys
```

## Deploying Online for Free (24/7)

Because this bot maintains a **persistent WebSocket connection** via Baileys and saves session keys locally in `auth_info_baileys/`, choose a host with **Node.js 20+**, **continuous 24/7 uptime**, and **persistent disk storage**.

> **Platforms to avoid:**
> - **Vercel / Netlify / Cloudflare Workers:** Serverless HTTP functions terminate after a few seconds and cannot keep a WhatsApp WebSocket open.
> - **Render (Free Web Service) / Koyeb (Free Web Service):** Require an open HTTP `PORT`, spin down after inactivity, and use ephemeral storage that wipes `auth_info_baileys/` on restarts.
> - **Railway Free Plan:** Only includes a small monthly credit ($1/month after the trial), which is quickly exhausted by a 24/7 worker.

### Option 1 (Recommended): Oracle Cloud Always Free VPS (24/7)

Oracle Cloud Infrastructure (OCI) provides **Always Free** Ubuntu VMs (up to 2 AMD Micro VMs, or ARM Ampere A1 instances within Always Free limits) with persistent block storage and true 24/7 uptime *(requires a card for identity verification, while Always Free usage stays $0)*.

1. **Create an Always Free Ubuntu VM** in Oracle Cloud and connect via SSH.
2. **Install Node.js 20 LTS, Git, and `pm2`:**
   ```bash
   curl -fsSL https://deb.nodesource.com/setup_20.x | sudo -E bash -
   sudo apt-get install -y nodejs git
   sudo npm install -g pm2
   ```
3. **Clone the repository and install production dependencies:**
   ```bash
   git clone https://github.com/<your-username>/<your-repo>.git
   cd <your-repo>
   npm install --omit=dev
   cp .env.example .env
   ```
4. **Configure `.env` for headless server pairing:**
   ```bash
   nano .env
   ```
   Set at least:
   - `TARGET_JID=<target-number>@s.whatsapp.net`
   - `BOT_PHONE_NUMBER=<bot-number-without-plus>`
   - `PAIRING_MODE=code` *(recommended on remote servers so you get an 8-character code in SSH instead of scanning a terminal QR)*
   - `GROUP_JID=` *(leave blank on your first run to auto-discover it)*
5. **Pair WhatsApp and grab your `GROUP_JID`:**
   ```bash
   npm start
   ```
   - Open WhatsApp on your bot phone → **Linked Devices → Link a Device → Link with phone number instead** and enter the printed pairing code.
   - Once connected, copy your group's JID (`120363XXXXXXXXXX@g.us`) from the console output, press `Ctrl+C`, and add it to `.env` as `GROUP_JID`.
6. **Keep the bot running 24/7 with `pm2`:**
   ```bash
   pm2 start src/index.js --name futech-whatsapp-proxy
   pm2 save
   pm2 startup   # Run the sudo command printed by pm2 so it auto-starts on reboot
   ```

### Option 2: Google Cloud Always Free (`e2-micro` VM)

Google Cloud Compute Engine includes 1 **Always Free** `e2-micro` VM per month in `us-west1`, `us-central1`, or `us-east1`:

1. Create a Compute Engine VM with:
   - **Machine type:** `e2-micro`
   - **Region:** `us-west1`, `us-central1`, or `us-east1`
   - **Boot disk:** Ubuntu 22.04/24.04 LTS on **Standard Persistent Disk** (30 GB or less — do *not* choose Balanced/SSD, or it will bill outside the Always Free tier)
2. Click the **SSH** button directly in the Google Cloud Console.
3. Follow steps **2–6** from **Option 1** above.

### Option 3: Free Node.js Bot Hosting Panels (No Credit Card Required)

If you do not have a card for Oracle Cloud / GCP, you can use community-run free Pterodactyl / container-based Node.js bot hosts (such as **Bot-Hosting.net** or similar free Node.js worker panels) that provide persistent storage and a live web console:

1. Push your copy of this repository to GitHub (making sure `.env` and `auth_info_baileys/` are excluded).
2. Create a new **Node.js** server in the hosting panel and select **Node.js 20+** as the runtime.
3. Connect your GitHub repository (or upload the project files excluding `node_modules/`).
4. In the panel's **Files** tab, copy `.env.example` to `.env` and fill in `TARGET_JID`, `BOT_PHONE_NUMBER`, and `PAIRING_MODE=code` (or set those variables in the panel's **Startup / Environment** tab).
5. Set the startup command to `npm start` and start the server.
6. Open the **Console** tab to read your 8-character pairing code, link your WhatsApp account, copy the logged `GROUP_JID` into `.env`, and restart the server.

### Option 4: Any Other Free-Tier Linux VPS (AWS EC2 / Azure / Oracle / Student Pack)

Any Ubuntu/Debian VPS (such as AWS EC2 `t2.micro`/`t3.micro` 12-month Free Tier or GitHub Student Developer Pack VPS credits) works identically using steps **2–6** in **Option 1**.

## Pushing to GitHub Safely

`.gitignore` is already configured to exclude `node_modules/`, `.env`, `auth_info_baileys/`, `logs/`, and `*.log`. Never commit `.env` or `auth_info_baileys/` to a public repository.

```bash
git init
git add .
git status   # Confirm .env, auth_info_baileys/, and node_modules/ are NOT listed
git commit -m "Initial commit"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo>.git
git push -u origin main
```

## Verification

Run the unit test suite:

```bash
npm test
```
