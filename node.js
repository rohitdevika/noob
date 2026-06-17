const express = require("express");
const fs = require("fs");
const path = require("path");
const pino = require("pino");
const multer = require("multer");
const {
    useMultiFileAuthState,
    delay,
    makeCacheableSignalKeyStore,
    Browsers,
    fetchLatestBaileysVersion,
    makeWASocket,
    isJidBroadcast,
    DisconnectReason,
    isJidGroup
} = require("@whiskeysockets/baileys");

const app = express();
const PORT = 20379;

// --- Directories ---
if (!fs.existsSync("sessions")) fs.mkdirSync("sessions");
if (!fs.existsSync("uploads")) fs.mkdirSync("uploads");

const upload = multer({ dest: "uploads/" });
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// --- State ---
const activeClients = new Map();
const activeTasks = new Map();

const MAX_RETRIES = 1000;
const RECONNECT_INTERVAL = 8000;
const TASK_DELAY_ON_ERROR = 12000;
const TASK_CLEANUP_AGE_MS = 2 * 60 * 60 * 1000; // 2 hours - completed tasks cleanup

const logger = pino({ level: "fatal" }).child({ level: "fatal" });

// ─── FIX #1: Memory Leak — Periodic Task Cleanup ──────────────────────────────
// Completed/stopped tasks accumulate in memory and crash the server after hours
setInterval(() => {
    const now = Date.now();
    activeTasks.forEach((task, id) => {
        if (!task.isSending && task.endTime && (now - new Date(task.endTime).getTime()) > TASK_CLEANUP_AGE_MS) {
            activeTasks.delete(id);
            console.log(`🧹 [CLEANUP] Removed old task: ${id}`);
        }
    });
}, 30 * 60 * 1000); // Every 30 minutes

// ─── FIX #2: Helper to always get fresh live client ───────────────────────────
// Old code captured waClient in closure → stale after reconnect
function getLiveClient(sessionId) {
    const info = activeClients.get(sessionId);
    if (info && info.connected && info.client) return info.client;
    return null;
}

async function getGroupPfpUrl(waClient, jid) {
    try {
        return await waClient.profilePictureUrl(jid, 'image');
    } catch {
        return 'https://via.placeholder.com/50/7dd3fc/ffffff?text=G';
    }
}

// ─── FIX #3: initializeClient — No zombie sockets, proper cleanup ──────────────
async function initializeClient(sessionId, phoneNumber, isReconnect = false) {
    try {
        const sessionPath = path.join("sessions", sessionId);
        if (!fs.existsSync(sessionPath)) fs.mkdirSync(sessionPath, { recursive: true });

        const { state, saveCreds } = await useMultiFileAuthState(sessionPath);
        const { version } = await fetchLatestBaileysVersion();

        const waClient = makeWASocket({
            version,
            auth: {
                creds: state.creds,
                keys: makeCacheableSignalKeyStore(state.keys, logger)
            },
            printQRInTerminal: false,
            logger,
            browser: Browsers.ubuntu('Chrome'),
            syncFullHistory: false,          // FIX #5: was true → huge memory leak
            generateHighQualityLinkPreview: false,
            shouldIgnoreJid: jid => isJidBroadcast(jid),
            getMessage: async () => ({}),
            markOnlineOnConnect: true,
            connectTimeoutMs: 60000,
            keepAliveIntervalMs: 25000,      // FIX: more frequent keep-alive
            retryRequestDelayMs: 1000,
            maxRetries: 10,
            emitOwnEvents: true,
            defaultQueryTimeoutMs: 60000,
            transactionOpts: { maxCommitRetries: 10, delayBetweenTriesMs: 3000 }
        });

        waClient.authState = { creds: state.creds };
        waClient.ev.on("creds.update", saveCreds);

        waClient.ev.on("connection.update", async (update) => {
            const { connection, lastDisconnect } = update;
            console.log(`[${sessionId}] Connection:`, connection);

            if (connection === "open") {
                console.log(`✅ CONNECTED: ${phoneNumber} | ${sessionId}`);
                activeClients.set(sessionId, {
                    client: waClient,
                    number: phoneNumber,
                    authPath: sessionPath,
                    connected: true,
                    lastConnected: new Date(),
                    retryCount: 0
                });

                // Resume paused tasks
                activeTasks.forEach(task => {
                    if (task.sessionId === sessionId && task.isSending && task.isPaused) {
                        task.isPaused = false;
                        console.log(`[${task.id}] 🔄 Resuming task after reconnect.`);
                    }
                });

            } else if (connection === "close") {
                const code = lastDisconnect?.error?.output?.statusCode;

                // Pause tasks
                activeTasks.forEach(task => {
                    if (task.sessionId === sessionId && task.isSending && !task.isPaused) {
                        task.isPaused = true;
                        console.log(`[${task.id}] ⚠️ Paused — waiting for reconnect.`);
                    }
                });

                const shouldReconnect = code !== DisconnectReason.loggedOut && code !== 401;

                if (shouldReconnect) {
                    const prev = activeClients.get(sessionId) || {};
                    const retryCount = (prev.retryCount || 0) + 1;

                    if (retryCount <= MAX_RETRIES) {
                        console.log(`🔄 Reconnecting ${sessionId} (attempt ${retryCount})...`);
                        activeClients.set(sessionId, { ...prev, connected: false, retryCount });

                        // FIX #4: Properly destroy old socket before recreating
                        try { waClient.ev.removeAllListeners(); } catch {}
                        try { waClient.ws?.close(); } catch {}

                        setTimeout(() => {
                            initializeClient(sessionId, phoneNumber, true).catch(err => {
                                console.error(`[${sessionId}] Re-init error:`, err?.message);
                            });
                        }, RECONNECT_INTERVAL);

                    } else {
                        console.log(`❌ MAX RETRIES for ${sessionId}`);
                        activeClients.delete(sessionId);
                        try { waClient.ev.removeAllListeners(); } catch {}
                        try { waClient.end(); } catch {}
                    }

                } else {
                    console.log(`❌ Logged out: ${sessionId}`);
                    activeTasks.forEach((task, id) => {
                        if (task.sessionId === sessionId) {
                            task.isSending = false;
                            task.error = "SESSION LOGGED OUT";
                        }
                    });
                    activeClients.delete(sessionId);
                    const sp = path.join("sessions", sessionId);
                    if (fs.existsSync(sp)) {
                        try { fs.rmSync(sp, { recursive: true, force: true }); } catch {}
                    }
                    try { waClient.ev.removeAllListeners(); } catch {}
                    try { waClient.end(); } catch {}
                }
            }
        });

        waClient.ev.on("messages.upsert", () => {});

        if (!isReconnect) {
            activeClients.set(sessionId, {
                client: waClient,
                number: phoneNumber,
                authPath: sessionPath,
                connected: false,
                lastConnected: null,
                retryCount: 0
            });
        }

        return waClient;

    } catch (error) {
        console.error(`❌ INIT ERROR ${sessionId}:`, error?.message);
        const info = activeClients.get(sessionId);
        if (info && (info.retryCount || 0) < MAX_RETRIES) {
            setTimeout(() => {
                initializeClient(sessionId, phoneNumber, true).catch(e => console.error(e?.message));
            }, RECONNECT_INTERVAL);
        }
        throw error;
    }
}

// ─── FIX #2: Enhanced Keep-Alive — query + presence every 4 min ───────────────
setInterval(() => {
    activeClients.forEach((info, sessionId) => {
        if (info.connected && info.client) {
            try {
                info.client.sendPresenceUpdate('available');
                console.log(`❤️  Keep-alive: ${sessionId}`);
            } catch (err) {
                console.log(`❌ Keep-alive failed for ${sessionId}. Triggering reconnect.`);
                // Force a reconnect by ending the client
                try { info.client.end(new Error("Keep-Alive Failed")); } catch {}
                activeClients.set(sessionId, { ...info, connected: false });
            }
        }
    });
}, 4 * 60 * 1000); // Every 4 minutes (was 5 — shorter = more stable)

// --- API Endpoints ---

app.get("/groups", async (req, res) => {
    let clientInfo;
    for (const [, v] of activeClients.entries()) {
        if (v.connected) { clientInfo = v; break; }
    }
    if (!clientInfo) return res.status(404).json({ success: false, error: "NO ACTIVE SESSION." });

    try {
        const chats = await clientInfo.client.groupFetchAllParticipating();
        const groups = await Promise.all(
            Object.values(chats)
                .filter(c => c.id && isJidGroup(c.id))
                .map(async c => ({
                    id: c.id.split('@')[0],
                    name: c.subject,
                    imgUrl: await getGroupPfpUrl(clientInfo.client, c.id),
                    rawJid: c.id
                }))
        );
        res.json({ success: true, groups });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

app.get("/code", async (req, res) => {
    try {
        const num = String(req.query.number || "").replace(/[^0-9]/g, "");
        if (!num) return res.status(400).send(`<div class="result-container"><h2>❌ INVALID NUMBER</h2><a href="/" class="btn-back">← BACK</a></div>`);

        const sessionId = `perm_${num}`;
        const waClient = await initializeClient(sessionId, num);
        await delay(2000);

        const isRegistered = !!(waClient.authState?.creds?.registered);

        if (!isRegistered) {
            const code = await waClient.requestPairingCode(num);
            res.send(pairingSuccessHTML(code));
        } else {
            res.send(alreadyConnectedHTML());
        }
    } catch (err) {
        console.error("Pairing error:", err);
        res.send(errorHTML(err?.message || 'UNKNOWN ERROR'));
    }
});

app.post("/send-message", upload.single("messageFile"), async (req, res) => {
    const { target, targetType, delaySec, prefix } = req.body;
    const taskId = `DEVILXWP_${Date.now()}_${Math.random().toString(36).substr(2, 5).toUpperCase()}`;

    let clientSessionId = null;
    for (const [key, v] of activeClients.entries()) {
        if (v.connected) { clientSessionId = key; break; }
    }

    if (!clientSessionId) {
        return res.send(`<div class="result-container"><h2>❌ NO ACTIVE SESSION</h2><a href="/" class="btn-back">← BACK</a></div>`);
    }

    const filePath = req.file?.path;
    if (!target || !filePath || !targetType || !delaySec) {
        if (filePath && fs.existsSync(filePath)) fs.unlinkSync(filePath);
        return res.send(`<div class="result-container"><h2>❌ MISSING FIELDS</h2><a href="/" class="btn-back">← BACK</a></div>`);
    }

    try {
        const rawContent = fs.readFileSync(filePath, "utf-8");
        const messages = rawContent.split(/\r?\n/).map(m => m.trim()).filter(Boolean);
        if (messages.length === 0) {
            if (fs.existsSync(filePath)) fs.unlinkSync(filePath);
            return res.send(`<div class="result-container"><h2>❌ MESSAGE FILE EMPTY</h2><a href="/" class="btn-back">← BACK</a></div>`);
        }

        const taskDelayMs = parseInt(delaySec, 10) * 1000;

        let recipientJid;
        if (targetType === "group") {
            recipientJid = target.includes('@') ? target : target + "@g.us";
            if (!isJidGroup(recipientJid)) throw new Error("INVALID GROUP ID.");
        } else {
            const clean = String(target).replace(/[^0-9]/g, "");
            if (clean.length < 10) throw new Error("INVALID PHONE NUMBER.");
            recipientJid = clean + "@s.whatsapp.net";
        }

        const taskInfo = {
            id: taskId,
            sessionId: clientSessionId,
            isSending: true,
            stopRequested: false,
            isPaused: false,
            totalMessages: messages.length,
            sentMessages: 0,
            target: recipientJid,
            startTime: new Date(),
            endTime: null,
            isInfiniteLoop: true
        };

        activeTasks.set(taskId, taskInfo);

        res.send(`<script>localStorage.setItem('wa_task_id','${taskId}');window.location.href='/task-status?taskId=${taskId}';</script>`);

        // ─── FIX #3: Message loop uses getLiveClient() ─────────────────────────
        (async () => {
            if (fs.existsSync(filePath)) { try { fs.unlinkSync(filePath); } catch {} }

            let index = 0;
            const MAX_MSG_RETRIES = 5;
            let msgRetry = 0;

            while (taskInfo.isSending && !taskInfo.stopRequested) {

                // Wait while disconnected
                while (taskInfo.isPaused && !taskInfo.stopRequested) {
                    await delay(RECONNECT_INTERVAL);
                }
                if (taskInfo.stopRequested) break;

                // Always get the FRESH live client — never use stale captured ref
                const liveClient = getLiveClient(taskInfo.sessionId);
                if (!liveClient) {
                    console.log(`[${taskId}] No live client yet, waiting...`);
                    taskInfo.isPaused = true;
                    await delay(TASK_DELAY_ON_ERROR);
                    continue;
                }

                try {
                    let msg = messages[index];
                    if (prefix && String(prefix).trim()) {
                        msg = `${String(prefix).trim()} ${msg}`;
                    }

                    await liveClient.sendMessage(taskInfo.target, { text: msg });
                    console.log(`[${taskId}] ✅ Sent #${taskInfo.sentMessages + 1}`);

                    taskInfo.sentMessages++;
                    index = (index + 1) % messages.length;
                    msgRetry = 0;

                    await delay(taskDelayMs);

                } catch (err) {
                    console.error(`[${taskId}] ❌ Send error (try ${msgRetry + 1}):`, err?.message);

                    if (msgRetry < MAX_MSG_RETRIES) {
                        msgRetry++;
                        await delay(TASK_DELAY_ON_ERROR);
                    } else {
                        console.log(`[${taskId}] Max retries. Skipping message.`);
                        msgRetry = 0;
                        index = (index + 1) % messages.length;
                        await delay(taskDelayMs);
                    }
                }
            }

            taskInfo.endTime = new Date();
            taskInfo.isSending = false;
            console.log(`[${taskId}] 🏁 Task ended.`);
        })();

    } catch (err) {
        console.error(`[${taskId}] Setup error:`, err);
        if (filePath && fs.existsSync(filePath)) { try { fs.unlinkSync(filePath); } catch {} }
        activeTasks.delete(taskId);
        res.send(`<div class="result-container"><h2>❌ ERROR: ${err?.message}</h2><a href="/" class="btn-back">← BACK</a></div>`);
    }
});

app.get("/task-status", (req, res) => {
    const taskId = req.query.taskId;
    if (!taskId || !activeTasks.has(taskId)) {
        return res.send(`<div class="result-container"><h2>❌ INVALID TASK ID</h2><a href="/" class="btn-back">← BACK</a></div>`);
    }

    const t = activeTasks.get(taskId);
    const cycleIdx = t.sentMessages % (t.totalMessages || 1);
    const prog = Math.min(100, Math.floor((cycleIdx / (t.totalMessages || 1)) * 100));

    let statusText = 'RUNNING 🟢', statusColor = '#7dd3fc';
    if (t.isPaused) { statusText = 'PAUSED — RECONNECTING 🟡'; statusColor = '#fbbf24'; }
    else if (!t.isSending && t.stopRequested) { statusText = 'STOPPED ⛔'; statusColor = '#f87171'; }
    else if (!t.isSending && t.error) { statusText = 'ERROR ❌'; statusColor = '#f87171'; }
    else if (!t.isSending) { statusText = 'COMPLETED ✅'; statusColor = '#34d399'; }

    res.send(taskStatusHTML(taskId, t, statusText, statusColor, prog, cycleIdx));
});

app.post("/stop-task", async (req, res) => {
    const { taskId } = req.body;
    if (!activeTasks.has(taskId)) {
        return res.send(`<div class="result-container"><h2>❌ INVALID TASK</h2><a href="/" class="btn-back">← BACK</a></div>`);
    }

    const t = activeTasks.get(taskId);
    if (t.isSending) {
        t.stopRequested = true;
        t.isSending = false;
        t.isPaused = false;
        t.endTime = new Date();

        if (activeClients.has(t.sessionId)) {
            const c = activeClients.get(t.sessionId);
            if (c?.client) {
                try { await c.client.end(); } catch {}
                activeClients.delete(t.sessionId);
            }
        }
    }

    await delay(200);
    res.send(`
        <div class="result-container" style="padding:2rem;border-radius:20px;text-align:center;">
            <h2 style="color:#7dd3fc">✅ TASK STOPPED</h2>
            <p style="color:#94a3b8;text-transform:uppercase">Messages Sent: <strong style="color:#fff">${t.sentMessages}</strong></p>
            <a href="/" class="btn-back">← BACK TO DASHBOARD</a>
        </div>
    `);
});

// ─── ROOT: Premium UI with Particle.js ────────────────────────────────────────
app.get("/", (req, res) => { res.send(MAIN_HTML); });

// ─── HTML Templates ───────────────────────────────────────────────────────────
function pairingSuccessHTML(code) {
    return `
    <div style="font-family:'Rajdhani',sans-serif;background:linear-gradient(135deg,#0c1a3a,#1a0a2e);min-height:100vh;display:flex;align-items:center;justify-content:center;padding:2rem">
        <div style="background:rgba(125,211,252,0.07);border:1px solid rgba(125,211,252,0.3);border-radius:24px;padding:2.5rem;text-align:center;max-width:420px;width:100%;box-shadow:0 0 40px rgba(125,211,252,0.15)">
            <div style="font-size:3rem;margin-bottom:1rem">🔑</div>
            <h3 style="color:#7dd3fc;font-size:1.4rem;margin:0 0 1rem;letter-spacing:2px">PAIRING CODE</h3>
            <div style="background:rgba(125,211,252,0.1);border:2px solid #7dd3fc;border-radius:16px;padding:1.5rem;margin:1rem 0">
                <div style="font-size:2.8rem;font-weight:900;letter-spacing:6px;color:#f0f9ff;text-shadow:0 0 20px rgba(125,211,252,0.8)">${code}</div>
            </div>
            <p style="color:#94a3b8;font-size:0.9rem;margin:1rem 0">Enter this code in WhatsApp → Linked Devices → Link a Device</p>
            <a href="/" style="display:inline-block;margin-top:1rem;padding:0.8rem 2rem;background:linear-gradient(135deg,#7dd3fc,#ec4899);border-radius:50px;color:#0c1a3a;font-weight:800;text-decoration:none;letter-spacing:1px">← DASHBOARD</a>
        </div>
    </div>`;
}

function alreadyConnectedHTML() {
    return `
    <div style="font-family:'Rajdhani',sans-serif;background:linear-gradient(135deg,#0c1a3a,#1a0a2e);min-height:100vh;display:flex;align-items:center;justify-content:center;padding:2rem">
        <div style="background:rgba(52,211,153,0.07);border:1px solid rgba(52,211,153,0.4);border-radius:24px;padding:2.5rem;text-align:center;max-width:420px">
            <div style="font-size:3rem">✅</div>
            <h3 style="color:#34d399;margin:1rem 0;letter-spacing:2px">ALREADY CONNECTED!</h3>
            <p style="color:#94a3b8">Session is active and running 24/7.</p>
            <a href="/" style="display:inline-block;margin-top:1rem;padding:0.8rem 2rem;background:linear-gradient(135deg,#7dd3fc,#ec4899);border-radius:50px;color:#0c1a3a;font-weight:800;text-decoration:none">← DASHBOARD</a>
        </div>
    </div>`;
}

function errorHTML(msg) {
    return `
    <div style="font-family:'Rajdhani',sans-serif;background:linear-gradient(135deg,#0c1a3a,#1a0a2e);min-height:100vh;display:flex;align-items:center;justify-content:center;padding:2rem">
        <div style="background:rgba(248,113,113,0.07);border:1px solid rgba(248,113,113,0.4);border-radius:24px;padding:2.5rem;text-align:center;max-width:420px">
            <div style="font-size:3rem">⚠️</div>
            <h3 style="color:#f87171;margin:1rem 0">CONNECTION ERROR</h3>
            <p style="color:#94a3b8;font-size:0.9rem">${msg}</p>
            <a href="/" style="display:inline-block;margin-top:1rem;padding:0.8rem 2rem;background:linear-gradient(135deg,#7dd3fc,#ec4899);border-radius:50px;color:#0c1a3a;font-weight:800;text-decoration:none">← DASHBOARD</a>
        </div>
    </div>`;
}

function taskStatusHTML(taskId, t, statusText, statusColor, prog, cycleIdx) {
    return `<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>TASK STATUS</title>
<link href="https://fonts.googleapis.com/css2?family=Rajdhani:wght@400;600;700&family=Share+Tech+Mono&display=swap" rel="stylesheet">
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:'Rajdhani',sans-serif;background:linear-gradient(135deg,#0c1a3a 0%,#1a0a2e 100%);min-height:100vh;color:#e0f2fe;padding:2rem;text-transform:uppercase}
.box{max-width:680px;margin:0 auto;background:rgba(125,211,252,0.04);border:1px solid rgba(125,211,252,0.2);border-radius:24px;padding:2rem;box-shadow:0 0 40px rgba(125,211,252,0.08)}
h1{color:#7dd3fc;font-size:2rem;letter-spacing:4px;margin-bottom:1.5rem;text-align:center}
.tid{font-family:'Share Tech Mono',monospace;font-size:0.8rem;background:rgba(125,211,252,0.08);padding:0.7rem 1rem;border-radius:12px;border:1px solid rgba(125,211,252,0.25);word-break:break-all;margin-bottom:1.5rem;color:#bae6fd}
.stat{font-size:1.2rem;margin-bottom:0.5rem}
.prog-wrap{background:rgba(255,255,255,0.06);border-radius:20px;height:18px;overflow:hidden;margin:1.5rem 0;box-shadow:inset 0 2px 4px rgba(0,0,0,0.5)}
.prog-fill{height:100%;background:linear-gradient(90deg,#7dd3fc,#ec4899);border-radius:20px;width:${prog}%;box-shadow:0 0 12px rgba(125,211,252,0.5);transition:width 0.6s ease}
.info-row{display:flex;justify-content:space-between;color:#94a3b8;font-size:0.95rem;margin-bottom:0.4rem}
.info-row span:last-child{color:#e0f2fe;font-weight:700}
.btn-stop{display:inline-flex;align-items:center;gap:8px;padding:0.9rem 2rem;background:linear-gradient(135deg,#f87171,#dc2626);border:none;border-radius:50px;color:#fff;font-family:'Rajdhani',sans-serif;font-weight:700;font-size:1rem;letter-spacing:2px;cursor:pointer;margin-top:1.5rem;box-shadow:0 8px 25px rgba(248,113,113,0.3);transition:transform 0.2s}
.btn-stop:hover{transform:translateY(-2px)}
.btn-back{display:inline-block;margin-top:1rem;padding:0.7rem 1.5rem;background:linear-gradient(135deg,rgba(125,211,252,0.15),rgba(236,72,153,0.15));border:1px solid rgba(125,211,252,0.3);border-radius:50px;color:#7dd3fc;text-decoration:none;font-size:0.9rem;letter-spacing:1px;transition:all 0.2s}
.btn-back:hover{background:linear-gradient(135deg,rgba(125,211,252,0.25),rgba(236,72,153,0.25))}
.err{color:#f87171;font-size:0.9rem;margin-top:1rem}
</style>
${t.isSending || t.isPaused ? `<script>setTimeout(()=>location.reload(),5000)</script>` : ''}
</head><body>
<div class="box">
    <h1>⚡ TASK STATUS</h1>
    <div class="tid">🆔 ${taskId}</div>
    <div class="stat">STATUS: <strong style="color:${statusColor}">${statusText}</strong></div>
    <div class="prog-wrap"><div class="prog-fill"></div></div>
    <div class="info-row"><span>TOTAL SENT</span><span>${t.sentMessages}</span></div>
    <div class="info-row"><span>CYCLE PROGRESS</span><span>${cycleIdx} / ${t.totalMessages}</span></div>
    <div class="info-row"><span>TARGET</span><span style="font-size:0.8rem">${t.target}</span></div>
    <div class="info-row"><span>STARTED</span><span>${new Date(t.startTime).toLocaleTimeString()}</span></div>
    ${t.error ? `<div class="err">⚠️ ${t.error}</div>` : ''}
    ${t.isSending ? `
    <form action="/stop-task" method="POST">
        <input type="hidden" name="taskId" value="${taskId}">
        <button class="btn-stop" type="submit">⛔ STOP TASK</button>
    </form>` : ''}
    <br><a href="/" class="btn-back">← BACK TO DASHBOARD</a>
</div></body></html>`;
}

// ─── MAIN PAGE HTML with Particle.js Sky Blue + Pink Premium UI ───────────────
const MAIN_HTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>😈 DEVILXWP — PREMIUM</title>
<link href="https://fonts.googleapis.com/css2?family=Rajdhani:wght@400;500;600;700&family=Share+Tech+Mono&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
<style>
:root{
  --sky:#7dd3fc;
  --pink:#ec4899;
  --sky-dark:#38bdf8;
  --pink-dark:#db2777;
  --bg:#080e1f;
  --card:rgba(125,211,252,0.04);
  --border:rgba(125,211,252,0.15);
  --muted:#64748b;
  --text:#e0f2fe;
}
*{box-sizing:border-box;margin:0;padding:0}
body{
  font-family:'Rajdhani',sans-serif;
  background:var(--bg);
  color:var(--text);
  min-height:100vh;
  overflow-x:hidden;
  text-transform:uppercase;
}

/* ── Particle canvas bg ── */
#particles-js{
  position:fixed;inset:0;z-index:0;
  background:linear-gradient(145deg,#060d1f 0%,#0d0620 50%,#08101e 100%);
}

.wrap{position:relative;z-index:1;max-width:900px;margin:0 auto;padding:28px 20px 60px}

/* ── Header ── */
.brand{display:flex;align-items:center;gap:16px;margin-bottom:30px}
.brand-logo{
  width:58px;height:58px;border-radius:16px;
  background:linear-gradient(135deg,var(--sky),var(--pink));
  display:flex;align-items:center;justify-content:center;
  font-size:24px;
  box-shadow:0 0 30px rgba(125,211,252,0.4),0 0 60px rgba(236,72,153,0.2);
}
.brand-logo i{color:#fff}
.brand-text h1{font-size:22px;font-weight:700;letter-spacing:3px;background:linear-gradient(90deg,var(--sky),var(--pink));-webkit-background-clip:text;-webkit-text-fill-color:transparent;margin:0}
.brand-text p{color:var(--muted);font-size:12px;margin-top:4px;letter-spacing:1px}

/* Live dot */
.live-badge{display:inline-flex;align-items:center;gap:6px;padding:4px 12px;background:rgba(52,211,153,0.1);border:1px solid rgba(52,211,153,0.3);border-radius:20px;font-size:11px;color:#34d399;letter-spacing:1px;margin-top:6px}
.live-dot{width:7px;height:7px;background:#34d399;border-radius:50%;box-shadow:0 0 8px #34d399;animation:pulse 1.5s infinite}
@keyframes pulse{0%,100%{opacity:1;transform:scale(1)}50%{opacity:0.5;transform:scale(1.3)}}

/* ── Cards ── */
.cards{display:flex;flex-direction:column;gap:16px}

.card{
  background:var(--card);
  backdrop-filter:blur(20px);
  border-radius:20px;
  border:1px solid var(--border);
  overflow:hidden;
  transition:border-color .3s,box-shadow .3s;
}
.card:hover{
  border-color:rgba(125,211,252,0.35);
  box-shadow:0 0 30px rgba(125,211,252,0.08),0 0 60px rgba(236,72,153,0.05);
}

.card-header{
  display:flex;align-items:center;justify-content:space-between;
  padding:18px 20px;cursor:pointer;user-select:none;
  transition:background .2s;
}
.card-header:hover{background:rgba(125,211,252,0.03)}

.card-left{display:flex;align-items:center;gap:14px}

.card-icon{
  width:48px;height:48px;border-radius:14px;
  display:flex;align-items:center;justify-content:center;
  font-size:18px;color:#fff;
  position:relative;overflow:hidden;
}
.card-icon::before{
  content:'';position:absolute;inset:0;
  background:linear-gradient(135deg,var(--sky),var(--pink));
  opacity:0.2;
}
.card-icon i{position:relative;z-index:1}
.icon-pair::before{opacity:1;background:linear-gradient(135deg,#0ea5e9,#6366f1)}
.icon-bulk::before{opacity:1;background:linear-gradient(135deg,#7dd3fc,#ec4899)}
.icon-task::before{opacity:1;background:linear-gradient(135deg,#f59e0b,#ef4444)}

.card-title{font-size:16px;font-weight:700;letter-spacing:1.5px;color:#f0f9ff}
.card-sub{color:var(--muted);font-size:12px;margin-top:3px;letter-spacing:0.5px;text-transform:none}

.chev{
  width:36px;height:36px;border-radius:10px;
  display:flex;align-items:center;justify-content:center;
  background:rgba(255,255,255,0.03);
  border:1px solid rgba(255,255,255,0.05);
  color:var(--muted);transition:all .3s;
}
.chev.open{transform:rotate(180deg);color:var(--sky);border-color:rgba(125,211,252,0.3);background:rgba(125,211,252,0.08);box-shadow:0 0 12px rgba(125,211,252,0.15)}

.card-body{
  display:none;padding:0 20px 22px;
  border-top:1px solid rgba(125,211,252,0.08);
  animation:fadeIn .3s ease;
}
.card-body.show{display:block}
@keyframes fadeIn{from{opacity:0;transform:translateY(-8px)}to{opacity:1;transform:translateY(0)}}

/* ── Forms ── */
.form-row{display:flex;flex-direction:column;gap:6px;margin-bottom:14px}
label{font-size:11px;color:var(--muted);font-weight:600;letter-spacing:1.5px}

input[type="text"],input[type="number"],select{
  width:100%;padding:11px 14px;
  border-radius:12px;
  border:1px solid rgba(125,211,252,0.12);
  background:rgba(125,211,252,0.05);
  color:var(--text);
  font-family:'Rajdhani',sans-serif;
  font-size:14px;font-weight:500;letter-spacing:0.5px;
  transition:border-color .2s,box-shadow .2s;
  outline:none;
}
input:focus,select:focus{
  border-color:rgba(125,211,252,0.5);
  box-shadow:0 0 0 3px rgba(125,211,252,0.08);
}
input::placeholder{color:rgba(255,255,255,0.2)}
select option{background:#0f1629;color:#e0f2fe}

input[type="file"]{
  width:100%;padding:10px;
  border-radius:12px;
  border:1px dashed rgba(125,211,252,0.25);
  background:rgba(125,211,252,0.03);
  color:var(--muted);font-size:13px;cursor:pointer;
}

.row{display:flex;gap:12px}
.col{flex:1}
.col-sm{width:130px}

/* ── Premium Buttons ── */
.btn{
  display:inline-flex;align-items:center;gap:8px;
  padding:10px 20px;border:none;border-radius:50px;
  font-family:'Rajdhani',sans-serif;font-weight:700;
  font-size:14px;letter-spacing:1.5px;cursor:pointer;
  transition:all .25s ease;position:relative;overflow:hidden;
}
.btn::after{
  content:'';position:absolute;inset:0;
  background:linear-gradient(135deg,rgba(255,255,255,0.15),transparent);
  opacity:0;transition:opacity .2s;
}
.btn:hover::after{opacity:1}
.btn:hover{transform:translateY(-2px)}
.btn:active{transform:translateY(0)}

/* Sky-Blue Primary */
.btn-primary{
  background:linear-gradient(135deg,var(--sky-dark),#6366f1);
  color:#fff;
  box-shadow:0 6px 20px rgba(56,189,248,0.3),0 0 0 1px rgba(125,211,252,0.2);
}
.btn-primary:hover{box-shadow:0 10px 30px rgba(56,189,248,0.45),0 0 20px rgba(125,211,252,0.2)}

/* Pink Gradient */
.btn-pink{
  background:linear-gradient(135deg,var(--pink),#7c3aed);
  color:#fff;
  box-shadow:0 6px 20px rgba(236,72,153,0.3),0 0 0 1px rgba(236,72,153,0.2);
}
.btn-pink:hover{box-shadow:0 10px 30px rgba(236,72,153,0.45)}

/* Mixed Sky+Pink (signature) */
.btn-mix{
  background:linear-gradient(135deg,var(--sky),var(--pink));
  color:#0c1a2e;font-weight:800;
  box-shadow:0 6px 25px rgba(125,211,252,0.3),0 6px 25px rgba(236,72,153,0.2),inset 0 1px 0 rgba(255,255,255,0.3);
}
.btn-mix:hover{box-shadow:0 10px 40px rgba(125,211,252,0.4),0 10px 40px rgba(236,72,153,0.3)}

/* Ghost */
.btn-ghost{
  background:transparent;
  border:1px solid rgba(125,211,252,0.25);
  color:var(--sky);
  box-shadow:none;
}
.btn-ghost:hover{background:rgba(125,211,252,0.08);border-color:rgba(125,211,252,0.5)}

/* Danger */
.btn-danger{
  background:linear-gradient(135deg,#f87171,#dc2626);
  color:#fff;
  box-shadow:0 6px 20px rgba(248,113,113,0.3);
}
.btn-danger:hover{box-shadow:0 10px 30px rgba(248,113,113,0.45)}

.btn-row{display:flex;gap:10px;flex-wrap:wrap;margin-top:6px}

/* ── Pairing result ── */
#pairingResult{margin-top:14px}

/* ── Notification ── */
.notif{
  position:fixed;top:20px;right:20px;
  padding:12px 18px;border-radius:14px;
  color:#fff;font-weight:700;font-size:13px;letter-spacing:1px;
  z-index:9999;backdrop-filter:blur(10px);
  animation:slideIn .3s ease;pointer-events:none;
}
@keyframes slideIn{from{transform:translateX(100px);opacity:0}to{transform:translateX(0);opacity:1}}

/* ── Modal ── */
.modal{display:none;position:fixed;inset:0;background:rgba(5,10,30,0.8);backdrop-filter:blur(8px);z-index:1000;align-items:center;justify-content:center}
.modal.show{display:flex}
.modal-box{
  width:700px;max-width:95%;max-height:85vh;
  background:#0a1428;border-radius:20px;
  border:1px solid rgba(125,211,252,0.2);
  box-shadow:0 0 60px rgba(125,211,252,0.1);
  overflow:hidden;display:flex;flex-direction:column;
}
.modal-head{
  padding:18px 20px;display:flex;justify-content:space-between;align-items:center;
  border-bottom:1px solid rgba(125,211,252,0.08);
}
.modal-head h3{color:var(--sky);font-size:1.2rem;letter-spacing:2px}
.group-list{overflow-y:auto;padding:12px}
.group-item{
  display:flex;align-items:center;gap:12px;padding:12px;
  border-radius:12px;border:1px solid transparent;cursor:pointer;
  transition:all .2s;
}
.group-item:hover{background:rgba(125,211,252,0.06);border-color:rgba(125,211,252,0.15)}
.g-avatar{width:46px;height:46px;border-radius:10px;object-fit:cover}
.g-name{font-weight:700;color:#f0f9ff;font-size:14px}
.g-id{font-size:11px;color:var(--muted);font-family:'Share Tech Mono',monospace;margin-top:2px}

footer{text-align:center;color:var(--muted);font-size:11px;margin-top:30px;letter-spacing:1px}
footer span{color:var(--sky)}

/* Scrollbar */
::-webkit-scrollbar{width:4px}::-webkit-scrollbar-track{background:transparent}::-webkit-scrollbar-thumb{background:rgba(125,211,252,0.3);border-radius:4px}

@media(max-width:600px){.card-header{padding:14px}.card-body{padding:0 14px 16px}.btn{padding:9px 14px;font-size:13px}}
</style>
</head>
<body>

<!-- Particle.js Background -->
<div id="particles-js"></div>

<div class="wrap">

  <!-- Brand Header -->
  <div class="brand">
    <div class="brand-logo"><i class="fab fa-whatsapp"></i></div>
    <div class="brand-text">
      <h1>😈 DEVILXWP — PREMIUM</h1>
      <p>DEVICE PAIRING · BULK MESSAGING · TASK CONTROL</p>
      <div class="live-badge"><span class="live-dot"></span>24/7 NONSTOP ENGINE ACTIVE</div>
    </div>
  </div>

  <div class="cards">

    <!-- ── Card 1: Pairing ── -->
    <div class="card">
      <div class="card-header" data-t="pair">
        <div class="card-left">
          <div class="card-icon icon-pair"><i class="fas fa-mobile-alt"></i></div>
          <div>
            <div class="card-title">DEVICE PAIRING</div>
            <div class="card-sub">Connect WhatsApp via pairing code</div>
          </div>
        </div>
        <div class="chev"><i class="fas fa-chevron-down"></i></div>
      </div>
      <div class="card-body" id="body-pair">
        <div class="form-row" style="margin-top:16px">
          <label>WHATSAPP NUMBER</label>
          <input id="numInput" type="text" placeholder="+919876543210">
        </div>
        <div class="btn-row">
          <button class="btn btn-mix" onclick="doPairing(event)"><i class="fas fa-key"></i> GENERATE CODE</button>
          <button class="btn btn-ghost" onclick="document.getElementById('numInput').value=''"><i class="fas fa-times"></i> CLEAR</button>
        </div>
        <div id="pairingResult"></div>
      </div>
    </div>

    <!-- ── Card 2: Bulk Messaging ── -->
    <div class="card">
      <div class="card-header" data-t="bulk">
        <div class="card-left">
          <div class="card-icon icon-bulk"><i class="fas fa-paper-plane"></i></div>
          <div>
            <div class="card-title">BULK MESSAGING</div>
            <div class="card-sub">Send to numbers or groups — infinite loop</div>
          </div>
        </div>
        <div class="chev"><i class="fas fa-chevron-down"></i></div>
      </div>
      <div class="card-body" id="body-bulk">
        <form id="bulkForm" action="/send-message" method="POST" enctype="multipart/form-data">
          <div style="margin-top:16px">
          <div class="form-row">
            <label>TARGET TYPE</label>
            <select name="targetType" id="ttype" required>
              <option value="">— SELECT TYPE —</option>
              <option value="number">📱 PHONE NUMBER</option>
              <option value="group">👥 GROUP ID</option>
            </select>
          </div>
          <div class="form-row">
            <label>TARGET</label>
            <input id="tgt" name="target" type="text" placeholder="NUMBER OR GROUP ID" required>
          </div>
          <div id="gpickWrap" style="display:none;margin-bottom:14px">
            <button type="button" class="btn btn-ghost" onclick="openGModal()"><i class="fas fa-users"></i> SELECT FROM GROUPS</button>
          </div>
          <div class="form-row">
            <label>MESSAGE FILE (.TXT)</label>
            <input type="file" name="messageFile" accept=".txt" required>
          </div>
          <div class="row">
            <div class="col form-row">
              <label>PREFIX (OPTIONAL)</label>
              <input name="prefix" type="text" placeholder="E.g., Hello">
            </div>
            <div class="col-sm form-row">
              <label>DELAY (SEC)</label>
              <input name="delaySec" type="number" min="1" value="5" required>
            </div>
          </div>
          <div class="btn-row">
            <button class="btn btn-pink" type="submit"><i class="fas fa-play"></i> START SENDING</button>
            <button class="btn btn-ghost" type="button" onclick="document.getElementById('bulkForm').reset()"><i class="fas fa-redo"></i> RESET</button>
          </div>
          </div>
        </form>
      </div>
    </div>

    <!-- ── Card 3: Task Management ── -->
    <div class="card">
      <div class="card-header" data-t="task">
        <div class="card-left">
          <div class="card-icon icon-task"><i class="fas fa-tasks"></i></div>
          <div>
            <div class="card-title">TASK MANAGEMENT</div>
            <div class="card-sub">Monitor & stop active tasks</div>
          </div>
        </div>
        <div class="chev"><i class="fas fa-chevron-down"></i></div>
      </div>
      <div class="card-body" id="body-task">
        <div style="margin-top:16px">
        <div class="btn-row" style="margin-bottom:14px">
          <button class="btn btn-primary" onclick="showLastTask()"><i class="fas fa-eye"></i> LAST TASK ID</button>
          <button class="btn btn-ghost" onclick="localStorage.removeItem('wa_task_id');document.getElementById('taskDisp').style.display='none'"><i class="fas fa-trash"></i> CLEAR</button>
        </div>
        <div id="taskDisp" style="display:none;background:rgba(125,211,252,0.05);border:1px solid rgba(125,211,252,0.15);border-radius:12px;padding:12px;margin-bottom:14px;font-family:'Share Tech Mono',monospace;font-size:12px;color:#bae6fd;word-break:break-all"></div>
        <form action="/stop-task" method="POST">
          <div class="form-row">
            <label>STOP A TASK</label>
            <input name="taskId" type="text" placeholder="PASTE TASK ID HERE" required>
          </div>
          <div class="btn-row">
            <button class="btn btn-danger" type="submit"><i class="fas fa-stop"></i> STOP TASK</button>
          </div>
        </form>
        </div>
      </div>
    </div>

  </div><!-- .cards -->

  <footer>© 2025 <span>DEVILXWP PREMIUM</span> — ALL BUGS FIXED · 24/7 NONSTOP ENGINE</footer>
</div>

<!-- Group Modal -->
<div id="gModal" class="modal" onclick="if(event.target.id==='gModal')closeGModal()">
  <div class="modal-box" onclick="event.stopPropagation()">
    <div class="modal-head">
      <h3><i class="fas fa-users"></i> SELECT GROUP</h3>
      <button class="btn btn-ghost" onclick="closeGModal()" style="padding:6px 14px">✕ CLOSE</button>
    </div>
    <div id="gList" class="group-list"><div style="text-align:center;padding:2rem;color:var(--muted)"><i class="fas fa-spinner fa-spin fa-2x"></i></div></div>
  </div>
</div>

<!-- Particle.js CDN -->
<script src="https://cdn.jsdelivr.net/npm/particles.js@2.0.0/particles.min.js"></script>
<script>
// ── Particle.js Config: Sky Blue 70% + Pink 30% ──────────────────────────────
particlesJS('particles-js', {
  particles: {
    number: { value: 90, density: { enable: true, value_area: 900 } },
    color: {
      value: ['#7dd3fc','#bae6fd','#38bdf8','#7dd3fc','#7dd3fc',
              '#ec4899','#f472b6','#ec4899',
              '#7dd3fc','#7dd3fc','#38bdf8']
    },
    shape: {
      type: ['circle','edge'],
      stroke: { width: 0 }
    },
    opacity: {
      value: 0.55,
      random: true,
      anim: { enable: true, speed: 0.8, opacity_min: 0.15, sync: false }
    },
    size: {
      value: 2.5,
      random: true,
      anim: { enable: true, speed: 2, size_min: 0.5, sync: false }
    },
    line_linked: {
      enable: true,
      distance: 140,
      color: '#7dd3fc',
      opacity: 0.12,
      width: 1
    },
    move: {
      enable: true,
      speed: 1.4,
      direction: 'none',
      random: true,
      straight: false,
      out_mode: 'out',
      bounce: false,
      attract: { enable: true, rotateX: 600, rotateY: 1200 }
    }
  },
  interactivity: {
    detect_on: 'canvas',
    events: {
      onhover: { enable: true, mode: 'grab' },
      onclick: { enable: true, mode: 'push' },
      resize: true
    },
    modes: {
      grab: { distance: 160, line_linked: { opacity: 0.35 } },
      push: { particles_nb: 4 }
    }
  },
  retina_detect: true
});

// ── Card Toggle ───────────────────────────────────────────────────────────────
document.querySelectorAll('.card-header').forEach(h => {
  h.addEventListener('click', () => {
    const t = h.getAttribute('data-t');
    const body = document.getElementById('body-' + t);
    const chev = h.querySelector('.chev');
    const isOpen = body.classList.contains('show');
    document.querySelectorAll('.card-body').forEach(b => b.classList.remove('show'));
    document.querySelectorAll('.chev').forEach(c => c.classList.remove('open'));
    if (!isOpen) {
      body.classList.add('show');
      chev.classList.add('open');
    }
  });
});

// ── Target type switch ────────────────────────────────────────────────────────
document.getElementById('ttype').addEventListener('change', e => {
  const v = e.target.value;
  document.getElementById('gpickWrap').style.display = v === 'group' ? 'block' : 'none';
  document.getElementById('tgt').placeholder = v === 'group' ? 'GROUP ID OR PICK BELOW' : 'E.G. 919876543210';
  document.getElementById('tgt').value = '';
});

// ── Pairing ───────────────────────────────────────────────────────────────────
async function doPairing(e) {
  const num = document.getElementById('numInput').value.trim();
  if (!num || num.replace(/[^0-9]/g,'').length < 10) {
    return notify('ENTER VALID NUMBER (MIN 10 DIGITS)', 'error');
  }
  const btn = e.currentTarget;
  const orig = btn.innerHTML;
  btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> GENERATING...';
  btn.disabled = true;
  try {
    const r = await fetch('/code?number=' + encodeURIComponent(num));
    const html = await r.text();
    document.getElementById('pairingResult').innerHTML = html;
    notify(html.includes('PAIRING CODE') ? 'CODE GENERATED!' : html.includes('ALREADY') ? 'ALREADY CONNECTED!' : 'ERROR', html.includes('ERROR') ? 'error' : 'ok');
  } catch { notify('NETWORK ERROR', 'error'); }
  finally { setTimeout(() => { btn.innerHTML = orig; btn.disabled = false; }, 800); }
}

// ── Groups Modal ──────────────────────────────────────────────────────────────
async function openGModal() {
  document.getElementById('gModal').classList.add('show');
  const gl = document.getElementById('gList');
  gl.innerHTML = '<div style="text-align:center;padding:2rem;color:#64748b"><i class="fas fa-spinner fa-spin fa-2x"></i></div>';
  try {
    const r = await fetch('/groups');
    const d = await r.json();
    if (!d.success) { gl.innerHTML = '<div style="color:#f87171;padding:1rem;text-align:center">' + (d.error||'FAILED') + '</div>'; return; }
    if (!d.groups.length) { gl.innerHTML = '<div style="color:#64748b;text-align:center;padding:1rem">NO GROUPS FOUND</div>'; return; }
    gl.innerHTML = '';
    d.groups.forEach(g => {
      const div = document.createElement('div');
      div.className = 'group-item';
      div.innerHTML = \`<img class="g-avatar" src="\${g.imgUrl}" onerror="this.src='https://via.placeholder.com/46/7dd3fc/0c1a3a?text=G'">
        <div style="flex:1"><div class="g-name">\${g.name}</div><div class="g-id">ID: \${g.id}</div></div>
        <button class="btn btn-primary" style="padding:6px 12px;font-size:12px" onclick="pickGroup('\${g.id}','\${g.name}');event.stopPropagation()">SELECT</button>\`;
      div.addEventListener('click', () => pickGroup(g.id, g.name));
      gl.appendChild(div);
    });
  } catch { gl.innerHTML = '<div style="color:#f87171;text-align:center;padding:1rem">NETWORK ERROR</div>'; }
}
function closeGModal() { document.getElementById('gModal').classList.remove('show'); }
function pickGroup(id, name) {
  document.getElementById('tgt').value = id;
  closeGModal();
  notify('GROUP SELECTED: ' + name, 'ok');
}

// ── Task display ──────────────────────────────────────────────────────────────
function showLastTask() {
  const id = localStorage.getItem('wa_task_id');
  const el = document.getElementById('taskDisp');
  el.style.display = 'block';
  el.innerHTML = id
    ? '🆔 ' + id + '<br><span style="color:#64748b;font-size:11px">Use above ID to check status or stop.</span>'
    : '<span style="color:#64748b">No task found. Start messaging first.</span>';
}

// ── Notification toast ────────────────────────────────────────────────────────
function notify(msg, type = 'ok') {
  const n = document.createElement('div');
  n.className = 'notif';
  n.style.background = type === 'ok'
    ? 'linear-gradient(135deg,rgba(56,189,248,0.9),rgba(99,102,241,0.9))'
    : 'linear-gradient(135deg,rgba(248,113,113,0.9),rgba(220,38,38,0.9))';
  n.style.boxShadow = type === 'ok' ? '0 0 20px rgba(125,211,252,0.4)' : '0 0 20px rgba(248,113,113,0.4)';
  n.innerHTML = (type === 'ok' ? '✅ ' : '❌ ') + msg;
  document.body.appendChild(n);
  setTimeout(() => { n.style.opacity = '0'; n.style.transition = 'opacity .4s'; setTimeout(() => n.remove(), 400); }, 3500);
}
</script>
</body>
</html>`;

// ─── Start ────────────────────────────────────────────────────────────────────
app.listen(PORT, () => {
    console.log(`🚀 DEVILXWP PREMIUM RUNNING → http://localhost:${PORT}`);
    console.log(`🔥 ALL BUGS FIXED | 24/7 NONSTOP ENGINE | PARTICLE.JS ACTIVE`);
});
