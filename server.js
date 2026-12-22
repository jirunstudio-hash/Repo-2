import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { WebSocketServer, WebSocket } from 'ws';
import * as ttlc from 'tiktok-live-connector';

const PORT = Number(process.env.PORT || 8081);
const EULER_API_KEY = String(process.env.EULER_API_KEY || '').trim();
const ADMIN_RESET_KEY = String(process.env.ADMIN_RESET_KEY || '').trim();
const UPLOAD_DIR = path.resolve(process.cwd(), 'uploads');
const DEVICE_LOCKS_FILE = path.join(UPLOAD_DIR, 'device-locks.json');
const MAX_UPLOAD_BYTES = 100 * 1024 * 1024;
const STREAM_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

if (!fs.existsSync(UPLOAD_DIR)) {
  fs.mkdirSync(UPLOAD_DIR, { recursive: true });
}

const TikTokConn = ttlc.TikTokLiveConnection || ttlc.WebcastPushConnection;
const GIFT_EVENT = ttlc.WebcastEvent?.GIFT || 'gift';
const CHAT_EVENT = ttlc.WebcastEvent?.CHAT || 'chat';
const ROOM_USER_EVENT = ttlc.WebcastEvent?.ROOM_USER || 'roomUser';
const STREAM_END_EVENT = ttlc.WebcastEvent?.STREAM_END || 'streamEnd';
const DISCONNECT_EVENT = ttlc.ControlEvent?.DISCONNECTED || 'disconnected';
const ERROR_EVENT = ttlc.ControlEvent?.ERROR || 'error';

if (EULER_API_KEY && ttlc.SignConfig) {
  ttlc.SignConfig.apiKey = EULER_API_KEY;
}

const rooms = new Map();
const memberLocations = new Map();
const userToDevice = new Map();
const deviceToUser = new Map();
const recentlyResetUsers = new Map();
let adminPushTimer = null;

function loadDeviceLocks() {
  try {
    if (!fs.existsSync(DEVICE_LOCKS_FILE)) return;
    const raw = JSON.parse(fs.readFileSync(DEVICE_LOCKS_FILE, 'utf8'));
    if (Array.isArray(raw?.locks)) {
      for (const item of raw.locks) {
        if (item?.username && item?.deviceId) {
          userToDevice.set(item.username, item);
          deviceToUser.set(item.deviceId, item.username);
        }
      }
    }
  } catch (err) {
    console.warn('Gagal memuat device-locks.json:', err?.message || err);
  }
}

async function saveDeviceLocks() {
  try {
    const locks = Array.from(userToDevice.values());
    await fs.promises.writeFile(DEVICE_LOCKS_FILE, JSON.stringify({ locks }, null, 2));
  } catch (err) {
    console.warn('Gagal menyimpan device-locks.json:', err?.message || err);
  }
}

loadDeviceLocks();

function normUser(raw) {
  return String(raw || '').trim().toLowerCase().slice(0, 64);
}

function normDeviceId(raw) {
  const s = String(raw || '').trim().slice(0, 128);
  return /^[a-zA-Z0-9_-]{6,128}$/.test(s) ? s : '';
}

function isUserRecentlyReset(username) {
  const ts = recentlyResetUsers.get(username);
  if (!ts) return false;
  if (Date.now() - ts > 15 * 60 * 1000) {
    recentlyResetUsers.delete(username);
    return false;
  }
  return true;
}

function claimDeviceLock(payload) {
  const username = normUser(payload?.username);
  const deviceId = normDeviceId(payload?.deviceId);
  const roomId = sanitizeRoomId(payload?.roomId || username);
  const device = payload?.device && typeof payload.device === 'object' ? payload.device : {};

  if (!username || !deviceId) {
    return { ok: false, status: 400, error: 'Username dan ID perangkat wajib diisi.' };
  }

  const existingByUser = userToDevice.get(username);
  if (existingByUser && existingByUser.deviceId !== deviceId) {
    const boundModel = existingByUser.device?.model || 'perangkat lain';
    return {
      ok: false,
      status: 403,
      error: `Akun "${username}" sudah terkunci di ${boundModel}. 1 akun hanya bisa dipakai di 1 HP.`
    };
  }

  const existingByDevice = deviceToUser.get(deviceId);
  if (existingByDevice && existingByDevice !== username) {
    return {
      ok: false,
      status: 403,
      error: `HP ini sudah terkunci untuk akun "${existingByDevice}". 1 HP hanya boleh 1 akun.`
    };
  }

  recentlyResetUsers.delete(username);

  const now = Date.now();
  const record = {
    username,
    roomId,
    deviceId,
    device: {
      model: String(device.model || 'Tidak diketahui').slice(0, 80),
      os: String(device.os || '').slice(0, 60),
      screen: String(device.screen || '').slice(0, 30),
      userAgent: String(device.userAgent || '').slice(0, 260)
    },
    boundAt: existingByUser?.boundAt || now,
    lastSeenAt: now
  };

  userToDevice.set(username, record);
  deviceToUser.set(deviceId, username);
  saveDeviceLocks();

  const prevLoc = memberLocations.get(roomId) || {};
  memberLocations.set(roomId, {
    ...prevLoc,
    roomId,
    username,
    deviceId,
    device: record.device,
    updatedAt: now
  });

  broadcastAdminRooms(true);
  return { ok: true, status: 200, lock: record };
}

function verifyDeviceLock(usernameRaw, deviceIdRaw, fallbackPayload = null) {
  const username = normUser(usernameRaw);
  const deviceId = normDeviceId(deviceIdRaw);
  if (!username || !deviceId) return { ok: false, reason: 'Identitas perangkat tidak valid' };

  if (isUserRecentlyReset(username)) {
    return { ok: false, reason: 'Kunci perangkat sudah direset admin' };
  }

  const existingByUser = userToDevice.get(username);
  if (existingByUser) {
    if (existingByUser.deviceId !== deviceId) {
      return { ok: false, reason: 'Akun terkunci di perangkat lain' };
    }
    const existingByDevice = deviceToUser.get(deviceId);
    if (existingByDevice && existingByDevice !== username) {
      return { ok: false, reason: 'Perangkat terkunci ke akun lain' };
    }
    existingByUser.lastSeenAt = Date.now();
    return { ok: true };
  }

  const existingByDevice = deviceToUser.get(deviceId);
  if (existingByDevice && existingByDevice !== username) {
    return { ok: false, reason: 'Perangkat terkunci ke akun lain' };
  }

  // Jika belum terdaftar (misalnya member login via QRIS atau setelah server restart), klaim otomatis
  const claimed = claimDeviceLock({
    username,
    deviceId,
    roomId: fallbackPayload?.roomId || username,
    device: fallbackPayload?.device || {}
  });
  return claimed.ok ? { ok: true } : { ok: false, reason: claimed.error || 'Gagal verifikasi perangkat' };
}

function resetDeviceLock({ username, deviceId }) {
  const u = normUser(username);
  const d = normDeviceId(deviceId);
  let targetRoomId = '';
  let resetUsername = u;

  if (u && userToDevice.has(u)) {
    const rec = userToDevice.get(u);
    targetRoomId = rec.roomId;
    deviceToUser.delete(rec.deviceId);
    userToDevice.delete(u);
  } else if (d && deviceToUser.has(d)) {
    const owner = deviceToUser.get(d);
    resetUsername = owner;
    const rec = userToDevice.get(owner);
    if (rec) targetRoomId = rec.roomId;
    userToDevice.delete(owner);
    deviceToUser.delete(d);
  } else {
    return false;
  }

  if (resetUsername) {
    recentlyResetUsers.set(resetUsername, Date.now());
  }

  saveDeviceLocks();
  if (targetRoomId) {
    broadcastToRoom(targetRoomId, { type: 'DEVICE_REVOKED', reason: 'Kunci perangkat direset admin' });
  }
  broadcastAdminRooms(true);
  return true;
}

function sanitizeRoomId(raw) {
  let decoded = '';
  try {
    decoded = decodeURIComponent(String(raw || ''));
  } catch {
    decoded = String(raw || '');
  }
  const r = decoded.trim();
  if (!/^[a-zA-Z0-9_-]{1,64}$/.test(r)) return 'default';
  return r;
}

function sanitizeMediaKey(raw) {
  let decoded = '';
  try {
    decoded = decodeURIComponent(String(raw || ''));
  } catch {
    decoded = String(raw || '');
  }
  const key = decoded.trim();
  if (!/^[a-zA-Z0-9_-]{1,80}$/.test(key)) return '';
  return key;
}

async function detectMimeFromFile(filePath, key) {
  try {
    const fh = await fs.promises.open(filePath, 'r');
    try {
      const buf = Buffer.alloc(16);
      const { bytesRead } = await fh.read(buf, 0, 16, 0);
      if (bytesRead >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return 'image/jpeg';
      if (bytesRead >= 8 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) return 'image/png';
      if (bytesRead >= 6 && (buf.slice(0, 6).toString('ascii') === 'GIF87a' || buf.slice(0, 6).toString('ascii') === 'GIF89a')) return 'image/gif';
      if (bytesRead >= 12 && buf.slice(0, 4).toString('ascii') === 'RIFF' && buf.slice(8, 12).toString('ascii') === 'WEBP') return 'image/webp';
      if (bytesRead >= 4 && buf[0] === 0x1a && buf[1] === 0x45 && buf[2] === 0xdf && buf[3] === 0xa3) return 'video/webm';
      if (bytesRead >= 12 && buf.slice(4, 8).toString('ascii') === 'ftyp') {
        const brand = buf.slice(8, 12).toString('ascii');
        return brand === 'qt  ' ? 'video/quicktime' : 'video/mp4';
      }
    } finally {
      await fh.close();
    }
  } catch {}

  if (key.startsWith('admin_qris') || key.startsWith('proof_') || key === 'host_image' || key === 'host_photo') {
    return 'image/jpeg';
  }
  if (key.startsWith('gift_') || key.startsWith('video_') || key === 'host_loop_video') {
    return 'video/mp4';
  }
  return 'application/octet-stream';
}

function hydrateRoomMediaFromDisk(room) {
  try {
    const roomDir = path.join(UPLOAD_DIR, room.id);
    if (!fs.existsSync(roomDir)) return;
    const files = fs.readdirSync(roomDir);
    for (const fname of files) {
      const key = sanitizeMediaKey(fname);
      if (!key || room.studioState.media[key]) continue;
      const fp = path.join(roomDir, fname);
      const st = fs.statSync(fp);
      if (!st.isFile()) continue;
      let fallbackMime = 'application/octet-stream';
      if (key.startsWith('gift_') || key.startsWith('video_') || key === 'host_loop_video') fallbackMime = 'video/mp4';
      else if (key.startsWith('admin_qris') || key.startsWith('proof_') || key === 'host_image' || key === 'host_photo') fallbackMime = 'image/jpeg';
      room.studioState.media[key] = {
        key,
        room: room.id,
        mime: fallbackMime,
        size: st.size,
        updatedAt: Math.floor(st.mtimeMs || Date.now())
      };
    }
  } catch {}
}

function createInitialStudioState() {
  return {
    komalMode: 'mode1',
    hostName: 'Host',
    hostBottomName: 'Enigma INVKER',
    hostVideo: { active: false, src: '' },
    hostImage: { active: false, src: '' },
    hostPhoto: { active: false, src: '' },
    slots: {},
    slotOrder: [],
    media: {},
    customGifts: [],
    giftNames: {},
    autoGiftRule: {
      enabled: false,
      rules: [{ minCoins: 1, maxCoins: 10, rewardId: 'catalog_109' }]
    }
  };
}

function getRoom(rawRoomId) {
  const id = sanitizeRoomId(rawRoomId);
  let room = rooms.get(id);
  if (!room) {
    room = {
      id,
      studioState: createInitialStudioState(),
      liveStatus: {
        connected: false,
        connecting: false,
        username: '',
        displayName: '',
        avatar: '',
        viewerCount: 0,
        hlsUrl: '',
        flvUrl: '',
        error: ''
      },
      activeTikTokConn: null,
      tikTokConnGen: 0,
      streakTracker: new Map()
    };
    hydrateRoomMediaFromDisk(room);
    rooms.set(id, room);
  }
  return room;
}

function saveMemberTelemetry(data) {
  if (!data || typeof data !== 'object') return null;
  const username = normUser(data.username);
  const roomId = sanitizeRoomId(data.roomId || data.room || username);
  if (!username && roomId === 'default') return null;

  const prev = memberLocations.get(roomId) || {};
  const updated = {
    ...prev,
    roomId,
    username: username || prev.username || roomId,
    deviceId: normDeviceId(data.deviceId) || prev.deviceId || '',
    device: (data.device && typeof data.device === 'object') ? data.device : prev.device,
    online: true,
    updatedAt: Date.now()
  };
  memberLocations.set(roomId, updated);
  return updated;
}

function buildLocationsMap() {
  const out = {};
  for (const [roomId, loc] of memberLocations.entries()) {
    out[roomId] = loc;
  }
  return out;
}

function buildDeviceLocksMap() {
  const out = {};
  for (const [username, rec] of userToDevice.entries()) {
    out[username] = rec;
  }
  return out;
}

function setCorsHeaders(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Range, Authorization, X-Admin-Key');
  res.setHeader('Cross-Origin-Resource-Policy', 'cross-origin');
}

function sendJson(res, status, data) {
  setCorsHeaders(res);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(data));
}

function readJsonBody(req, maxBytes = 5 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    let settled = false;
    const done = (err, val) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(val);
    };
    req.on('data', chunk => {
      if (settled) return;
      total += chunk.length;
      if (total > maxBytes) {
        done(new Error('Payload terlalu besar'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (settled) return;
      try {
        const text = Buffer.concat(chunks).toString('utf8') || '{}';
        done(null, JSON.parse(text));
      } catch {
        done(new Error('JSON tidak valid'));
      }
    });
    req.on('aborted', () => done(new Error('Koneksi dibatalkan')));
    req.on('close', () => {
      if (!req.complete) done(new Error('Koneksi terputus'));
    });
    req.on('error', err => done(err));
  });
}

function readRawBody(req, maxBytes = MAX_UPLOAD_BYTES) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    let settled = false;
    const done = (err, val) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(val);
    };
    req.on('data', chunk => {
      if (settled) return;
      total += chunk.length;
      if (total > maxBytes) {
        done(new Error('Ukuran file melebihi batas 100MB'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => done(null, Buffer.concat(chunks)));
    req.on('aborted', () => done(new Error('Upload dibatalkan')));
    req.on('close', () => {
      if (!req.complete) done(new Error('Koneksi upload terputus'));
    });
    req.on('error', err => done(err));
  });
}

function extractStreamUrls(info) {
  const su = info?.stream_url || info?.data?.stream_url || {};
  let hlsUrl = String(su.hls_pull_url || '').trim();
  const flvMap = su.flv_pull_url || {};
  let flvUrl = String(
    flvMap.SD1 || flvMap.SD2 || flvMap.HD1 || flvMap.FULL_HD1 || su.rtmp_pull_url || ''
  ).trim();

  if (!hlsUrl && su.hls_pull_url_map && typeof su.hls_pull_url_map === 'object') {
    hlsUrl = String(
      su.hls_pull_url_map.SD1 || su.hls_pull_url_map.HD1 || Object.values(su.hls_pull_url_map)[0] || ''
    ).trim();
  }

  try {
    const rawSdk = su?.live_core_sdk_data?.pull_data?.stream_data;
    if (typeof rawSdk === 'string' && rawSdk.trim()) {
      const parsed = JSON.parse(rawSdk);
      const d = parsed?.data || {};
      const pick = d.sd?.main || d.ld?.main || d.hd?.main || d.origin?.main || {};
      if (!hlsUrl && pick.hls) hlsUrl = String(pick.hls).trim();
      if (!flvUrl && pick.flv) flvUrl = String(pick.flv).trim();
    }
  } catch {}

  return { hlsUrl, flvUrl };
}

function isAllowedStreamUrl(targetUrl, room) {
  try {
    const u = new URL(targetUrl);
    if (u.protocol !== 'https:' && u.protocol !== 'http:') return false;
    const h = u.hostname.toLowerCase();
    for (const known of [room?.liveStatus?.hlsUrl, room?.liveStatus?.flvUrl]) {
      if (!known) continue;
      try {
        if (new URL(known).hostname.toLowerCase() === h) return true;
      } catch {}
    }
    return /(?:^|\.)(tiktokcdn|tiktokcdn-us|tiktokcdn-eu|tiktokcdn-in|tiktokv|tiktok|byteoversea|ibytedtos|ibyteimg|muscdn|ttlivecdn|bytefcdn|akamaized)\.(com|net)$/i.test(h);
  } catch {
    return false;
  }
}

function rewriteHlsPlaylist(text, baseUrl, roomId) {
  return String(text || '').split(/\r?\n/).map(line => {
    const trimmed = line.trim();
    if (!trimmed) return line;
    if (trimmed.startsWith('#')) {
      return line.replace(/URI="([^"]+)"/g, (_, uri) => {
        try {
          const abs = new URL(uri, baseUrl).href;
          return `URI="/api/hls-proxy?room=${encodeURIComponent(roomId)}&url=${encodeURIComponent(abs)}"`;
        } catch {
          return `URI="${uri}"`;
        }
      });
    }
    try {
      const abs = new URL(trimmed, baseUrl).href;
      return `/api/hls-proxy?room=${encodeURIComponent(roomId)}&url=${encodeURIComponent(abs)}`;
    } catch {
      return line;
    }
  }).join('\n');
}

async function proxyStreamRequest(req, res, targetUrl, room, isManifest = false) {
  if (!targetUrl || !isAllowedStreamUrl(targetUrl, room)) {
    sendJson(res, 404, { ok: false, error: 'Stream tidak tersedia atau tidak valid' });
    return;
  }

  const ac = new AbortController();
  req.on('close', () => ac.abort());

  try {
    const upstream = await fetch(targetUrl, {
      headers: {
        'User-Agent': STREAM_UA,
        'Referer': 'https://www.tiktok.com/'
      },
      redirect: 'follow',
      signal: ac.signal
    });

    if (!upstream.ok || !upstream.body) {
      res.writeHead(upstream.status || 502);
      res.end('Upstream stream error');
      return;
    }

    const finalUrl = upstream.url || targetUrl;
    const contentType = String(upstream.headers.get('content-type') || 'application/octet-stream');
    const looksLikeM3u8 = isManifest || /\.m3u8(\?|$)/i.test(finalUrl) || /mpegurl/i.test(contentType);

    if (looksLikeM3u8) {
      const text = await upstream.text();
      const rewritten = rewriteHlsPlaylist(text, finalUrl, room.id);
      setCorsHeaders(res);
      res.writeHead(200, {
        'Content-Type': 'application/vnd.apple.mpegurl; charset=utf-8',
        'Cache-Control': 'no-store',
        'X-Accel-Buffering': 'no'
      });
      res.end(rewritten);
      return;
    }

    setCorsHeaders(res);
    res.writeHead(200, {
      'Content-Type': contentType,
      'Cache-Control': 'no-store',
      'X-Accel-Buffering': 'no'
    });
    if (typeof res.flushHeaders === 'function') res.flushHeaders();
    const nodeStream = Readable.fromWeb(upstream.body);
    nodeStream.on('error', () => {
      if (!res.writableEnded) res.end();
    });
    nodeStream.pipe(res);
  } catch (err) {
    if (err?.name === 'AbortError') return;
    if (!res.headersSent) {
      res.writeHead(502);
      res.end('Stream proxy gagal');
    }
  }
}

function buildRoomsStatusMap() {
  const statusMap = {};
  for (const [id, room] of rooms.entries()) {
    if (room.liveStatus.connected || room.liveStatus.connecting) {
      statusMap[id] = {
        isLive: Boolean(room.liveStatus.connected),
        connecting: Boolean(room.liveStatus.connecting),
        displayName: room.liveStatus.displayName || room.liveStatus.username || '',
        handle: room.liveStatus.username ? '@' + room.liveStatus.username : '',
        avatar: room.liveStatus.avatar || '',
        viewerCount: Number(room.liveStatus.viewerCount || 0),
        hasHls: Boolean(room.liveStatus.hlsUrl),
        hasFlv: Boolean(room.liveStatus.flvUrl)
      };
    }
  }
  return statusMap;
}

const server = http.createServer(async (req, res) => {
  setCorsHeaders(res);

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  let pathname = '/';
  let parsedUrl = null;
  let queryRoom = '';
  try {
    parsedUrl = new URL(req.url || '/', 'http://localhost');
    pathname = parsedUrl.pathname;
    queryRoom = parsedUrl.searchParams.get('room') || '';
  } catch {
    pathname = '/';
  }

  if (req.method === 'GET' && (pathname === '/' || pathname === '/health')) {
    const room = getRoom(queryRoom);
    sendJson(res, 200, {
      ok: true,
      service: 'jirun-komal-live-backend',
      hasApiKey: Boolean(EULER_API_KEY),
      activeRooms: rooms.size,
      trackedLocations: memberLocations.size,
      lockedDevices: userToDevice.size,
      room: room.id,
      connected: room.liveStatus.connected,
      connecting: room.liveStatus.connecting,
      username: room.liveStatus.username,
      viewerCount: room.liveStatus.viewerCount
    });
    return;
  }

  if (req.method === 'GET' && pathname === '/api/rooms-status') {
    sendJson(res, 200, {
      ok: true,
      rooms: buildRoomsStatusMap(),
      locations: buildLocationsMap(),
      deviceLocks: buildDeviceLocksMap()
    });
    return;
  }

  if (req.method === 'POST' && pathname === '/api/device-claim') {
    try {
      const payload = await readJsonBody(req, 64 * 1024);
      const result = claimDeviceLock(payload);
      sendJson(res, result.status, result);
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err.message });
    }
    return;
  }

  if (req.method === 'POST' && pathname === '/api/device-verify') {
    try {
      const payload = await readJsonBody(req, 32 * 1024);
      const v = verifyDeviceLock(payload?.username, payload?.deviceId, payload);
      sendJson(res, v.ok ? 200 : 403, v);
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err.message });
    }
    return;
  }

  if (req.method === 'POST' && pathname === '/api/device-reset') {
    try {
      const payload = await readJsonBody(req, 32 * 1024);
      if (ADMIN_RESET_KEY) {
        const key = String(req.headers['x-admin-key'] || payload?.adminKey || '');
        if (key !== ADMIN_RESET_KEY) {
          sendJson(res, 403, { ok: false, error: 'Admin key salah' });
          return;
        }
      }
      const ok = resetDeviceLock(payload || {});
      sendJson(res, ok ? 200 : 404, { ok, error: ok ? undefined : 'Data kunci tidak ditemukan' });
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err.message });
    }
    return;
  }

  if (req.method === 'POST' && pathname === '/api/payment-notify') {
    try {
      const payload = await readJsonBody(req, 32 * 1024);
      const devId = String(payload?.deviceId || '').trim();
      const msg = {
        type: 'PAYMENT_UPDATE',
        event: String(payload?.event || 'status_changed'),
        deviceId: devId,
        status: String(payload?.status || ''),
        expiresAt: payload?.expiresAt || null,
        roomId: payload?.roomId || null,
        username: payload?.username || null,
        amount: payload?.amount || null,
        durationHours: payload?.durationHours || null,
        ts: Date.now()
      };
      if (devId) {
        const cleanDev = devId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 48);
        broadcastToRoom('pay_' + cleanDev, msg);
      }
      broadcastToAdmins(msg);
      sendJson(res, 200, { ok: true });
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err.message });
    }
    return;
  }

  if (req.method === 'POST' && pathname === '/api/gifts-notify') {
    try {
      const payload = await readJsonBody(req, 16 * 1024);
      const msg = JSON.stringify({
        type: 'GIFTS_UPDATED',
        updatedAt: payload?.updatedAt || new Date().toISOString(),
        ts: Date.now()
      });
      for (const client of wss.clients) {
        if (client.readyState === WebSocket.OPEN) {
          try { client.send(msg); } catch {}
        }
      }
      sendJson(res, 200, { ok: true });
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err.message });
    }
    return;
  }

  if (req.method === 'POST' && pathname === '/api/member-location') {
    sendJson(res, 410, { ok: false, error: 'Fitur lokasi GPS telah dinonaktifkan' });
    return;
  }

  if (req.method === 'GET' && pathname === '/api/live-hls') {
    const room = getRoom(queryRoom);
    await proxyStreamRequest(req, res, room.liveStatus.hlsUrl, room, true);
    return;
  }

  if (req.method === 'GET' && pathname === '/api/hls-proxy') {
    const room = getRoom(queryRoom);
    const targetUrl = parsedUrl?.searchParams.get('url') || '';
    await proxyStreamRequest(req, res, targetUrl, room, false);
    return;
  }

  if (req.method === 'GET' && pathname === '/api/live-flv') {
    const room = getRoom(queryRoom);
    await proxyStreamRequest(req, res, room.liveStatus.flvUrl, room, false);
    return;
  }

  if (req.method === 'POST' && pathname === '/api/studio-action') {
    try {
      const payload = await readJsonBody(req);
      const roomId = sanitizeRoomId(queryRoom || payload.room || payload.roomId);
      await handleStudioAction(roomId, payload);
      sendJson(res, 200, { ok: true, room: roomId });
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err.message });
    }
    return;
  }

  if (pathname.startsWith('/api/media/')) {
    const key = sanitizeMediaKey(pathname.slice('/api/media/'.length));
    if (!key) {
      sendJson(res, 400, { ok: false, error: 'Key media tidak valid' });
      return;
    }

    const room = getRoom(queryRoom);
    const roomDir = path.join(UPLOAD_DIR, room.id);
    const filePath = path.join(roomDir, key);

    if (req.method === 'POST') {
      try {
        const buf = await readRawBody(req);
        if (!buf.length) {
          sendJson(res, 400, { ok: false, error: 'File kosong' });
          return;
        }
        await fs.promises.mkdir(roomDir, { recursive: true });
        await fs.promises.writeFile(filePath, buf);
        const rawMime = String(req.headers['content-type'] || '').split(';')[0].trim();
        const mime = rawMime || await detectMimeFromFile(filePath, key);
        const media = {
          key,
          room: room.id,
          mime,
          size: buf.length,
          updatedAt: Date.now()
        };
        room.studioState.media[key] = media;
        broadcastToRoom(room.id, { type: 'STUDIO_MEDIA_UPDATED', key, media });
        sendJson(res, 200, { ok: true, media });
      } catch (err) {
        sendJson(res, 400, { ok: false, error: err.message });
      }
      return;
    }

    if (req.method === 'DELETE') {
      try {
        if (fs.existsSync(filePath)) await fs.promises.unlink(filePath);
        delete room.studioState.media[key];
        broadcastToRoom(room.id, { type: 'STUDIO_MEDIA_UPDATED', key, media: null });
        sendJson(res, 200, { ok: true });
      } catch (err) {
        sendJson(res, 500, { ok: false, error: err.message });
      }
      return;
    }
  }

  if (req.method === 'GET' && pathname.startsWith('/media/')) {
    const key = sanitizeMediaKey(pathname.slice('/media/'.length));
    if (!key) {
      res.writeHead(400);
      res.end('Invalid media key');
      return;
    }

    const room = getRoom(queryRoom);
    let filePath = path.join(UPLOAD_DIR, room.id, key);
    if (!fs.existsSync(filePath) && room.id === 'default') {
      const legacyPath = path.join(UPLOAD_DIR, key);
      if (fs.existsSync(legacyPath)) filePath = legacyPath;
    }
    if (!fs.existsSync(filePath)) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }

    try {
      const stat = await fs.promises.stat(filePath);
      const total = stat.size;
      const cachedMime = room.studioState.media[key]?.mime;
      const mime = (cachedMime && cachedMime !== 'application/octet-stream')
        ? cachedMime
        : await detectMimeFromFile(filePath, key);
      if (room.studioState.media[key]) room.studioState.media[key].mime = mime;
      const range = req.headers.range;

      res.setHeader('Accept-Ranges', 'bytes');
      res.setHeader('Cache-Control', key.startsWith('admin_qris') ? 'no-store' : 'public, max-age=31536000, immutable');

      if (range && total > 0) {
        const parts = range.replace(/bytes=/, '').split('-');
        const start = parts[0] ? parseInt(parts[0], 10) : 0;
        const rawEnd = parts[1] ? parseInt(parts[1], 10) : total - 1;
        const end = Math.min(total - 1, rawEnd);
        if (Number.isNaN(start) || Number.isNaN(end) || start < 0 || start >= total || start > end) {
          res.writeHead(416, { 'Content-Range': `bytes */${total}` });
          res.end();
          return;
        }
        res.writeHead(206, {
          'Content-Range': `bytes ${start}-${end}/${total}`,
          'Content-Length': end - start + 1,
          'Content-Type': mime
        });
        fs.createReadStream(filePath, { start, end }).pipe(res);
      } else {
        res.writeHead(200, {
          'Content-Length': total,
          'Content-Type': mime
        });
        fs.createReadStream(filePath).pipe(res);
      }
    } catch {
      if (!res.headersSent) {
        res.writeHead(500);
        res.end('Error reading file');
      }
    }
    return;
  }

  sendJson(res, 404, { ok: false, error: 'Endpoint tidak ditemukan' });
});

const wss = new WebSocketServer({ server });

function broadcastToRoom(roomId, obj) {
  const id = sanitizeRoomId(roomId);
  const msg = JSON.stringify(obj);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN && !client.isAdmin && client.roomId === id) {
      try {
        client.send(msg);
      } catch {}
    }
  }
}

function broadcastToAdmins(obj) {
  const msg = JSON.stringify(obj);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN && client.isAdmin) {
      try {
        client.send(msg);
      } catch {}
    }
  }
}

function broadcastAdminRooms(immediate = true) {
  const sendNow = () => {
    adminPushTimer = null;
    broadcastToAdmins({
      type: 'ROOMS_STATUS',
      rooms: buildRoomsStatusMap(),
      locations: buildLocationsMap(),
      deviceLocks: buildDeviceLocksMap()
    });
  };

  if (immediate) {
    if (adminPushTimer) {
      clearTimeout(adminPushTimer);
      adminPushTimer = null;
    }
    sendNow();
  } else if (!adminPushTimer) {
    adminPushTimer = setTimeout(sendNow, 400);
  }
}

function publicLiveStatus(ls) {
  return {
    connected: ls.connected,
    connecting: ls.connecting,
    username: ls.username,
    displayName: ls.displayName,
    avatar: ls.avatar,
    viewerCount: ls.viewerCount,
    error: ls.error
  };
}

function broadcastStatus(room) {
  broadcastToRoom(room.id, { type: 'status', ...publicLiveStatus(room.liveStatus) });
  broadcastAdminRooms(true);
}

async function handleStudioAction(roomId, data) {
  if (!data || typeof data !== 'object') return;
  const room = getRoom(roomId);
  const studioState = room.studioState;
  const action = String(data.action || '').trim();

  if (action === 'DISCONNECT_LIVE') {
    const reason = String(data.reason || 'LIVE diputuskan oleh Admin.');
    await disconnectTikTok(room.id, false, reason);
    return;
  }

  if (action === 'REVOKE_ROOM') {
    await disconnectTikTok(room.id, true);
    room.studioState = createInitialStudioState();
    broadcastToRoom(room.id, { type: 'ROOM_REVOKED', reason: String(data.reason || 'revoked') });
    broadcastAdminRooms(true);
    return;
  }

  if (action === 'SET_KOMAL_MODE' || action === 'UPDATE_KOMAL_MODE') {
    const mode = ['mode1', 'mode2', 'mode3'].includes(data.mode) ? data.mode : 'mode1';
    studioState.komalMode = mode;
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'SET_KOMAL_MODE', mode } });
    return;
  }

  if (action === 'UPDATE_HOST_BOTTOM_NAME') {
    const name = String(data.name || 'Enigma INVKER').trim().slice(0, 35) || 'Enigma INVKER';
    studioState.hostBottomName = name;
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'UPDATE_HOST_BOTTOM_NAME', name } });
    return;
  }

  if (action === 'UPDATE_HOST_NAME') {
    const name = String(data.name || 'Host').trim().slice(0, 25) || 'Host';
    studioState.hostName = name;
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'UPDATE_HOST_NAME', name } });
    return;
  }

  if (action === 'SET_HOST_IMAGE' || action === 'SET_HOST_PHOTO') {
    const src = String(data.src || '');
    studioState.hostVideo = { active: false, src: '' };
    studioState.hostImage = { active: true, src };
    studioState.hostPhoto = { active: true, src };
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'SET_HOST_IMAGE', src, mediaType: 'image' } });
    return;
  }

  if (action === 'SET_HOST_VIDEO') {
    const src = String(data.src || '');
    studioState.hostImage = { active: false, src: '' };
    studioState.hostPhoto = { active: false, src: '' };
    studioState.hostVideo = { active: true, src };
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'SET_HOST_VIDEO', src } });
    return;
  }

  if (action === 'RESET_HOST_MEDIA') {
    studioState.hostVideo = { active: false, src: '' };
    studioState.hostImage = { active: false, src: '' };
    studioState.hostPhoto = { active: false, src: '' };
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'RESET_HOST_MEDIA' } });
    return;
  }

  if (action === 'UPDATE_SLOT' || action === 'AUTO_REGISTER_SLOT') {
    const n = Number(data.slotNum);
    if (!Number.isInteger(n) || n < 1 || n > 9) return;

    if (data.slotAction === 'clear_slot' || data.action === 'clear_slot') {
      studioState.slots[n] = null;
      studioState.slotOrder = studioState.slotOrder.filter(x => x !== n);
      broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'UPDATE_SLOT', slotNum: n, action: 'clear_slot' } });
      return;
    }

    const cleanUser = String(data.username || '').replace(/^@/, '').toLowerCase();
    const slotObj = {
      slotNum: n,
      nameInput: String(data.nameInput || cleanUser || `Slot ${n}`),
      username: cleanUser,
      initialPoin: Number(data.initialPoin || 0),
      profileImg: String(data.profileImg || '')
    };
    studioState.slots[n] = slotObj;
    studioState.slotOrder = studioState.slotOrder.filter(x => x !== n);
    studioState.slotOrder.push(n);

    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'UPDATE_SLOT', ...slotObj } });
    return;
  }

  if (action === 'SET_SLOT_POINTS') {
    const n = Number(data.slotNum);
    if (Number.isInteger(n) && n >= 1 && n <= 9 && studioState.slots[n]) {
      studioState.slots[n].initialPoin = Number(data.points || 0);
    }
    return;
  }

  if (action === 'CLEAR_ALL_SLOTS') {
    studioState.slots = {};
    studioState.slotOrder = [];
    broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'CLEAR_ALL_SLOTS' } });
    return;
  }

  if (action === 'PLAY_GIFT') {
    const t = Number(data.targetSlot);
    if (Number.isInteger(t) && t >= 1 && t <= 9 && studioState.slots[t]) {
      studioState.slots[t].initialPoin = Number(studioState.slots[t].initialPoin || 0) + Number(data.increment || 0);
    }
    broadcastToRoom(room.id, {
      type: 'STUDIO_EVENT',
      event: {
        type: 'PLAY_GIFT',
        giftId: data.giftId || '',
        giftTitle: data.giftTitle || 'Gift',
        targetSlot: t,
        increment: Number(data.increment || 0),
        badgeImg: data.badgeImg || '',
        src: data.src || '',
        videoUrl: data.videoUrl || data.src || '',
        fallbackSrc: data.fallbackSrc || '',
        repeatCount: Number(data.repeatCount || 1),
        repeatEnd: data.repeatEnd !== false,
        iconOnly: data.iconOnly === true,
        showGiftVideo: data.showGiftVideo !== false
      }
    });
    return;
  }

  if (action === 'SYNC_CONFIG') {
    if (Array.isArray(data.customGifts)) studioState.customGifts = data.customGifts;
    if (data.giftNames && typeof data.giftNames === 'object') studioState.giftNames = data.giftNames;
    if (data.autoGiftRule && typeof data.autoGiftRule === 'object') studioState.autoGiftRule = data.autoGiftRule;
    if (data.komalMode) studioState.komalMode = data.komalMode;
    broadcastToRoom(room.id, {
      type: 'STUDIO_CONFIG_UPDATED',
      customGifts: studioState.customGifts,
      giftNames: studioState.giftNames,
      autoGiftRule: studioState.autoGiftRule,
      komalMode: studioState.komalMode
    });
  }
}

async function disconnectTikTok(roomId, silent = false, errorMsg = '') {
  const room = getRoom(roomId);
  room.tikTokConnGen++;
  room.streakTracker.clear();
  if (room.activeTikTokConn) {
    try {
      await room.activeTikTokConn.disconnect();
    } catch {}
    room.activeTikTokConn = null;
  }
  if (!silent) {
    room.liveStatus = {
      connected: false,
      connecting: false,
      username: '',
      displayName: '',
      avatar: '',
      viewerCount: 0,
      hlsUrl: '',
      flvUrl: '',
      error: errorMsg
    };
    broadcastStatus(room);
  }
}

function parseTikTokGiftEvent(ev) {
  const uniqueId = String(ev?.user?.uniqueId || ev?.user?.displayId || ev?.uniqueId || '').replace(/^@/, '').trim();
  const nickname = String(ev?.user?.nickname || ev?.nickname || uniqueId || 'Penonton');
  const avatar = String(
    ev?.user?.profilePicture?.url?.[0] ||
    ev?.user?.avatarThumb?.urlList?.[0] ||
    ev?.profilePictureUrl ||
    ''
  );
  const giftId = String(ev?.giftId ?? ev?.gift?.giftId ?? ev?.giftDetails?.giftId ?? ev?.gift?.id ?? '');
  const giftName = String(ev?.gift?.name ?? ev?.giftDetails?.giftName ?? ev?.giftName ?? 'Gift');
  const giftImage = String(
    ev?.gift?.icon?.url?.[0] ||
    ev?.gift?.image?.url?.[0] ||
    ev?.giftDetails?.giftImage?.url?.[0] ||
    ev?.giftPictureUrl ||
    ''
  );
  const unitDiamonds = Math.max(1, Number(ev?.gift?.diamondCount ?? ev?.giftDetails?.diamondCount ?? ev?.diamondCount ?? 1));
  const giftType = Number(ev?.gift?.type ?? ev?.giftDetails?.giftType ?? ev?.giftType ?? 0);
  const repeatCount = Math.max(1, Number(ev?.repeatCount ?? ev?.comboCount ?? 1));
  const repeatEnd = Boolean(ev?.repeatEnd === true || ev?.repeatEnd === 1);
  const groupId = String(ev?.groupId || ev?.transactionId || '');

  return { uniqueId, nickname, avatar, giftId, giftName, giftImage, unitDiamonds, giftType, repeatCount, repeatEnd, groupId };
}

async function connectTikTok(roomId, rawUsername) {
  const room = getRoom(roomId);
  const username = String(rawUsername || '').trim().replace(/^@/, '').split(/[/?#]/)[0];
  if (!/^[a-zA-Z0-9._]{2,30}$/.test(username)) {
    room.liveStatus = {
      connected: false,
      connecting: false,
      username: '',
      displayName: '',
      avatar: '',
      viewerCount: 0,
      hlsUrl: '',
      flvUrl: '',
      error: 'Username TikTok tidak valid'
    };
    broadcastStatus(room);
    return;
  }

  if ((room.liveStatus.connected || room.liveStatus.connecting) && room.liveStatus.username.toLowerCase() === username.toLowerCase()) {
    broadcastStatus(room);
    return;
  }

  await disconnectTikTok(room.id, true);
  const myGen = ++room.tikTokConnGen;

  room.liveStatus = {
    connected: false,
    connecting: true,
    username,
    displayName: username,
    avatar: '',
    viewerCount: 0,
    hlsUrl: '',
    flvUrl: '',
    error: ''
  };
  broadcastStatus(room);

  try {
    const options = { enableExtendedGiftInfo: true };
    if (EULER_API_KEY) {
      options.apiKey = EULER_API_KEY;
      options.signApiKey = EULER_API_KEY;
      if (ttlc.SignConfig) ttlc.SignConfig.apiKey = EULER_API_KEY;
    }

    const conn = new TikTokConn(username, options);
    room.activeTikTokConn = conn;

    conn.on(ROOM_USER_EVENT, ev => {
      if (myGen !== room.tikTokConnGen) return;
      const vc = Number(ev?.viewerCount ?? ev?.total);
      if (Number.isFinite(vc) && vc >= 0 && room.liveStatus.viewerCount !== vc) {
        room.liveStatus.viewerCount = vc;
        broadcastAdminRooms(false);
      }
    });

    conn.on(GIFT_EVENT, ev => {
      if (myGen !== room.tikTokConnGen) return;
      const g = parseTikTokGiftEvent(ev);
      if (!g.uniqueId) return;

      let deltaCount = g.repeatCount;
      if (g.giftType === 1) {
        const sKey = `${g.uniqueId.toLowerCase()}::${g.giftId}::${g.groupId}`;
        const prev = room.streakTracker.get(sKey) || 0;
        if (g.repeatEnd) {
          room.streakTracker.delete(sKey);
          if (g.repeatCount <= prev) return;
          deltaCount = g.repeatCount - prev;
        } else {
          if (g.repeatCount <= prev) return;
          deltaCount = g.repeatCount - prev;
          room.streakTracker.set(sKey, g.repeatCount);
        }
      }

      broadcastToRoom(room.id, {
        type: 'gift',
        username: g.uniqueId,
        nickname: g.nickname,
        avatar: g.avatar,
        giftId: g.giftId,
        giftName: g.giftName,
        giftImage: g.giftImage,
        coins: g.unitDiamonds * deltaCount,
        giftDelta: deltaCount,
        repeatCount: g.repeatCount,
        repeatEnd: g.repeatEnd
      });
      broadcastToAdmins({
        type: 'LIVE_FEED_EVENT',
        eventType: 'gift',
        roomId: room.id,
        hostUsername: room.liveStatus.username || '',
        username: g.uniqueId,
        nickname: g.nickname,
        giftName: g.giftName,
        coins: g.unitDiamonds * deltaCount,
        count: deltaCount,
        ts: Date.now()
      });
    });

    conn.on(CHAT_EVENT, ev => {
      if (myGen !== room.tikTokConnGen) return;
      const uid = String(ev?.user?.uniqueId || ev?.uniqueId || '').trim();
      const nick = String(ev?.user?.nickname || ev?.nickname || uid).trim();
      const comment = String(ev?.comment || '').trim();
      if (!comment) return;
      broadcastToAdmins({
        type: 'LIVE_FEED_EVENT',
        eventType: 'chat',
        roomId: room.id,
        hostUsername: room.liveStatus.username || '',
        username: uid,
        nickname: nick,
        comment: comment.slice(0, 240),
        ts: Date.now()
      });
    });

    const handleLiveEnded = msg => {
      if (myGen !== room.tikTokConnGen) return;
      room.activeTikTokConn = null;
      room.streakTracker.clear();
      room.liveStatus = {
        connected: false,
        connecting: false,
        username: '',
        displayName: '',
        avatar: '',
        viewerCount: 0,
        hlsUrl: '',
        flvUrl: '',
        error: msg
      };
      broadcastStatus(room);
    };

    conn.on(STREAM_END_EVENT, () => handleLiveEnded('Siaran LIVE telah berakhir'));
    conn.on(DISCONNECT_EVENT, () => handleLiveEnded('Koneksi LIVE terputus dari TikTok'));

    conn.on(ERROR_EVENT, err => {
      if (myGen !== room.tikTokConnGen) return;
      console.error(`[Room ${room.id}] TikTok LIVE error:`, err?.message || err);
    });

    const state = await conn.connect();
    if (myGen !== room.tikTokConnGen) {
      try { await conn.disconnect(); } catch {}
      return;
    }

    const info = state?.roomInfo || conn?.roomInfo || {};
    const owner = info?.owner || info?.data?.owner || {};
    const { hlsUrl, flvUrl } = extractStreamUrls(info);
    let displayName = String(owner?.nickname || info?.title || username).trim();
    let avatar = String(
      owner?.avatar_large?.url_list?.[0] ||
      owner?.avatar_medium?.url_list?.[0] ||
      owner?.avatar_thumb?.url_list?.[0] ||
      owner?.avatarLarge?.urlList?.[0] ||
      owner?.avatarMedium?.urlList?.[0] ||
      owner?.avatarThumb?.urlList?.[0] ||
      owner?.profilePicture?.url?.[0] ||
      ''
    ).trim();
    const initialViewers = Number(info?.user_count ?? info?.data?.user_count ?? 0);

    if (!avatar || !displayName || displayName === username) {
      try {
        const ctrl = new AbortController();
        const t = setTimeout(() => ctrl.abort(), 2000);
        const r = await fetch('https://www.tikwm.com/api/user/info/', {
          method: 'POST',
          headers: { 'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8' },
          body: 'unique_id=' + encodeURIComponent(username),
          signal: ctrl.signal
        });
        clearTimeout(t);
        if (r.ok) {
          const j = await r.json();
          const u = j?.data?.user || j?.data?.userInfo?.user || {};
          if (!avatar) avatar = String(u.avatarLarger || u.avatarMedium || u.avatarThumb || '');
          if (!displayName || displayName === username) displayName = String(u.nickname || displayName || username);
        }
      } catch {}
    }

    room.liveStatus = {
      connected: true,
      connecting: false,
      username,
      displayName: displayName || username,
      avatar,
      viewerCount: Number.isFinite(initialViewers) ? initialViewers : 0,
      hlsUrl,
      flvUrl,
      error: ''
    };
    broadcastStatus(room);
    console.log(`[Room ${room.id}] Terhubung ke TikTok LIVE: @${username} (HLS:${Boolean(hlsUrl)}, FLV:${Boolean(flvUrl)})`);
  } catch (err) {
    if (myGen !== room.tikTokConnGen) return;
    room.activeTikTokConn = null;
    room.liveStatus = {
      connected: false,
      connecting: false,
      username,
      displayName: '',
      avatar: '',
      viewerCount: 0,
      hlsUrl: '',
      flvUrl: '',
      error: err?.message || 'Gagal terhubung ke TikTok LIVE (pastikan akun sedang LIVE)'
    };
    broadcastStatus(room);
    console.error(`[Room ${room.id}] Gagal connect TikTok LIVE:`, err?.message || err);
  }
}

wss.on('connection', (ws, req) => {
  let reqRoom = '';
  let reqRole = '';
  try {
    const u = new URL(req.url || '/', 'http://localhost');
    reqRoom = u.searchParams.get('room') || '';
    reqRole = u.searchParams.get('role') || '';
  } catch {}
  ws.isAdmin = reqRole === 'admin';
  ws.roomId = sanitizeRoomId(reqRoom);
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  if (ws.isAdmin) {
    try {
      ws.send(JSON.stringify({
        type: 'ROOMS_STATUS',
        rooms: buildRoomsStatusMap(),
        locations: buildLocationsMap(),
        deviceLocks: buildDeviceLocksMap()
      }));
    } catch {}
  } else {
    const room = getRoom(ws.roomId);
    try {
      ws.send(JSON.stringify({ type: 'status', ...publicLiveStatus(room.liveStatus) }));
      ws.send(JSON.stringify({ type: 'STUDIO_SYNC', state: room.studioState }));
    } catch {}
  }

  ws.on('message', raw => {
    let data;
    try {
      data = JSON.parse(String(raw));
    } catch {
      return;
    }

    if (data.type === 'JOIN_ADMIN') {
      ws.isAdmin = true;
      try {
        ws.send(JSON.stringify({
          type: 'ROOMS_STATUS',
          rooms: buildRoomsStatusMap(),
          locations: buildLocationsMap(),
          deviceLocks: buildDeviceLocksMap()
        }));
      } catch {}
      return;
    }

    if (data.type === 'MEMBER_TELEMETRY') {
      if (data.username && data.deviceId) {
        const v = verifyDeviceLock(data.username, data.deviceId, data);
        if (!v.ok) {
          try { ws.send(JSON.stringify({ type: 'DEVICE_REVOKED', reason: v.reason })); } catch {}
          return;
        }
      }
      if (saveMemberTelemetry(data)) broadcastAdminRooms(false);
      return;
    }

    if (data.type === 'JOIN_ROOM') {
      ws.isAdmin = false;
      ws.roomId = sanitizeRoomId(data.room || data.roomId);
      const nextRoom = getRoom(ws.roomId);
      try {
        ws.send(JSON.stringify({ type: 'status', ...publicLiveStatus(nextRoom.liveStatus) }));
        ws.send(JSON.stringify({ type: 'STUDIO_SYNC', state: nextRoom.studioState }));
      } catch {}
      return;
    }

    const targetRoomId = sanitizeRoomId(data.room || data.roomId || ws.roomId);
    if (data.type === 'setTikTokUsername') {
      connectTikTok(targetRoomId, data.username);
    } else if (data.type === 'disconnectTikTok') {
      disconnectTikTok(targetRoomId, false, data.reason ? String(data.reason) : '');
    } else if (data.type === 'STUDIO_ACTION') {
      handleStudioAction(targetRoomId, data).catch(() => {});
    }
  });

  ws.on('close', () => {
    if (!ws.isAdmin && ws.roomId) {
      const loc = memberLocations.get(ws.roomId);
      if (loc) {
        loc.online = false;
        loc.updatedAt = Date.now();
        broadcastAdminRooms(false);
      }
    }
  });
});

const keepAliveTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on('close', () => {
  clearInterval(keepAliveTimer);
  if (adminPushTimer) clearTimeout(adminPushTimer);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`JIRUN KOMAL Backend (Multi-Room) berjalan di port ${PORT} (API Key: ${EULER_API_KEY ? 'AKTIF' : 'TIDAK ADA'})`);
});
