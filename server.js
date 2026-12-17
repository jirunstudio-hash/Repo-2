import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { WebSocketServer, WebSocket } from 'ws';
import * as ttlc from 'tiktok-live-connector';

const PORT = Number(process.env.PORT || 8081);
const EULER_API_KEY = String(process.env.EULER_API_KEY || '').trim();
const UPLOAD_DIR = path.resolve(process.cwd(), 'uploads');
const MAX_UPLOAD_BYTES = 100 * 1024 * 1024;

if (!fs.existsSync(UPLOAD_DIR)) {
  fs.mkdirSync(UPLOAD_DIR, { recursive: true });
}

const TikTokConn = ttlc.TikTokLiveConnection || ttlc.WebcastPushConnection;
const GIFT_EVENT = ttlc.WebcastEvent?.GIFT || 'gift';
const LIKE_EVENT = ttlc.WebcastEvent?.LIKE || 'like';
const ROOM_USER_EVENT = ttlc.WebcastEvent?.ROOM_USER || 'roomUser';
const DISCONNECT_EVENT = ttlc.ControlEvent?.DISCONNECTED || 'disconnected';
const ERROR_EVENT = ttlc.ControlEvent?.ERROR || 'error';

const rooms = new Map();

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
    },
    permissions: {
      autoJoinEnabled: true,
      manualJoinEnabled: true
    }
  };
}

function createEmptyLiveProfile() {
  return {
    uniqueId: '',
    nickname: '',
    avatar: '',
    followers: null,
    following: null,
    likes: null,
    viewerCount: null,
    updatedAt: 0
  };
}

function firstUrl(imgObj) {
  if (!imgObj) return '';
  if (typeof imgObj === 'string') return imgObj;
  if (Array.isArray(imgObj.url_list) && imgObj.url_list[0]) return String(imgObj.url_list[0]);
  if (Array.isArray(imgObj.urlList) && imgObj.urlList[0]) return String(imgObj.urlList[0]);
  if (Array.isArray(imgObj.urls) && imgObj.urls[0]) return String(imgObj.urls[0]);
  if (imgObj.url) return String(imgObj.url);
  return '';
}

function numOrNull(v) {
  if (v === undefined || v === null || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) && n >= 0 ? n : null;
}

function applyRoomInfoToProfile(room, info, fallbackUsername = '') {
  const prev = room.liveProfile || createEmptyLiveProfile();
  const root = info && typeof info === 'object' ? (info.data || info) : {};
  const owner = root.owner || root.author || root.host || root.user || {};
  const followInfo = owner.follow_info || owner.followInfo || root.follow_info || {};
  const stats = root.stats || {};

  const uniqueId = String(
    owner.display_id || owner.uniqueId || owner.unique_id || prev.uniqueId || fallbackUsername || ''
  ).replace(/^@/, '');
  const nickname = String(owner.nickname || prev.nickname || uniqueId || fallbackUsername || '');
  const avatar = String(
    firstUrl(owner.avatar_large) ||
    firstUrl(owner.avatarLarge) ||
    firstUrl(owner.avatar_medium) ||
    firstUrl(owner.avatarMedium) ||
    firstUrl(owner.avatar_thumb) ||
    firstUrl(owner.avatarThumb) ||
    owner.profilePictureUrl ||
    prev.avatar ||
    ''
  );
  const followers = numOrNull(
    followInfo.follower_count ?? followInfo.followerCount ?? owner.follower_count ?? owner.followerCount
  );
  const following = numOrNull(
    followInfo.following_count ?? followInfo.followingCount ?? owner.following_count ?? owner.followingCount
  );
  const likes = numOrNull(
    stats.like_count ?? stats.likeCount ?? root.like_count ?? root.likeCount ?? root.total_like_count ?? root.totalLikeCount
  );
  const viewerCount = numOrNull(
    root.user_count ?? root.userCount ?? root.viewer_count ?? root.viewerCount ?? stats.viewer_count ?? stats.viewerCount
  );

  room.liveProfile = {
    uniqueId,
    nickname,
    avatar,
    followers: followers !== null ? followers : prev.followers,
    following: following !== null ? following : prev.following,
    likes: likes !== null ? likes : prev.likes,
    viewerCount: viewerCount !== null ? viewerCount : prev.viewerCount,
    updatedAt: Date.now()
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
        error: ''
      },
      liveProfile: createEmptyLiveProfile(),
      activeTikTokConn: null,
      tikTokConnGen: 0,
      streakTracker: new Map()
    };
    rooms.set(id, room);
  }
  return room;
}

function setCorsHeaders(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Range, Authorization');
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
    req.on('data', chunk => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error('Payload terlalu besar'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try {
        const text = Buffer.concat(chunks).toString('utf8') || '{}';
        resolve(JSON.parse(text));
      } catch {
        reject(new Error('JSON tidak valid'));
      }
    });
    req.on('error', reject);
  });
}

function readRawBody(req, maxBytes = MAX_UPLOAD_BYTES) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on('data', chunk => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error('Ukuran file melebihi batas 100MB'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  setCorsHeaders(res);

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  let pathname = '/';
  let queryRoom = '';
  try {
    const parsed = new URL(req.url || '/', 'http://localhost');
    pathname = parsed.pathname;
    queryRoom = parsed.searchParams.get('room') || '';
  } catch {
    pathname = '/';
  }

  if (req.method === 'GET' && (pathname === '/' || pathname === '/health')) {
    const room = getRoom(queryRoom);
    sendJson(res, 200, {
      ok: true,
      service: 'jirun-komal-live-backend',
      activeRooms: rooms.size,
      room: room.id,
      connected: room.liveStatus.connected,
      connecting: room.liveStatus.connecting,
      username: room.liveStatus.username,
      error: room.liveStatus.error || '',
      profile: room.liveProfile || createEmptyLiveProfile()
    });
    return;
  }

  if (req.method === 'POST' && pathname === '/api/studio-action') {
    try {
      const payload = await readJsonBody(req);
      const roomId = sanitizeRoomId(queryRoom || payload.room || payload.roomId);
      handleStudioAction(roomId, payload);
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
        const mime = String(req.headers['content-type'] || 'application/octet-stream').split(';')[0].trim();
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
      const mime = room.studioState.media[key]?.mime || 'application/octet-stream';
      const range = req.headers.range;

      res.setHeader('Accept-Ranges', 'bytes');
      res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');

      if (range) {
        const parts = range.replace(/bytes=/, '').split('-');
        const start = parseInt(parts[0], 10);
        const end = parts[1] ? parseInt(parts[1], 10) : total - 1;
        if (Number.isNaN(start) || start >= total || end >= total || start > end) {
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
      res.writeHead(500);
      res.end('Error reading file');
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
    if (client.readyState === WebSocket.OPEN && client.roomId === id) {
      try {
        client.send(msg);
      } catch {}
    }
  }
}

function broadcastStatus(room) {
  broadcastToRoom(room.id, { type: 'status', ...room.liveStatus });
}

function handleStudioAction(roomId, data) {
  if (!data || typeof data !== 'object') return;
  const room = getRoom(roomId);
  const studioState = room.studioState;
  const action = String(data.action || '').trim();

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

  if (action === 'FORCE_LOGOUT') {
    const reason = String(data.reason || 'Akses akun Anda dihentikan oleh Admin.');
    studioState.permissions = {
      active: false,
      autoJoinEnabled: false,
      manualJoinEnabled: false
    };
    if (room.activeTikTokConn) {
      disconnectTikTok(room.id, false);
    }
    broadcastToRoom(room.id, {
      type: 'STUDIO_EVENT',
      event: { type: 'FORCE_LOGOUT', reason }
    });
    return;
  }

  if (action === 'SYNC_PERMISSIONS') {
    const p = data.permissions && typeof data.permissions === 'object' ? data.permissions : {};
    studioState.permissions = {
      active: p.active !== false,
      autoJoinEnabled: p.autoJoinEnabled !== false,
      manualJoinEnabled: p.manualJoinEnabled !== false
    };
    if (!studioState.permissions.autoJoinEnabled && room.activeTikTokConn) {
      disconnectTikTok(room.id, false);
    }
    broadcastToRoom(room.id, {
      type: 'STUDIO_CONFIG_UPDATED',
      permissions: studioState.permissions
    });
    return;
  }

  if (action === 'AUTO_REGISTER_SLOT' && studioState.permissions?.autoJoinEnabled === false) {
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

    if (action === 'UPDATE_SLOT') {
      broadcastToRoom(room.id, { type: 'STUDIO_EVENT', event: { type: 'UPDATE_SLOT', ...slotObj } });
    }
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
    if (data.permissions && typeof data.permissions === 'object') {
      const prevActive = studioState.permissions?.active !== false;
      studioState.permissions = {
        active: typeof data.permissions.active === 'boolean' ? data.permissions.active : prevActive,
        autoJoinEnabled: data.permissions.autoJoinEnabled !== false,
        manualJoinEnabled: data.permissions.manualJoinEnabled !== false
      };
      if (!studioState.permissions.autoJoinEnabled && room.activeTikTokConn) {
        disconnectTikTok(room.id, false);
      }
    }
    broadcastToRoom(room.id, {
      type: 'STUDIO_CONFIG_UPDATED',
      customGifts: studioState.customGifts,
      giftNames: studioState.giftNames,
      autoGiftRule: studioState.autoGiftRule,
      komalMode: studioState.komalMode,
      permissions: studioState.permissions
    });
  }
}

async function disconnectTikTok(roomId, silent = false) {
  const room = getRoom(roomId);
  room.tikTokConnGen++;
  room.streakTracker.clear();
  room.liveProfile = createEmptyLiveProfile();
  if (room.activeTikTokConn) {
    try {
      await room.activeTikTokConn.disconnect();
    } catch {}
    room.activeTikTokConn = null;
  }
  if (!silent) {
    room.liveStatus = { connected: false, connecting: false, username: '', error: '' };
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
  if (room.studioState.permissions?.autoJoinEnabled === false) {
    room.liveStatus = {
      connected: false,
      connecting: false,
      username: '',
      error: 'Tidak terhubung ke TikTok LIVE'
    };
    broadcastStatus(room);
    return;
  }
  const username = String(rawUsername || '').trim().replace(/^@/, '').split(/[/?#]/)[0];
  if (!/^[a-zA-Z0-9._]{2,30}$/.test(username)) {
    room.liveStatus = { connected: false, connecting: false, username: '', error: 'Username TikTok tidak valid' };
    broadcastStatus(room);
    return;
  }

  await disconnectTikTok(room.id, true);
  const myGen = ++room.tikTokConnGen;

  room.liveStatus = { connected: false, connecting: true, username, error: '' };
  broadcastStatus(room);

  try {
    const options = { enableExtendedGiftInfo: true };
    if (EULER_API_KEY) {
      options.signApiKey = EULER_API_KEY;
      if (ttlc.SignConfig) ttlc.SignConfig.apiKey = EULER_API_KEY;
    }

    const conn = new TikTokConn(username, options);
    room.activeTikTokConn = conn;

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
    });

    conn.on(LIKE_EVENT, ev => {
      if (myGen !== room.tikTokConnGen) return;
      if (!room.liveProfile) room.liveProfile = createEmptyLiveProfile();
      const total = numOrNull(ev?.totalLikeCount ?? ev?.total_like_count);
      const delta = numOrNull(ev?.likeCount ?? ev?.like_count);
      if (total !== null) room.liveProfile.likes = total;
      else if (delta !== null) room.liveProfile.likes = (room.liveProfile.likes || 0) + delta;
      room.liveProfile.updatedAt = Date.now();
    });

    conn.on(ROOM_USER_EVENT, ev => {
      if (myGen !== room.tikTokConnGen) return;
      if (!room.liveProfile) room.liveProfile = createEmptyLiveProfile();
      const vc = numOrNull(ev?.viewerCount ?? ev?.viewer_count);
      if (vc !== null) {
        room.liveProfile.viewerCount = vc;
        room.liveProfile.updatedAt = Date.now();
      }
    });

    conn.on(DISCONNECT_EVENT, () => {
      if (myGen !== room.tikTokConnGen) return;
      room.liveProfile = createEmptyLiveProfile();
      room.liveStatus = { connected: false, connecting: false, username: '', error: 'Koneksi LIVE terputus dari TikTok' };
      broadcastStatus(room);
    });

    conn.on(ERROR_EVENT, err => {
      if (myGen !== room.tikTokConnGen) return;
      console.error(`[Room ${room.id}] TikTok LIVE error:`, err?.message || err);
    });

    const connectState = await conn.connect();
    if (myGen !== room.tikTokConnGen) {
      try { await conn.disconnect(); } catch {}
      return;
    }

    room.liveProfile = createEmptyLiveProfile();
    room.liveProfile.uniqueId = username;
    room.liveProfile.nickname = username;
    room.liveProfile.updatedAt = Date.now();

    if (connectState?.roomInfo) {
      applyRoomInfoToProfile(room, connectState.roomInfo, username);
    }

    room.liveStatus = { connected: true, connecting: false, username, error: '' };
    broadcastStatus(room);

    // Ambil detail lengkap (foto profil, pengikut, mengikuti, likes) tanpa menghambat status LIVE
    (async () => {
      try {
        let info = null;
        if (typeof conn.getRoomInfo === 'function') info = await conn.getRoomInfo();
        else if (typeof conn.fetchRoomInfo === 'function') info = await conn.fetchRoomInfo();
        if (myGen === room.tikTokConnGen && info) {
          applyRoomInfoToProfile(room, info, username);
          broadcastToRoom(room.id, { type: 'status', ...room.liveStatus, profile: room.liveProfile });
        }
      } catch (e) {
        console.warn(`[Room ${room.id}] Gagal ambil detail profil LIVE:`, e?.message || e);
      }
    })();
    console.log(`[Room ${room.id}] Terhubung ke TikTok LIVE: @${username}`);
  } catch (err) {
    if (myGen !== room.tikTokConnGen) return;
    room.activeTikTokConn = null;
    room.liveStatus = {
      connected: false,
      connecting: false,
      username,
      error: err?.message || 'Gagal terhubung ke TikTok LIVE (pastikan akun sedang LIVE)'
    };
    broadcastStatus(room);
    console.error(`[Room ${room.id}] Gagal connect TikTok LIVE:`, err?.message || err);
  }
}

wss.on('connection', (ws, req) => {
  let reqRoom = '';
  try {
    reqRoom = new URL(req.url || '/', 'http://localhost').searchParams.get('room') || '';
  } catch {}
  ws.roomId = sanitizeRoomId(reqRoom);
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  const room = getRoom(ws.roomId);
  try {
    ws.send(JSON.stringify({ type: 'status', ...room.liveStatus }));
    ws.send(JSON.stringify({ type: 'STUDIO_SYNC', state: room.studioState }));
  } catch {}

  ws.on('message', raw => {
    let data;
    try {
      data = JSON.parse(String(raw));
    } catch {
      return;
    }
    if (data.type === 'JOIN_ROOM') {
      ws.roomId = sanitizeRoomId(data.room || data.roomId);
      const nextRoom = getRoom(ws.roomId);
      try {
        ws.send(JSON.stringify({ type: 'status', ...nextRoom.liveStatus }));
        ws.send(JSON.stringify({ type: 'STUDIO_SYNC', state: nextRoom.studioState }));
      } catch {}
      return;
    }
    const targetRoomId = sanitizeRoomId(data.room || data.roomId || ws.roomId);
    if (data.type === 'setTikTokUsername') {
      connectTikTok(targetRoomId, data.username);
    } else if (data.type === 'disconnectTikTok') {
      disconnectTikTok(targetRoomId, false);
    } else if (data.type === 'STUDIO_ACTION') {
      handleStudioAction(targetRoomId, data);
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

wss.on('close', () => clearInterval(keepAliveTimer));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`JIRUN KOMAL Backend (Multi-Room) berjalan di port ${PORT}`);
});
