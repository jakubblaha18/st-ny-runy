import express from "express";
import fs from "fs";
import http from "http";
import os from "os";
import path from "path";
import crypto from "crypto";
import { WebSocket, WebSocketServer } from "ws";
const HEARTBEAT_INTERVAL_MS = 5e3;
const HEARTBEAT_MAX_MISSED = 3;
const RECONNECT_GRACE_SECONDS = 30;
const ROOM_READY_FALLBACK_MS = 14e3;
const BOSS_INTRO_FALLBACK_MS = 22e3;
const RUNE_CHOICE_FALLBACK_MS = 22e3;
const MAX_ENEMIES_IN_SYNC = 24;
const MAX_MSGS_PER_SECOND = 85;
const rooms = /* @__PURE__ */ new Map();
const clientToRoom = /* @__PURE__ */ new Map();
function makeToken() {
  return crypto.randomBytes(12).toString("hex");
}
function sanitizeCustomAvatar(raw) {
  if (!raw || typeof raw !== "object") return void 0;
  const src = raw;
  const safeStr = (val, fallback, maxLen = 24) => typeof val === "string" && val.trim() ? val.trim().slice(0, maxLen) : fallback;
  const hatStyle = src.hatStyle === "wide" || src.hatStyle === "hood" || src.hatStyle === "pointed" ? src.hatStyle : "pointed";
  return {
    id: "custom",
    name: safeStr(src.name, "Vlastn\xED m\xE1g", 18),
    title: safeStr(src.title, "Tv\u016Frce osudu", 24),
    robeColor: safeStr(src.robeColor, "#7C2D12", 16),
    robeDarkColor: safeStr(src.robeDarkColor, "#431407", 16),
    trimColor: safeStr(src.trimColor, "#F59E0B", 16),
    hatColor: safeStr(src.hatColor, "#1E293B", 16),
    hatBandColor: safeStr(src.hatBandColor, "#F59E0B", 16),
    skinColor: safeStr(src.skinColor, "#F3D2B3", 16),
    hairColor: safeStr(src.hairColor, "#292524", 16),
    hasBeard: Boolean(src.hasBeard),
    glasses: Boolean(src.glasses),
    hatStyle
  };
}
function makeCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 4; i++) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return rooms.has(code) ? makeCode() : code;
}
function clearRoomTimers(room) {
  if (room.disconnectTimer) {
    clearTimeout(room.disconnectTimer);
    room.disconnectTimer = void 0;
  }
  if (room.roomReadyTimer) {
    clearTimeout(room.roomReadyTimer);
    room.roomReadyTimer = void 0;
  }
  if (room.bossIntroTimer) {
    clearTimeout(room.bossIntroTimer);
    room.bossIntroTimer = void 0;
  }
  if (room.runeChoiceTimer) {
    clearTimeout(room.runeChoiceTimer);
    room.runeChoiceTimer = void 0;
  }
}
function resetPerRoomBarriers(room) {
  room.portalReadyIds.clear();
  room.roomReadyIds.clear();
  room.bossIntroDoneIds.clear();
  room.runeChoiceDoneIds.clear();
  room.pickedLootIds.clear();
  if (room.roomReadyTimer) {
    clearTimeout(room.roomReadyTimer);
    room.roomReadyTimer = void 0;
  }
  if (room.bossIntroTimer) {
    clearTimeout(room.bossIntroTimer);
    room.bossIntroTimer = void 0;
  }
  if (room.runeChoiceTimer) {
    clearTimeout(room.runeChoiceTimer);
    room.runeChoiceTimer = void 0;
  }
}
function serializeRoom(room) {
  return {
    code: room.code,
    mode: room.mode,
    status: room.status,
    hostId: room.hostId,
    currentWave: room.currentWave,
    pausedForReconnect: room.pausedForReconnect,
    portalReadyIds: Array.from(room.portalReadyIds),
    roomReadyIds: Array.from(room.roomReadyIds),
    bossIntroDoneIds: Array.from(room.bossIntroDoneIds),
    runeChoiceDoneIds: Array.from(room.runeChoiceDoneIds),
    players: Array.from(room.players.values()).map((p) => ({
      id: p.id,
      name: p.name,
      wandId: p.wandId,
      avatarId: p.avatarId,
      customAvatar: p.customAvatar,
      ready: p.ready
    }))
  };
}
function sendJson(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    try {
      ws.send(JSON.stringify(payload));
    } catch {
    }
  }
}
function broadcastToRoom(room, payload, excludeId) {
  const serialized = JSON.stringify(payload);
  for (const player of room.players.values()) {
    if (excludeId && player.id === excludeId) continue;
    if (player.ws.readyState === WebSocket.OPEN) {
      try {
        player.ws.send(serialized);
      } catch {
      }
    }
  }
}
function scheduleRoomReadyFallback(room, wave) {
  if (room.roomReadyTimer) {
    clearTimeout(room.roomReadyTimer);
  }
  room.roomReadyTimer = setTimeout(() => {
    room.roomReadyTimer = void 0;
    if (room.status === "playing" && room.currentWave === wave && room.players.size === 2 && !room.pausedForReconnect) {
      broadcastToRoom(room, { type: "ROOM_COMBAT_START", wave });
    }
  }, ROOM_READY_FALLBACK_MS);
}
function scheduleBossIntroFallback(room, wave) {
  if (room.bossIntroTimer) {
    clearTimeout(room.bossIntroTimer);
  }
  room.bossIntroTimer = setTimeout(() => {
    room.bossIntroTimer = void 0;
    if (room.status === "playing" && room.currentWave === wave && room.players.size === 2 && !room.pausedForReconnect) {
      broadcastToRoom(room, { type: "BOSS_INTRO_COMPLETE", wave });
    }
  }, BOSS_INTRO_FALLBACK_MS);
}
function removePlayerFromCurrentRoom(playerId, isExplicitLeave = false) {
  const code = clientToRoom.get(playerId);
  if (!code) return;
  clientToRoom.delete(playerId);
  const room = rooms.get(code);
  if (!room) return;
  const departing = room.players.get(playerId);
  const departingName = departing?.name || "Spojenec";
  const wasHost = room.hostId === playerId;
  room.players.delete(playerId);
  room.portalReadyIds.delete(playerId);
  room.roomReadyIds.delete(playerId);
  room.bossIntroDoneIds.delete(playerId);
  room.runeChoiceDoneIds.delete(playerId);
  if (room.players.size === 0) {
    clearRoomTimers(room);
    room.disconnectedSlots.clear();
    rooms.delete(code);
    return;
  }
  if (wasHost) {
    const firstRemaining = room.players.values().next().value;
    if (firstRemaining) {
      room.hostId = firstRemaining.id;
    }
  }
  if (room.mode === "coop_online" && room.status === "playing" && !isExplicitLeave && departing) {
    if (room.disconnectTimer) {
      clearTimeout(room.disconnectTimer);
    }
    room.pausedForReconnect = true;
    room.disconnectedSlots.set(departing.reconnectToken, {
      previousId: departing.id,
      reconnectToken: departing.reconnectToken,
      name: departing.name,
      wandId: departing.wandId,
      avatarId: departing.avatarId,
      customAvatar: departing.customAvatar,
      wasHost,
      expiresAt: Date.now() + RECONNECT_GRACE_SECONDS * 1e3
    });
    broadcastToRoom(room, { type: "ROOM_UPDATE", room: serializeRoom(room) });
    broadcastToRoom(room, {
      type: "COOP_PAUSED",
      paused: true,
      reason: `Spojenec ${departingName} se znovu p\u0159ipojuje\u2026`,
      graceSeconds: RECONNECT_GRACE_SECONDS
    });
    broadcastToRoom(room, {
      type: "PARTNER_DISCONNECTED",
      playerName: departingName,
      graceSeconds: RECONNECT_GRACE_SECONDS
    });
    room.disconnectTimer = setTimeout(() => {
      room.disconnectTimer = void 0;
      room.pausedForReconnect = false;
      room.disconnectedSlots.clear();
      if (room.players.size < 2 && room.status === "playing") {
        room.status = "waiting";
        broadcastToRoom(room, { type: "COOP_PAUSED", paused: false });
        broadcastToRoom(room, { type: "ROOM_UPDATE", room: serializeRoom(room) });
        broadcastToRoom(room, {
          type: "PARTNER_LEFT",
          playerName: departingName
        });
      }
    }, RECONNECT_GRACE_SECONDS * 1e3);
    return;
  }
  clearRoomTimers(room);
  room.pausedForReconnect = false;
  room.disconnectedSlots.clear();
  if (room.status === "playing") {
    room.status = "waiting";
    if (room.mode === "coop_online") {
      broadcastToRoom(room, { type: "COOP_PAUSED", paused: false });
      broadcastToRoom(room, {
        type: "PARTNER_LEFT",
        playerName: departingName
      });
    }
  }
  broadcastToRoom(room, { type: "ROOM_UPDATE", room: serializeRoom(room) });
}
function sanitizeEnemySnapshot(raw) {
  if (!raw || typeof raw !== "object") return null;
  const e = raw;
  const id = typeof e.id === "string" ? e.id.slice(0, 48) : "";
  if (!id) return null;
  const out = {
    id,
    x: Math.round((Number(e.x) || 0) * 10) / 10,
    y: Math.round((Number(e.y) || 0) * 10) / 10,
    vx: Math.round((Number(e.vx) || 0) * 10) / 10,
    vy: Math.round((Number(e.vy) || 0) * 10) / 10,
    hp: Math.max(0, Math.round(Number(e.hp) || 0)),
    maxHp: Math.max(1, Math.round(Number(e.maxHp) || 1)),
    shieldUntil: Number(e.shieldUntil) || 0,
    burnUntil: Number(e.burnUntil) || 0
  };
  if (typeof e.name === "string") out.name = e.name.slice(0, 42);
  if (typeof e.radius === "number") out.radius = e.radius;
  if (typeof e.color === "string") out.color = e.color.slice(0, 20);
  if (typeof e.enemyType === "string") out.enemyType = e.enemyType.slice(0, 32);
  if (typeof e.blueprintId === "string") out.blueprintId = e.blueprintId.slice(0, 36);
  if (typeof e.tier === "string") out.tier = e.tier;
  if (typeof e.isBoss === "boolean") out.isBoss = e.isBoss;
  if (typeof e.isMiniBoss === "boolean") out.isMiniBoss = e.isMiniBoss;
  if (e.bossPhase === 1 || e.bossPhase === 2 || e.bossPhase === 3) out.bossPhase = e.bossPhase;
  if (typeof e.bossBiomeId === "string") out.bossBiomeId = e.bossBiomeId.slice(0, 24);
  if (typeof e.phaseInvulnUntil === "number") out.phaseInvulnUntil = e.phaseInvulnUntil;
  if (typeof e.telegraphKind === "string") {
    out.telegraphKind = e.telegraphKind;
    out.telegraphX = Math.round((Number(e.telegraphX) || 0) * 10) / 10;
    out.telegraphY = Math.round((Number(e.telegraphY) || 0) * 10) / 10;
    out.telegraphAngle = Math.round((Number(e.telegraphAngle) || 0) * 100) / 100;
    out.telegraphRadius = Math.round(Number(e.telegraphRadius) || 0);
    out.telegraphProgress = Math.round((Number(e.telegraphProgress) || 0) * 100) / 100;
  }
  return out;
}
async function startServer() {
  const app = express();
  app.use(express.json({ limit: "16kb" }));
  app.use((_req, res, next) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type");
    if (_req.method === "OPTIONS") {
      res.sendStatus(204);
      return;
    }
    next();
  });
  const server = http.createServer(app);
  const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 64 * 1024 });
  app.get("/api/health", (_req, res) => {
    res.json({ ok: true, activeRooms: rooms.size, connectedSockets: wss.clients.size });
  });
  const SERVER_IAP_PACK_DUST = {
    dust_pack_mini: 25,
    dust_pack_small: 50,
    dust_pack_medium: 150,
    dust_pack_large: 400
  };
  const verifiedIapTransactions = /* @__PURE__ */ new Set();
  app.post("/api/iap/verify", (req, res) => {
    if (process.env.IAP_ENABLED !== "true") {
      res.status(503).json({
        verified: false,
        error: "N\xE1kupy za re\xE1ln\xE9 pen\xEDze jsou na serveru moment\xE1ln\u011B vypnut\xE9."
      });
      return;
    }
    const body = req.body && typeof req.body === "object" ? req.body : {};
    const platform = typeof body.platform === "string" ? body.platform : "";
    const productId = typeof body.productId === "string" ? body.productId : "";
    const transactionId = typeof body.transactionId === "string" ? body.transactionId.trim().slice(0, 128) : "";
    const receiptToken = typeof body.receiptToken === "string" ? body.receiptToken.trim().slice(0, 4096) : "";
    if (!transactionId || !receiptToken || !(productId in SERVER_IAP_PACK_DUST) || platform !== "mock_test" && platform !== "google_play" && platform !== "apple_iap") {
      res.status(400).json({ verified: false, error: "Neplatn\xFD po\u017Eadavek k ov\u011B\u0159en\xED n\xE1kupu." });
      return;
    }
    if (verifiedIapTransactions.has(transactionId)) {
      res.json({
        verified: true,
        alreadyProcessed: true,
        dustGranted: 0
      });
      return;
    }
    if (platform === "google_play" || platform === "apple_iap") {
      res.status(501).json({
        verified: false,
        error: "Ostr\xE9 ov\u011B\u0159en\xED Google Play / Apple IAP je\u0161t\u011B nen\xED napojeno."
      });
      return;
    }
    if (process.env.NODE_ENV === "production" || receiptToken !== "TEST_ONLY_MOCK_RECEIPT") {
      res.status(403).json({ verified: false, error: "Testovac\xED \xFA\u010Dtenka nen\xED v produkci povolena." });
      return;
    }
    verifiedIapTransactions.add(transactionId);
    res.json({
      verified: true,
      alreadyProcessed: false,
      dustGranted: SERVER_IAP_PACK_DUST[productId]
    });
  });
  const heartbeatInterval = setInterval(() => {
    wss.clients.forEach((rawWs) => {
      const ws = rawWs;
      if (ws.readyState !== WebSocket.OPEN) return;
      ws.missedPongs = (ws.missedPongs || 0) + 1;
      if (ws.missedPongs > HEARTBEAT_MAX_MISSED) {
        ws.terminate();
        return;
      }
      try {
        ws.ping();
      } catch {
        ws.terminate();
      }
    });
  }, HEARTBEAT_INTERVAL_MS);
  wss.on("close", () => {
    clearInterval(heartbeatInterval);
  });
  wss.on("connection", (rawWs) => {
    const ws = rawWs;
    ws.missedPongs = 0;
    ws.msgWindowStart = Date.now();
    ws.msgWindowCount = 0;
    ws.on("pong", () => {
      ws.missedPongs = 0;
    });
    const playerId = `wiz_${Math.random().toString(36).slice(2, 9)}`;
    const reconnectToken = makeToken();
    sendJson(ws, { type: "WELCOME", playerId, reconnectToken });
    ws.on("message", (raw) => {
      ws.missedPongs = 0;
      let msg;
      try {
        msg = JSON.parse(String(raw));
      } catch {
        return;
      }
      const now = Date.now();
      const type = String(msg.type || "");
      if (type === "PING") {
        sendJson(ws, { type: "PONG", ts: Number(msg.ts) || now, serverTime: now });
        return;
      }
      const isStreamMsg = type === "PLAYER_SYNC" || type === "ENEMIES_SYNC" || type === "ENEMY_SHOOT" || type === "SPELL_CAST" || type === "ENEMY_HIT";
      if (isStreamMsg) {
        if (!ws.msgWindowStart || now - ws.msgWindowStart >= 1e3) {
          ws.msgWindowStart = now;
          ws.msgWindowCount = 0;
        }
        ws.msgWindowCount = (ws.msgWindowCount || 0) + 1;
        if (ws.msgWindowCount > MAX_MSGS_PER_SECOND) {
          return;
        }
      }
      if (type === "CREATE_ROOM") {
        removePlayerFromCurrentRoom(playerId, true);
        const mode = msg.mode === "coop_online" ? "coop_online" : "pvp_online";
        const name = String(msg.name || "Kouzeln\xEDk").slice(0, 18);
        const wandId = String(msg.wandId || "maple_sun").slice(0, 32);
        const avatarId = String(msg.avatarId || "crimson_duelist").slice(0, 32);
        const customAvatar = sanitizeCustomAvatar(msg.customAvatar);
        const code = makeCode();
        const room2 = {
          code,
          mode,
          status: "waiting",
          hostId: playerId,
          currentWave: 1,
          currentSeed: Math.floor(Math.random() * 1e6),
          pausedForReconnect: false,
          portalReadyIds: /* @__PURE__ */ new Set(),
          roomReadyIds: /* @__PURE__ */ new Set(),
          bossIntroDoneIds: /* @__PURE__ */ new Set(),
          runeChoiceDoneIds: /* @__PURE__ */ new Set(),
          pickedLootIds: /* @__PURE__ */ new Set(),
          disconnectedSlots: /* @__PURE__ */ new Map(),
          players: /* @__PURE__ */ new Map()
        };
        room2.players.set(playerId, {
          id: playerId,
          reconnectToken,
          name,
          wandId,
          avatarId,
          customAvatar,
          ready: true,
          ws
        });
        rooms.set(code, room2);
        clientToRoom.set(playerId, code);
        sendJson(ws, { type: "ROOM_JOINED", room: serializeRoom(room2), playerId, reconnectToken });
        return;
      }
      if (type === "REJOIN_ROOM") {
        const code = String(msg.code || "").trim().toUpperCase();
        const token = String(msg.reconnectToken || "").trim();
        const room2 = rooms.get(code);
        if (!room2) {
          sendJson(ws, { type: "ERROR", message: `M\xEDstnost ${code} ji\u017E neexistuje.` });
          return;
        }
        const slot = token ? room2.disconnectedSlots.get(token) : void 0;
        const canRejoinSlot = Boolean(slot && slot.expiresAt >= Date.now()) || room2.mode === "coop_online" && room2.status === "playing" && room2.pausedForReconnect && room2.players.size < 2;
        if (!canRejoinSlot || room2.players.size >= 2) {
          sendJson(ws, { type: "ERROR", message: `Obnoven\xED spojen\xED v m\xEDstnosti ${code} ji\u017E vypr\u0161elo.` });
          return;
        }
        removePlayerFromCurrentRoom(playerId, true);
        if (slot) {
          room2.disconnectedSlots.delete(slot.reconnectToken);
        }
        if (room2.disconnectTimer) {
          clearTimeout(room2.disconnectTimer);
          room2.disconnectTimer = void 0;
        }
        room2.pausedForReconnect = false;
        const name = String(msg.name || slot?.name || "Spojenec").slice(0, 18);
        const wandId = String(msg.wandId || slot?.wandId || "vine_dragon").slice(0, 32);
        const avatarId = String(msg.avatarId || slot?.avatarId || "emerald_witch").slice(0, 32);
        const customAvatar = sanitizeCustomAvatar(msg.customAvatar) || slot?.customAvatar;
        room2.players.set(playerId, {
          id: playerId,
          reconnectToken,
          name,
          wandId,
          avatarId,
          customAvatar,
          ready: true,
          ws
        });
        clientToRoom.set(playerId, code);
        const serialized = serializeRoom(room2);
        sendJson(ws, { type: "ROOM_JOINED", room: serialized, playerId, reconnectToken });
        broadcastToRoom(room2, { type: "COOP_PAUSED", paused: false });
        broadcastToRoom(room2, {
          type: "PARTNER_RECONNECTED",
          room: serialized,
          wave: room2.currentWave,
          seed: room2.currentSeed
        });
        const hostPlayer = room2.players.get(room2.hostId);
        if (hostPlayer && hostPlayer.id !== playerId) {
          sendJson(hostPlayer.ws, {
            type: "SYNC_REQUEST",
            wave: room2.currentWave,
            reason: "partner_reconnected"
          });
        }
        return;
      }
      if (type === "JOIN_ROOM") {
        const code = String(msg.code || "").trim().toUpperCase();
        const room2 = rooms.get(code);
        if (!room2) {
          sendJson(ws, { type: "ERROR", message: `M\xEDstnost ${code} nebyla nalezena.` });
          return;
        }
        if (room2.players.size >= 2) {
          sendJson(ws, { type: "ERROR", message: `M\xEDstnost ${code} je ji\u017E pln\xE1 (max 2 hr\xE1\u010Di).` });
          return;
        }
        const isCoopReconnect = room2.mode === "coop_online" && room2.status === "playing" && room2.pausedForReconnect;
        removePlayerFromCurrentRoom(playerId, true);
        const name = String(msg.name || "Duelant").slice(0, 18);
        const wandId = String(msg.wandId || "vine_dragon").slice(0, 32);
        const avatarId = String(msg.avatarId || "emerald_witch").slice(0, 32);
        const customAvatar = sanitizeCustomAvatar(msg.customAvatar);
        room2.players.set(playerId, {
          id: playerId,
          reconnectToken,
          name,
          wandId,
          avatarId,
          customAvatar,
          ready: true,
          ws
        });
        clientToRoom.set(playerId, code);
        if (isCoopReconnect) {
          if (room2.disconnectTimer) {
            clearTimeout(room2.disconnectTimer);
            room2.disconnectTimer = void 0;
          }
          room2.pausedForReconnect = false;
          room2.disconnectedSlots.clear();
          const serialized2 = serializeRoom(room2);
          sendJson(ws, { type: "ROOM_JOINED", room: serialized2, playerId, reconnectToken });
          broadcastToRoom(room2, { type: "COOP_PAUSED", paused: false });
          broadcastToRoom(room2, {
            type: "PARTNER_RECONNECTED",
            room: serialized2,
            wave: room2.currentWave,
            seed: room2.currentSeed
          });
          const hostPlayer = room2.players.get(room2.hostId);
          if (hostPlayer && hostPlayer.id !== playerId) {
            sendJson(hostPlayer.ws, {
              type: "SYNC_REQUEST",
              wave: room2.currentWave,
              reason: "partner_reconnected"
            });
          }
          return;
        }
        const serialized = serializeRoom(room2);
        sendJson(ws, { type: "ROOM_JOINED", room: serialized, playerId, reconnectToken });
        broadcastToRoom(room2, { type: "ROOM_UPDATE", room: serialized }, playerId);
        if (room2.players.size === 2) {
          room2.status = "playing";
          room2.currentWave = 1;
          room2.currentSeed = Math.floor(Math.random() * 1e6);
          room2.pausedForReconnect = false;
          resetPerRoomBarriers(room2);
          broadcastToRoom(room2, {
            type: "GAME_START",
            room: serializeRoom(room2),
            seed: room2.currentSeed
          });
          if (room2.mode === "coop_online") {
            scheduleRoomReadyFallback(room2, room2.currentWave);
          }
        }
        return;
      }
      if (type === "LEAVE_ROOM") {
        removePlayerFromCurrentRoom(playerId, true);
        return;
      }
      const roomCode = clientToRoom.get(playerId);
      if (!roomCode) return;
      const room = rooms.get(roomCode);
      if (!room) return;
      if (type === "PLAYER_SYNC" && msg.player && typeof msg.player === "object") {
        const p = msg.player;
        const compact = {
          id: playerId,
          x: Math.round((Number(p.x) || 0) * 10) / 10,
          y: Math.round((Number(p.y) || 0) * 10) / 10,
          vx: Math.round((Number(p.vx) || 0) * 10) / 10,
          vy: Math.round((Number(p.vy) || 0) * 10) / 10,
          hp: Math.round(Number(p.hp) || 0),
          maxHp: Math.round(Number(p.maxHp) || 100),
          mana: Math.round(Number(p.mana) || 0),
          shieldUntil: Number(p.shieldUntil) || 0,
          facingAngle: Math.round((Number(p.facingAngle) || 0) * 100) / 100,
          wave: Number(p.wave) || room.currentWave,
          atPortal: Boolean(p.atPortal),
          downedUntil: Number(p.downedUntil) || 0
        };
        if (typeof p.name === "string") compact.name = p.name.slice(0, 18);
        if (typeof p.wandId === "string") compact.wandId = p.wandId.slice(0, 32);
        if (typeof p.avatarId === "string") compact.avatarId = p.avatarId.slice(0, 32);
        broadcastToRoom(room, { type: "PLAYER_SYNC", player: compact }, playerId);
        return;
      }
      if (type === "SPELL_CAST") {
        broadcastToRoom(
          room,
          {
            type: "SPELL_CAST",
            casterId: playerId,
            spellId: msg.spellId,
            originX: Math.round((Number(msg.originX) || 0) * 10) / 10,
            originY: Math.round((Number(msg.originY) || 0) * 10) / 10,
            angle: Math.round((Number(msg.angle) || 0) * 100) / 100,
            damage: Math.round(Number(msg.damage) || 15),
            tier: Number(msg.tier) || 0
          },
          playerId
        );
        return;
      }
      if (type === "DAMAGE_APPLIED") {
        broadcastToRoom(
          room,
          {
            type: "DAMAGE_APPLIED",
            targetId: String(msg.targetId || ""),
            amount: Number(msg.amount) || 0,
            sourceId: playerId
          },
          playerId
        );
        return;
      }
      if (room.mode === "coop_online") {
        if (type === "ROOM_READY") {
          const wave = Number(msg.wave) || 0;
          if (wave !== room.currentWave) return;
          room.roomReadyIds.add(playerId);
          broadcastToRoom(room, {
            type: "ROOM_READY",
            wave: room.currentWave,
            readyIds: Array.from(room.roomReadyIds)
          });
          if (room.roomReadyIds.size >= room.players.size && room.players.size >= 2) {
            if (room.roomReadyTimer) {
              clearTimeout(room.roomReadyTimer);
              room.roomReadyTimer = void 0;
            }
            broadcastToRoom(room, {
              type: "ROOM_COMBAT_START",
              wave: room.currentWave
            });
          }
          return;
        }
        if (type === "BOSS_INTRO_DONE") {
          const wave = Number(msg.wave) || 0;
          if (wave !== room.currentWave) return;
          room.bossIntroDoneIds.add(playerId);
          broadcastToRoom(room, {
            type: "BOSS_INTRO_DONE",
            wave: room.currentWave,
            doneIds: Array.from(room.bossIntroDoneIds)
          });
          if (room.bossIntroDoneIds.size >= room.players.size && room.players.size >= 2) {
            if (room.bossIntroTimer) {
              clearTimeout(room.bossIntroTimer);
              room.bossIntroTimer = void 0;
            }
            broadcastToRoom(room, {
              type: "BOSS_INTRO_COMPLETE",
              wave: room.currentWave
            });
          }
          return;
        }
        if (type === "RUNE_CHOICE_DONE") {
          const wave = Number(msg.wave) || 0;
          if (wave !== room.currentWave) return;
          room.runeChoiceDoneIds.add(playerId);
          broadcastToRoom(room, {
            type: "RUNE_CHOICE_STATUS",
            wave: room.currentWave,
            doneIds: Array.from(room.runeChoiceDoneIds)
          });
          if (room.runeChoiceDoneIds.size >= room.players.size && room.players.size >= 2) {
            if (room.runeChoiceTimer) {
              clearTimeout(room.runeChoiceTimer);
              room.runeChoiceTimer = void 0;
            }
            broadcastToRoom(room, {
              type: "RUNE_CHOICE_COMPLETE",
              wave: room.currentWave
            });
          } else if (!room.runeChoiceTimer) {
            const targetWave = room.currentWave;
            room.runeChoiceTimer = setTimeout(() => {
              room.runeChoiceTimer = void 0;
              if (room.status === "playing" && room.currentWave === targetWave) {
                broadcastToRoom(room, {
                  type: "RUNE_CHOICE_COMPLETE",
                  wave: targetWave
                });
              }
            }, RUNE_CHOICE_FALLBACK_MS);
          }
          return;
        }
        if (type === "SYNC_REQUEST") {
          const wave = Number(msg.wave) || room.currentWave;
          if (playerId !== room.hostId) {
            const hostPlayer = room.players.get(room.hostId);
            if (hostPlayer) {
              sendJson(hostPlayer.ws, {
                type: "SYNC_REQUEST",
                wave,
                reason: typeof msg.reason === "string" ? msg.reason.slice(0, 32) : "hash_mismatch"
              });
            }
          }
          return;
        }
        if (type === "ENEMIES_SYNC") {
          if (playerId === room.hostId && Number(msg.wave) === room.currentWave) {
            const rawEnemies = Array.isArray(msg.enemies) ? msg.enemies.slice(0, MAX_ENEMIES_IN_SYNC) : [];
            const sanitizedEnemies = rawEnemies.map(sanitizeEnemySnapshot).filter((item) => item !== null);
            const removedIds = Array.isArray(msg.removedIds) ? msg.removedIds.slice(0, 32).map((id) => String(id).slice(0, 48)) : void 0;
            broadcastToRoom(
              room,
              {
                type: "ENEMIES_SYNC",
                wave: room.currentWave,
                gateOpen: Boolean(msg.gateOpen),
                full: Boolean(msg.full),
                removedIds: removedIds && removedIds.length > 0 ? removedIds : void 0,
                stateHash: typeof msg.stateHash === "string" ? msg.stateHash.slice(0, 32) : void 0,
                enemies: sanitizedEnemies
              },
              playerId
            );
          }
          return;
        }
        if (type === "ENEMY_SHOOT") {
          if (playerId === room.hostId && Number(msg.wave) === room.currentWave) {
            broadcastToRoom(
              room,
              {
                type: "ENEMY_SHOOT",
                wave: room.currentWave,
                x: Math.round((Number(msg.x) || 0) * 10) / 10,
                y: Math.round((Number(msg.y) || 0) * 10) / 10,
                vx: Math.round((Number(msg.vx) || 0) * 10) / 10,
                vy: Math.round((Number(msg.vy) || 0) * 10) / 10,
                radius: Number(msg.radius) || 6.5,
                damage: Number(msg.damage) || 8,
                color: String(msg.color || "#F43F5E").slice(0, 20),
                spellKind: msg.spellKind === "boss_orb" ? "boss_orb" : "enemy_bolt"
              },
              playerId
            );
          }
          return;
        }
        if (type === "ENEMY_HIT") {
          if (Number(msg.wave) === room.currentWave && playerId !== room.hostId) {
            const hostPlayer = room.players.get(room.hostId);
            if (hostPlayer) {
              sendJson(hostPlayer.ws, {
                type: "ENEMY_HIT",
                wave: room.currentWave,
                enemyId: String(msg.enemyId || "").slice(0, 48),
                damage: Math.max(0, Number(msg.damage) || 0),
                spellId: msg.spellId || "basic",
                burnMs: msg.burnMs ? Number(msg.burnMs) : void 0,
                knockbackDist: msg.knockbackDist ? Number(msg.knockbackDist) : void 0,
                casterX: Math.round((Number(msg.casterX) || 0) * 10) / 10,
                casterY: Math.round((Number(msg.casterY) || 0) * 10) / 10,
                isCrit: Boolean(msg.isCrit)
              });
            }
          }
          return;
        }
        if (type === "LOOT_SPAWN") {
          if (playerId === room.hostId && Number(msg.wave) === room.currentWave) {
            broadcastToRoom(
              room,
              {
                type: "LOOT_SPAWN",
                wave: room.currentWave,
                loots: Array.isArray(msg.loots) ? msg.loots.slice(0, 24) : []
              },
              playerId
            );
          }
          return;
        }
        if (type === "LOOT_PICKUP") {
          const lootId = String(msg.lootId || "").slice(0, 48);
          if (lootId && Number(msg.wave) === room.currentWave && !room.pickedLootIds.has(lootId)) {
            room.pickedLootIds.add(lootId);
            broadcastToRoom(room, {
              type: "LOOT_PICKUP",
              wave: room.currentWave,
              lootId,
              pickerId: playerId
            });
          }
          return;
        }
        if (type === "COOP_PARTY_XP") {
          if (playerId === room.hostId) {
            broadcastToRoom(
              room,
              {
                type: "COOP_PARTY_XP",
                xp: Number(msg.xp) || 0,
                level: Number(msg.level) || 1,
                xpToNext: Number(msg.xpToNext) || 110
              },
              playerId
            );
          }
          return;
        }
        if (type === "COOP_REVIVE") {
          broadcastToRoom(room, {
            type: "COOP_REVIVE",
            targetId: String(msg.targetId || ""),
            reviverId: playerId,
            hpPct: Number(msg.hpPct) || 0.4
          });
          return;
        }
        if (type === "PATRONUS_CAST") {
          broadcastToRoom(
            room,
            {
              type: "PATRONUS_CAST",
              casterId: playerId,
              patronusId: String(msg.patronusId || "stag").slice(0, 24),
              x: Math.round((Number(msg.x) || 0) * 10) / 10,
              y: Math.round((Number(msg.y) || 0) * 10) / 10,
              tier: Number(msg.tier) || 1,
              evolution: msg.evolution === "guardian" || msg.evolution === "blade" ? msg.evolution : null
            },
            playerId
          );
          return;
        }
        if (type === "PORTAL_READY") {
          if (Number(msg.wave) !== room.currentWave) return;
          if (msg.ready) {
            room.portalReadyIds.add(playerId);
          } else {
            room.portalReadyIds.delete(playerId);
          }
          broadcastToRoom(room, { type: "ROOM_UPDATE", room: serializeRoom(room) });
          if (room.portalReadyIds.size >= 2 && room.players.size === 2 && !room.pausedForReconnect) {
            room.currentWave += 1;
            room.currentSeed = Math.floor(Math.random() * 1e6);
            resetPerRoomBarriers(room);
            broadcastToRoom(room, {
              type: "ENTER_ROOM",
              wave: room.currentWave,
              seed: room.currentSeed
            });
            scheduleRoomReadyFallback(room, room.currentWave);
            if (room.currentWave % 10 === 0) {
              scheduleBossIntroFallback(room, room.currentWave);
            }
          }
          return;
        }
      }
      if (type === "MATCH_OVER") {
        room.status = "finished";
        clearRoomTimers(room);
        room.pausedForReconnect = false;
        broadcastToRoom(room, {
          type: "MATCH_OVER",
          winnerId: String(msg.winnerId || ""),
          reason: String(msg.reason || "Konec duelu")
        });
        return;
      }
      if (type === "REMATCH") {
        if (room.players.size === 2) {
          room.status = "playing";
          room.currentWave = 1;
          room.currentSeed = Math.floor(Math.random() * 1e6);
          room.pausedForReconnect = false;
          room.disconnectedSlots.clear();
          resetPerRoomBarriers(room);
          broadcastToRoom(room, {
            type: "GAME_START",
            room: serializeRoom(room),
            seed: room.currentSeed
          });
          if (room.mode === "coop_online") {
            scheduleRoomReadyFallback(room, room.currentWave);
          }
        }
      }
    });
    ws.on("close", () => {
      removePlayerFromCurrentRoom(playerId, false);
    });
  });
  // =========================================================================
  // ONLINE LEADERBOARD API (GET /api/leaderboard & POST /api/leaderboard/submit)
  // =========================================================================
  const LEADERBOARD_FILE = path.join(os.tmpdir(), "stiny-runy-leaderboard.json");
  const VALID_HOUSES = new Set(["kotliky", "svicny", "lektvary", "sovy"]);
  const leaderboardMap = new Map();

  try {
    if (fs.existsSync(LEADERBOARD_FILE)) {
      const saved = JSON.parse(fs.readFileSync(LEADERBOARD_FILE, "utf8"));
      if (Array.isArray(saved)) {
        for (const item of saved) {
          if (item && typeof item.id === "string") {
            leaderboardMap.set(item.id, item);
          }
        }
      }
    }
  } catch {
    // Ignore transient file read errors on cold start
  }

  let leaderboardSaveTimer = null;
  function scheduleLeaderboardSave() {
    if (leaderboardSaveTimer) return;
    leaderboardSaveTimer = setTimeout(() => {
      leaderboardSaveTimer = null;
      try {
        fs.writeFileSync(
          LEADERBOARD_FILE,
          JSON.stringify(Array.from(leaderboardMap.values())),
          "utf8"
        );
      } catch {
        // Ignore filesystem persistence errors on ephemeral containers
      }
    }, 1500);
  }

  app.post("/api/leaderboard/submit", (req, res) => {
    const body = req.body && typeof req.body === "object" ? req.body : {};
    const rawId = typeof body.playerId === "string" ? body.playerId.trim().slice(0, 64) : "";
    if (!rawId) {
      res.status(400).json({ ok: false, error: "Missing playerId" });
      return;
    }

    const name =
      typeof body.name === "string" && body.name.trim()
        ? body.name.trim().slice(0, 24)
        : "Kouzelník";
    const house = VALID_HOUSES.has(body.house) ? body.house : "kotliky";
    const clampInt = (v, min, max) => {
      const n = Math.floor(Number(v) || 0);
      return Math.max(min, Math.min(max, n));
    };

    const level = clampInt(body.level, 1, 80);
    const deepestRoom = clampInt(body.deepestRoom, 0, 999);
    const bossesDefeated = clampInt(body.bossesDefeated, 0, 99999);
    const towerBestFloor = clampInt(body.towerBestFloor, 0, 9999);
    const prestigeLevel = clampInt(body.prestigeLevel, 0, 999);
    const rawFastest =
      body.fastestAreaSec !== null && body.fastestAreaSec !== undefined
        ? Number(body.fastestAreaSec)
        : null;
    const fastestAreaSec =
      rawFastest !== null && Number.isFinite(rawFastest) && rawFastest >= 10 && rawFastest <= 99999
        ? Math.round(rawFastest)
        : null;

    const existing = leaderboardMap.get(rawId);
    const mergedFastest =
      existing?.fastestAreaSec != null && fastestAreaSec != null
        ? Math.min(existing.fastestAreaSec, fastestAreaSec)
        : fastestAreaSec ?? existing?.fastestAreaSec ?? null;

    const record = {
      id: rawId,
      name,
      house,
      level: Math.max(level, existing?.level || 1),
      deepestRoom: Math.max(deepestRoom, existing?.deepestRoom || 0),
      bossesDefeated: Math.max(bossesDefeated, existing?.bossesDefeated || 0),
      fastestAreaSec: mergedFastest,
      towerBestFloor: Math.max(towerBestFloor, existing?.towerBestFloor || 0),
      prestigeLevel: Math.max(prestigeLevel, existing?.prestigeLevel || 0),
      updatedAt: Date.now()
    };

    leaderboardMap.set(rawId, record);

    // Keep top 500 entries by combined score to bound memory
    if (leaderboardMap.size > 500) {
      const sorted = Array.from(leaderboardMap.values()).sort(
        (a, b) =>
          b.deepestRoom * 100 +
          b.level * 10 +
          b.bossesDefeated -
          (a.deepestRoom * 100 + a.level * 10 + a.bossesDefeated)
      );
      leaderboardMap.clear();
      for (const rec of sorted.slice(0, 500)) {
        leaderboardMap.set(rec.id, rec);
      }
    }

    scheduleLeaderboardSave();
    res.json({ ok: true, entry: record, totalPlayers: leaderboardMap.size });
  });

  app.get("/api/leaderboard", (_req, res) => {
    const weekAgo = Date.now() - 7 * 24 * 60 * 60 * 1000;
    const entries = Array.from(leaderboardMap.values()).map((rec) => ({
      id: rec.id,
      name: rec.name,
      house: rec.house,
      level: rec.level,
      deepestRoom: rec.deepestRoom,
      bossesDefeated: rec.bossesDefeated,
      fastestAreaSec: rec.fastestAreaSec,
      towerBestFloor: rec.towerBestFloor,
      prestigeLevel: rec.prestigeLevel,
      isFriend: false,
      isWeeklyActive: (rec.updatedAt || 0) >= weekAgo,
      updatedAt: rec.updatedAt || 0
    }));
    res.json({
      ok: true,
      count: entries.length,
      updatedAt: Date.now(),
      entries
    });
  });

  app.get("/", (_req, res) => {
    res.json({
      ok: true,
      service: "Stiny Runy Multiplayer Server",
      wsPath: "/ws",
      activeRooms: rooms.size,
      connectedSockets: wss.clients.size,
      leaderboardPlayers: leaderboardMap.size
    });
  });
  const PORT = Number(process.env.PORT) || 3e3;
  server.listen(PORT, "0.0.0.0", () => {
    console.log(`Stiny Runy Multiplayer Server listening on http://0.0.0.0:${PORT}`);
  });
}
startServer();
