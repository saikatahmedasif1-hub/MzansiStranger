const path = require('path');
// server.js — Node.js + Express + Socket.IO Ephemeral Matchmaking Server (South Africa)
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" } });
app.use(express.static("public"));
const waitingQueue = [];
const activeRooms = new Map();
const blockedPairs = new Set(); // In-memory session blocklist (no chat logs stored)
function canMatch(a, b) {
if (a.id === b.id) return false;
if (blockedPairs.has(`${a.ip}:${b.ip}`) || blockedPairs.has(`${b.ip}:${a.ip}`)) return false;
if (a.sameProvinceOnly && a.province !== b.province) return false;
if (b.sameProvinceOnly && a.province !== b.province) return false;
return true;
}
io.on("connection"
, (socket) => {
const clientIp = socket.handshake.headers["x-forwarded-for"] || socket.handshake.address;
socket.on("join
_queue"
, ({ province, sameProvinceOnly, interests }) => {
leaveCurrentRoom(socket);
const entry = {
id: socket.id,
ip: clientIp,
province: province || "South Africa"
,
sameProvinceOnly: Boolean(sameProvinceOnly),
interests: Array.isArray(interests) ? interests.slice(0, 5) : []
};
const matchIdx = waitingQueue.findIndex((peer) => canMatch(entry, peer));
if (matchIdx !== -1) {
const partner = waitingQueue.splice(matchIdx, 1)[0];
const roomId =
`
room
_
${socket.id}_
${partner.id}`
;
socket.join(roomId);
io.sockets.sockets.get(partner.id)?.join(roomId);
activeRooms.set(socket.id, { roomId, partnerId: partner.id, partnerIp: partner.ip });
activeRooms.set(partner.id, { roomId, partnerId: socket.id, partnerIp: entry.ip });
io.to(socket.id).emit("matched"
, { roomId, partnerProvince: partner.province });
io.to(partner.id).emit("matched"
, { roomId, partnerProvince: entry.province });
} else {
waitingQueue.push(entry);
socket.emit("waiting");
}
});
socket.on("chat
_
message"
, (text) => {
const room = activeRooms.get(socket.id);
if (!room || typeof text !== "string") return;
const clean = text.trim().slice(0, 1000);
if (!clean) return;
// Ephemeral relay only: never written to disk or database
socket.to(room.roomId).emit("chat
_
message"
, { text: clean, ts: Date.now() });
});
socket.on("typing"
, (isTyping) => {
const room = activeRooms.get(socket.id);
if (room) socket.to(room.roomId).emit("typing"
, Boolean(isTyping));
});
socket.on("report
_partner"
, () => {
const room = activeRooms.get(socket.id);
if (room) {
blockedPairs.add(`${clientIp}:${room.partnerIp}`);
leaveCurrentRoom(socket, true);
}
});
socket.on("disconnect"
, () => {
const qIdx = waitingQueue.findIndex((u) => u.id === socket.id);
if (qIdx !== -1) waitingQueue.splice(qIdx, 1);
leaveCurrentRoom(socket);
});
});
function leaveCurrentRoom(socket, reported = false) {
const room = activeRooms.get(socket.id);
if (!room) return;
socket.to(room.roomId).emit("partner
_
left"
, { reported });
activeRooms.delete(socket.id);
activeRooms.delete(room.partnerId);
socket.leave(room.roomId);
}
server.listen(process.env.PORT || 3000, () => {
console.log("MzansiStranger running on port 3000 (SAST)");});
