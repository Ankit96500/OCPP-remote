import express from "express";
import http from "http";
import { WebSocketServer } from "ws";
import { Server as SocketIOServer } from "socket.io";

// -------------------
// 1️⃣ FRONTEND SERVER (Socket.IO)
// -------------------
const app = express();
const frontendServer = http.createServer(app);
const io = new SocketIOServer(frontendServer, { cors: { origin: "*" } });

const FRONTEND_PORT = 3000;

// Serve dashboard
app.get("/", (req, res) => {
    res.sendFile(process.cwd() + "/frontend.html");
});

frontendServer.listen(FRONTEND_PORT, () => {
    console.log(`💻 Frontend running on http://localhost:${FRONTEND_PORT}`);
});

// -------------------
// 2️⃣ OCPP SERVER (Pure WebSocket)
// -------------------
const ocppServer = http.createServer();
const wss = new WebSocketServer({ server: ocppServer });
const OCPP_PORT = 5000;

let chargerSockets = new Map(); // Map<chargerId, ws>

// Handle charger connections
wss.on("connection", (ws, req) => {
    const chargerId = req.url.split("/").pop();
    console.log(`🔌 Charger connected: ${chargerId}`);
    chargerSockets.set(chargerId, ws);
    io.emit("log", `✅ Charger connected: ${chargerId}`);

    ws.on("message", (msg) => {
        const data = msg.toString();
        console.log(`📩 From ${chargerId}: ${data}`);
        io.emit("log", `📩 From ${chargerId}: ${data}`);

        try {
            const [type, uid, action, payload] = JSON.parse(data);

            // Handle OCPP messages
            switch (action) {
                case "BootNotification":
                    ws.send(JSON.stringify([3, uid, {
                        status: "Accepted",
                        currentTime: new Date().toISOString(),
                        interval: 60
                    }]));
                    io.emit("log", () => {

                        `✅ BootNotification Accepted (${chargerId})   Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;

                case "Heartbeat":
                    ws.send(JSON.stringify([3, uid, {
                        currentTime: new Date().toISOString()
                    }]));
                    io.emit("log", () => {
                        `💓 Heartbeat from ${chargerId} Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;

                case "StartTransaction":
                    ws.send(JSON.stringify([3, uid, {
                        idTagInfo: { status: "Accepted" },
                        transactionId: 1
                    }]));
                    io.emit("log", () => {
                        `⚡ StartTransaction acknowledged (${chargerId})   Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;

                case "StopTransaction":
                    ws.send(JSON.stringify([3, uid, {
                        idTagInfo: { status: "Accepted" }
                    }]));
                    io.emit("log", () => {
                        `🛑 StopTransaction acknowledged (${chargerId})   Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;

                case "StatusNotification":
                    ws.send(JSON.stringify([3, uid, {
                        connectorId: 1,
                        errorCode: "NoError",
                        status: "Available"
                    }]));
                    io.emit("log", () => {
                        `⚡ StatusNotification sent (${chargerId})   Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;

                case "MeterValues":
                    ws.send(JSON.stringify([3, uid, {
                        connectorId: 1,
                        meterValue: [
                            { timestamp: new Date().toISOString(), sampledValue: { unit: "W", value: 0 } }
                        ]
                    }]));
                    io.emit("log", () => {
                        `⚡ MeterValues sent (${chargerId})   Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;
                case "Authorize":
                    ws.send(JSON.stringify([3, uid, {
                        idTagInfo: { status: "Accepted" }
                    }]));
                    io.emit("log", () => {
                        `⚡ Authorize sent (${chargerId})   Type: ${type}   UID: ${uid}   Action: ${action}   Payload: ${JSON.stringify(payload)}`
                    });
                    break;

                default:
                    io.emit("log", `⚠️ Unhandled action: ${action}`);
            }
        } catch (err) {
            console.log("⚠️ Invalid OCPP message:", err.message);
        }
    });

    ws.on("close", () => {
        console.log(`❌ Charger disconnected: ${chargerId}`);
        chargerSockets.delete(chargerId);
        io.emit("log", `❌ Charger disconnected: ${chargerId}`);
    });
});

ocppServer.listen(OCPP_PORT, () => {
    console.log(`🚀 OCPP Server listening on ws://localhost:${OCPP_PORT}/ocpp/{chargerId}`);
});

// -------------------
// 3️⃣ FRONTEND → OCPP CONTROL
// -------------------
io.on("connection", (socket) => {
    console.log("🌐 Frontend connected");

    socket.on("remoteStart", (chargerId) => {
        const ws = chargerSockets.get(chargerId);
        if (ws) {
            const uid = "uuid-" + Math.random().toString(36).substring(2, 10);
            const msg = [2, uid, "RemoteStartTransaction", { idTag: "TEST123" }];
            ws.send(JSON.stringify(msg));
            console.log(`⚡ Sent RemoteStartTransaction → ${chargerId}`);
            io.emit("log", `⚡ Sent RemoteStartTransaction → ${chargerId}`);
        } else {
            io.emit("log", `⚠️ Charger ${chargerId} not connected`);
        }
    });

    socket.on("remoteStop", (chargerId) => {
        const ws = chargerSockets.get(chargerId);
        if (ws) {
            const uid = "uuid-" + Math.random().toString(36).substring(2, 10);
            const msg = [2, uid, "RemoteStopTransaction", { transactionId: 1 }];
            ws.send(JSON.stringify(msg));
            console.log(`🛑 Sent RemoteStopTransaction → ${chargerId}`);
            io.emit("log", `🛑 Sent RemoteStopTransaction → ${chargerId}`);
        } else {
            io.emit("log", `⚠️ Charger ${chargerId} not connected`);
        }
    });

    socket.on("remoteReset",(chargerId)=>{
        const ws = chargerSockets.get(chargerId);
        if(ws){
            const uid = "uuid-" + Math.random().toString(36).substring(2, 10);
            const msg = [2, uid, "RemoteReset", {}];
            ws.send(JSON.stringify(msg));
            console.log(`🛑 Sent RemoteReset → ${chargerId}`);
            io.emit("log", `🛑 Sent RemoteReset → ${chargerId}`);
        }else{
            io.emit("log", `⚠️ Charger ${chargerId} not connected`);
        }
    });

});

/*
ngrok http --bind-tls=false 5000	Insecure WS tunnel	⚠️ Local non-TLS chargers
ngrok --bind-all http 5000	LAN-only access	🧪 Offline local testing


*/

