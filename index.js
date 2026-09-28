require('dotenv').config();
const express = require('express');
const { default: makeWASocket, DisconnectReason, BufferJSON, initAuthCreds, proto } = require('@whiskeysockets/baileys');
const cron = require('node-cron');
const QRCode = require('qrcode');
const { Pool } = require('pg');
const cors = require('cors');

const { initializeApp, cert } = require('firebase-admin/app');
const { getFirestore } = require('firebase-admin/firestore');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;

// Chave de segurança
const API_KEY = process.env.BOT_API_KEY || 'gestor-pelada-secreto-123';

function requireApiKey(req, res, next) {
    const key = req.headers['x-api-key'] || req.body.apiKey || req.query.apiKey;
    if (key !== API_KEY) {
        return res.status(401).json({ erro: 'Acesso negado. Chave da API inválida.' });
    }
    next();
}

// =========================================================================
// INICIALIZAÇÃO FIREBASE ADMIN
// =========================================================================
const APP_ID = 'meu-pelada-manager';
const firebaseBase64 = process.env.FIREBASE_CREDENTIALS_BASE64;
let db;

try {
    if (firebaseBase64) {
        const decodedKey = Buffer.from(firebaseBase64, 'base64').toString('utf-8');
        const serviceAccount = JSON.parse(decodedKey);
        const fbApp = initializeApp({ credential: cert(serviceAccount) });
        db = getFirestore(fbApp);
        console.log("✅ Firebase Admin conectado com sucesso!");
    }
} catch (error) {
    console.error("❌ Erro ao inicializar o Firebase:", error.message);
}

// =========================================================================
// BANCO DE DADOS NEON (POSTGRESQL) - PROTEÇÃO CONTRA SOBRECARGA
// =========================================================================
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false }
});

async function initDB() {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS whatsapp_auth (
            id VARCHAR(255) PRIMARY KEY,
            data TEXT NOT NULL
        );
    `);
}

async function usePostgresAuthState(peladaId) {
    await initDB();

    const writeData = async (data, id) => {
        const json = JSON.stringify(data, BufferJSON.replacer);
        const dbId = `${peladaId}_${id}`;
        await pool.query(
            `INSERT INTO whatsapp_auth (id, data) VALUES ($1, $2)
             ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data;`,
            [dbId, json]
        );
    };

    const readData = async (id) => {
        try {
            const dbId = `${peladaId}_${id}`;
            const res = await pool.query(`SELECT data FROM whatsapp_auth WHERE id = $1;`, [dbId]);
            if (res.rows.length > 0) {
                return JSON.parse(res.rows[0].data, BufferJSON.reviver);
            }
        } catch (error) {
            return null;
        }
        return null;
    };

    const removeData = async (id) => {
        const dbId = `${peladaId}_${id}`;
        await pool.query(`DELETE FROM whatsapp_auth WHERE id = $1;`, [dbId]);
    };

    const creds = (await readData('creds')) || initAuthCreds();

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    await Promise.all(
                        ids.map(async (id) => {
                            let value = await readData(`${type}-${id}`);
                            if (type === 'app-state-sync-key' && value) {
                                value = proto.Message.AppStateSyncKeyData.fromObject(value);
                            }
                            data[id] = value;
                        })
                    );
                    return data;
                },
                set: async (data) => {
                    // CORREÇÃO: Usando loop sequencial no lugar de Promise.all
                    // Impede que o banco Neon limite as conexões e derrube a sessão do WhatsApp
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const key = `${category}-${id}`;
                            if (value) {
                                await writeData(value, key);
                            } else {
                                await removeData(key);
                            }
                        }
                    }
                }
            }
        },
        saveCreds: () => writeData(creds, 'creds')
    };
}

// =========================================================================
// GERENCIADOR DE MÚLTIPLAS CONEXÕES E QR CODES
// =========================================================================
const activeSockets = new Map();
const connectionLocks = new Map();
const currentQrCodes = new Map();

async function ensureConnection(peladaId) {
    if (!peladaId) return { status: 'error' };

    // 1. Já está conectado?
    if (activeSockets.has(peladaId)) {
        return { status: 'connected', sock: activeSockets.get(peladaId) };
    }

    // 2. Já gerou um QR Code recente e está esperando leitura?
    if (currentQrCodes.has(peladaId) && !connectionLocks.has(peladaId)) {
        return { status: 'qr', qrUrl: currentQrCodes.get(peladaId) };
    }

    // 3. Se uma conexão já está sendo processada, apenas aguarde
    if (connectionLocks.has(peladaId)) {
        await connectionLocks.get(peladaId);
        if (activeSockets.has(peladaId)) return { status: 'connected', sock: activeSockets.get(peladaId) };
        if (currentQrCodes.has(peladaId)) return { status: 'qr', qrUrl: currentQrCodes.get(peladaId) };
        return { status: 'disconnected' };
    }

    // 4. Nenhuma conexão ou QR, vamos iniciar o Baileys!
    let resolveLock;
    const lockPromise = new Promise(res => { resolveLock = res; });
    connectionLocks.set(peladaId, lockPromise);

    console.log(`🔄 [${peladaId}] Iniciando processo de conexão...`);
    const { state, saveCreds } = await usePostgresAuthState(peladaId);

    const sock = makeWASocket({
        auth: state,
        printQRInTerminal: false,
        syncFullHistory: false, // Menos requisições pro banco
        markOnlineOnConnect: false,
        browser: ['Gestor Pelada', 'Desktop', '2.0.0'],
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            console.log(`✅ [${peladaId}] QR Code atualizado.`);
            try {
                const url = await QRCode.toDataURL(qr);
                currentQrCodes.set(peladaId, url);
                resolveLock(); // Libera a trava para o React pegar o QR
            } catch (e) {
                resolveLock();
            }
        }

        if (connection === 'close') {
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            const isIntentional = (statusCode === undefined || statusCode === 1000);
            
            activeSockets.delete(peladaId);
            currentQrCodes.delete(peladaId);
            
            if (statusCode === DisconnectReason.loggedOut) {
                console.log(`🚨 [${peladaId}] Desconectado no celular! Apagando dados antigos...`);
                await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
            } else if (!isIntentional) {
                console.log(`⚠️ [${peladaId}] Conexão caiu (Código: ${statusCode}). O bot tentará religar no próximo ping.`);
            } else {
                console.log(`💤 [${peladaId}] MODO FANTASMA: Desconectado com sucesso para não prender celular.`);
            }
            
            resolveLock(); // Evita que a promessa fique travada pra sempre
            connectionLocks.delete(peladaId);
            
        } else if (connection === 'open') {
            console.log(`✅ [${peladaId}] Conectado com sucesso no WhatsApp!`);
            currentQrCodes.delete(peladaId);
            activeSockets.set(peladaId, sock);
            
            sock.sendPresenceUpdate('unavailable');
            resolveLock();
            connectionLocks.delete(peladaId);
        }
    });

    await lockPromise;

    if (activeSockets.has(peladaId)) return { status: 'connected', sock };
    if (currentQrCodes.has(peladaId)) return { status: 'qr', qrUrl: currentQrCodes.get(peladaId) };
    return { status: 'disconnected' };
}

async function sleepConnection(peladaId) {
    setTimeout(() => {
        if (activeSockets.has(peladaId)) {
            activeSockets.get(peladaId).end(undefined);
            activeSockets.delete(peladaId);
            console.log(`👻 MODO FANTASMA: Pelada [${peladaId}] colocada para dormir.`);
        }
    }, 15000);
}

// =========================================================================
// ROTAS DA API
// =========================================================================
app.post('/api/bot/connect/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const result = await ensureConnection(peladaId);
    
    if (result.status === 'qr') {
        res.json({ status: 'qr', qrUrl: result.qrUrl });
    } else if (result.status === 'connected') {
        res.json({ status: 'connected' });
        sleepConnection(peladaId);
    } else {
        res.status(500).json({ status: 'error', mensagem: 'Falha ao gerar QR Code' });
    }
});

app.get('/api/bot/groups/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const result = await ensureConnection(peladaId);
    
    if (result.status !== 'connected' || !result.sock) {
        return res.status(400).json({ erro: 'WhatsApp não está conectado. Leia o QR Code primeiro.' });
    }

    try {
        const groups = await result.sock.groupFetchAllParticipating();
        const listaGrupos = Object.values(groups).map(g => ({ id: g.id, name: g.subject }));
        sleepConnection(peladaId);
        res.json({ groups: listaGrupos });
    } catch (e) {
        res.status(500).json({ erro: 'Erro ao buscar grupos do WhatsApp' });
    }
});

app.post('/api/bot/disconnect/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    if (activeSockets.has(peladaId)) {
        activeSockets.get(peladaId).end(undefined);
        activeSockets.delete(peladaId);
    }
    await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
    res.json({ status: 'success' });
});

app.post('/api/bot/send/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const { text, groupId } = req.body;
    
    if (!text || !groupId) return res.status(400).json({ erro: 'Faltam dados.' });

    const result = await ensureConnection(peladaId);
    if (result.status !== 'connected' || !result.sock) {
        return res.status(400).json({ erro: 'WhatsApp não está logado.' });
    }

    try {
        await result.sock.sendMessage(groupId, { text });
        sleepConnection(peladaId);
        res.json({ status: 'success' });
    } catch (e) {
        res.status(500).json({ erro: 'Falha ao enviar mensagem.' });
    }
});

// =========================================================================
// INICIALIZAÇÃO
// =========================================================================
app.listen(PORT, () => {
    console.log(`🚀 Servidor BOT Multi-Sessão rodando na porta ${PORT}`);
});
