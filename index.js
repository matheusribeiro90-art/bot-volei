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

// Chave de segurança para o App React conversar com o Bot (Coloque no seu .env do Render)
const API_KEY = process.env.BOT_API_KEY || 'gestor-pelada-secreto-123';

// =========================================================================
// MIDDLEWARE DE SEGURANÇA
// =========================================================================
function requireApiKey(req, res, next) {
    const key = req.headers['x-api-key'] || req.body.apiKey || req.query.apiKey;
    if (key !== API_KEY) {
        return res.status(401).json({ erro: 'Acesso negado. Chave da API inválida.' });
    }
    next();
}

// =========================================================================
// INICIALIZAÇÃO FIREBASE ADMIN (Para ler todas as peladas do banco)
// =========================================================================
const APP_ID = 'meu-pelada-manager';
const firebaseBase64 = process.env.FIREBASE_CREDENTIALS_BASE64;
let db;

try {
    if (!firebaseBase64) {
        console.error("⚠️ Variável FIREBASE_CREDENTIALS_BASE64 não encontrada!");
    } else {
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
// BANCO DE DADOS NEON (POSTGRESQL) - MULTI-SESSÃO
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

// A mágica: passamos o peladaId para que as chaves fiquem salvas como "123_creds", "456_creds"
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
                    const tasks = [];
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const key = `${category}-${id}`;
                            if (value) {
                                tasks.push(writeData(value, key));
                            } else {
                                tasks.push(removeData(key));
                            }
                        }
                    }
                    await Promise.all(tasks);
                }
            }
        },
        saveCreds: () => writeData(creds, 'creds')
    };
}

// =========================================================================
// GERENCIADOR DE MÚLTIPLAS CONEXÕES (MULTI-TENANT)
// =========================================================================

// Dicionários para guardar a memória do servidor
const activeSockets = new Map();       // Guarda as instâncias do Baileys
const connectionLocks = new Map();     // Guarda a trava de promessa pra evitar duplo-login
const currentQrCodes = new Map();      // Guarda o QR Code atual gerado em Base64

async function ensureConnection(peladaId) {
    if (!peladaId) return null;

    // 1. Se já tem um socket rodando, devolve ele
    if (activeSockets.has(peladaId)) {
        return { status: 'connected', sock: activeSockets.get(peladaId) };
    }

    // 2. Se já existe uma conexão sendo criada, espera ela!
    if (connectionLocks.has(peladaId)) {
        return connectionLocks.get(peladaId);
    }

    // 3. Trava e inicia a criação
    const connectPromise = new Promise(async (resolve) => {
        console.log(`🔄 Iniciando conexão para a Pelada: ${peladaId}`);
        const { state, saveCreds } = await usePostgresAuthState(peladaId);

        const sock = makeWASocket({
            auth: state,
            printQRInTerminal: false,
            syncFullHistory: false,
            markOnlineOnConnect: false,
            browser: ['Gestor Pelada', 'Desktop', '2.0.0'],
        });

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect, qr } = update;

            if (qr) {
                console.log(`✅ [${peladaId}] QR Code gerado.`);
                try {
                    const url = await QRCode.toDataURL(qr);
                    currentQrCodes.set(peladaId, url);
                    resolve({ status: 'qr', qrUrl: url, sock });
                } catch (e) {
                    resolve({ status: 'error', sock: null });
                }
            }

            if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const isIntentional = (statusCode === undefined || statusCode === 1000);
                
                activeSockets.delete(peladaId);
                connectionLocks.delete(peladaId);
                currentQrCodes.delete(peladaId);
                
                if (statusCode === DisconnectReason.loggedOut) {
                    console.log(`🚨 [${peladaId}] Desconectado no celular! Limpando banco de dados...`);
                    await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
                } else if (!isIntentional) {
                    console.log(`⚠️ [${peladaId}] Conexão caiu. O bot vai tentar religar no próximo ping.`);
                } else {
                    console.log(`💤 [${peladaId}] MODO FANTASMA: Fechado intencionalmente para não roubar notificações.`);
                }
                resolve({ status: 'disconnected', sock: null });
                
            } else if (connection === 'open') {
                console.log(`✅ [${peladaId}] Conectado com sucesso!`);
                currentQrCodes.delete(peladaId);
                activeSockets.set(peladaId, sock);
                connectionLocks.delete(peladaId);
                
                sock.sendPresenceUpdate('unavailable');
                resolve({ status: 'connected', sock });
            }
        });
    });

    connectionLocks.set(peladaId, connectPromise);
    return connectPromise;
}

// Coloca o bot para dormir para poupar memória e não prender as notificações do usuário
async function sleepConnection(peladaId) {
    setTimeout(() => {
        if (activeSockets.has(peladaId)) {
            const s = activeSockets.get(peladaId);
            s.end(undefined);
            activeSockets.delete(peladaId);
            console.log(`👻 MODO FANTASMA: Pelada [${peladaId}] dormiu.`);
        }
    }, 15000); // Dá 15 segundos para ele terminar de mandar as mensagens
}

// =========================================================================
// GERADOR DINÂMICO DE TEXTOS (COM EVENTO/CHURRASCO)
// =========================================================================

async function getPeladaPlayers(peladaId) {
    if (!db) return [];
    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/players`).where('peladaId', '==', String(peladaId)).get();
        return snapshot.docs.map(doc => doc.data());
    } catch (e) {
        return [];
    }
}

function obterProximaDataPorDia(gameDayNum) {
    const hoje = new Date();
    const currentDay = hoje.getDay();
    let diasAteProximo = gameDayNum - currentDay;
    if (diasAteProximo <= 0) diasAteProximo += 7;
    
    const proximaData = new Date(hoje);
    proximaData.setDate(hoje.getDate() + diasAteProximo);
    return `${String(proximaData.getDate()).padStart(2, '0')}/${String(proximaData.getMonth() + 1).padStart(2, '0')}`;
}

async function gerarTextoListaSemanal(pelada) {
    const dataJogo = obterProximaDataPorDia(pelada.gameDay !== undefined ? pelada.gameDay : 3);
    const jogadores = await getPeladaPlayers(pelada.id);
    const mensalistas = jogadores.filter(p => p.type === 'mensalista').sort((a,b) => a.name.localeCompare(b.name));
    const isVolley = String(pelada.sport || "futebol") === "volei";

    let texto = `*${pelada.name || "Pelada"} - ${dataJogo}`;
    if (pelada.time) texto += ` - ${pelada.time}`;
    texto += `*\n`;
    
    if (pelada.location || pelada.court) {
        let locStr = pelada.location || "";
        if (pelada.court) locStr += locStr ? ` - Quadra ${pelada.court}` : `Quadra ${pelada.court}`;
        if (locStr) texto += `*${locStr}*\n\n`;
        else texto += `\n`;
    } else { texto += `\n`; }

    texto += `Valores:\nMensalidade: R$ ${pelada.monthlyFee || 0},00\n`;
    const plans = pelada.avulsoPlans && pelada.avulsoPlans.length > 0 ? pelada.avulsoPlans : [{name: "Avulso", fee: 20}];
    plans.forEach(plan => { if (plan.name !== "Avulso" || plan.fee > 0) texto += `${plan.name}: R$ ${plan.fee},00\n`; });

    texto += `\n*- Pagar até a segunda pelada do mês.*\n\n`;
    texto += `Pix: ${pelada.paymentMethod || 'XXX.XXX.XXX.-XX'}\n\n`;

    const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18; 

    if (isVolley) {
        for (let i = 0; i < max; i++) {
            texto += `${i + 1}. ${mensalistas[i] ? `*${mensalistas[i].name}*` : ''}\n`;
        }
    } else {
        texto += `Goleiros \n`;
        const goleiros = mensalistas.filter(p => p.isSpecial);
        for (let i = 0; i < 3; i++) { texto += `${i + 1}- ${goleiros[i] ? `*${goleiros[i].name}*` : ''}\n`; }
        
        texto += `\nLinha\n\n`;
        const linha = mensalistas.filter(p => !p.isSpecial);
        const numLinha = max > 3 ? max - 3 : 15;
        let countLinha = 1;
        
        for (let i = 0; i < linha.length; i++) { texto += `${countLinha}- *${linha[i].name}*\n`; countLinha++; }
        for (let i = countLinha; i <= numLinha; i++) { texto += `${i}- \n`; }
    }
    texto += `\nEspera \n1- \n2- \n3- \n`;

    // VERIFICADOR DE EVENTO EXTRA / CHURRASCO
    if (pelada.event && pelada.event.isActive) {
        texto += `\n--------------------------------------\n`;
        texto += `🍻 *EVENTO: ${pelada.event.name || 'Churrasco'}*\n`;
        if (pelada.event.date) texto += `📅 Data: ${pelada.event.date}\n`;
        texto += `💰 Valores: Mensalista R$ ${pelada.event.feeMen || 0} | Avulso R$ ${pelada.event.feeAv || 0}\n\n`;
        texto += `_Coloque seu nome abaixo se for participar:_\n1.\n2.\n3.\n4.\n5.\n`;
    }

    return texto;
}

// =========================================================================
// ROTAS DA API (CONSUMIDAS PELO SEU APP REACT)
// =========================================================================

// Rota para iniciar/checar a conexão e pegar o QR Code
app.post('/api/bot/connect/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const result = await ensureConnection(peladaId);
    
    if (result.status === 'qr') {
        res.json({ status: 'qr', qrUrl: result.qrUrl });
    } else if (result.status === 'connected') {
        res.json({ status: 'connected' });
        sleepConnection(peladaId); // Bota pra dormir se só foi pra checar
    } else {
        res.status(500).json({ status: 'error', mensagem: 'Falha ao gerar QR Code' });
    }
});

// Rota para listar os grupos que aquele WhatsApp tem acesso
app.get('/api/bot/groups/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const result = await ensureConnection(peladaId);
    
    if (result.status !== 'connected' || !result.sock) {
        return res.status(400).json({ erro: 'WhatsApp não está conectado. Leia o QR Code primeiro.' });
    }

    try {
        // Busca a lista de grupos no WhatsApp
        const groups = await result.sock.groupFetchAllParticipating();
        const listaGrupos = Object.values(groups).map(g => ({
            id: g.id,
            name: g.subject
        }));
        
        sleepConnection(peladaId);
        res.json({ groups: listaGrupos });
    } catch (e) {
        res.status(500).json({ erro: 'Erro ao buscar grupos do WhatsApp' });
    }
});

// Deslogar força a exclusão do banco de dados (Reset)
app.post('/api/bot/disconnect/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    
    if (activeSockets.has(peladaId)) {
        activeSockets.get(peladaId).end(undefined);
        activeSockets.delete(peladaId);
    }
    
    await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
    res.json({ status: 'success', mensagem: 'Sessão apagada.' });
});

// Disparo Manual pelo Aplicativo
app.post('/api/bot/send/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const { text, groupId } = req.body; // App manda o texto e o JID do grupo
    
    if (!text || !groupId) return res.status(400).json({ erro: 'Texto ou ID do Grupo ausente.' });

    const result = await ensureConnection(peladaId);
    if (result.status !== 'connected' || !result.sock) {
        return res.status(400).json({ erro: 'WhatsApp não está logado no servidor.' });
    }

    try {
        await result.sock.sendMessage(groupId, { text });
        sleepConnection(peladaId);
        res.json({ status: 'success', mensagem: 'Mensagem enviada com sucesso!' });
    } catch (e) {
        res.status(500).json({ erro: 'Falha ao enviar mensagem pelo WhatsApp.' });
    }
});

// =========================================================================
// AGENDAMENTOS AUTOMÁTICOS (CRON) - AVALIA O BANCO INTEIRO
// =========================================================================

// Função auxiliar: Se o jogo é Quarta (3), quero mandar na Segunda (1).
function getDiaDeEnvio(gameDay) {
    let sendDay = gameDay - 2;
    if (sendDay < 0) sendDay += 7;
    return sendDay;
}

// Roda TODOS OS DIAS às 12:00
cron.schedule('0 12 * * *', async () => {
    if (!db) return;
    const hoje = new Date();
    const diaAtual = hoje.getDay(); // 0 a 6
    
    console.log(`⏰ CRON DIÁRIO [12:00] - Varrendo banco de dados para enviar listas semanais...`);

    const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/peladas`).get();
    
    for (const doc of snapshot.docs) {
        const pelada = doc.data();
        
        // Só manda se a pessoa configurou um Grupo no App
        if (!pelada.whatsappJid) continue;
        
        const gameDay = pelada.gameDay !== undefined ? pelada.gameDay : 3;
        const diaDeEnvio = getDiaDeEnvio(gameDay);
        
        if (diaAtual === diaDeEnvio) {
            console.log(`-> Disparando Lista da pelada: ${pelada.name}`);
            try {
                const texto = await gerarTextoListaSemanal(pelada);
                const conn = await ensureConnection(pelada.id);
                if (conn.status === 'connected') {
                    await conn.sock.sendMessage(pelada.whatsappJid, { text: texto });
                    sleepConnection(pelada.id);
                }
            } catch (e) {
                console.error(`Erro ao disparar automático para ${pelada.id}`, e);
            }
        }
    }
});

// =========================================================================
// INICIALIZAÇÃO
// =========================================================================
app.listen(PORT, () => {
    console.log(`🚀 Servidor BOT Multi-Sessão rodando na porta ${PORT}`);
});
