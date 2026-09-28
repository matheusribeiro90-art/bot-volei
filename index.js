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

// Chave de Segurança para evitar disparos falsos
const BOT_API_KEY = process.env.BOT_API_KEY || "minha_senha_secreta_123";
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

// Agora a função de Auth recebe um sessionId (ID da Pelada) para separar os logins!
async function usePostgresAuthState(sessionId) {
    await initDB();

    const writeData = async (data, id) => {
        const json = JSON.stringify(data, BufferJSON.replacer);
        await pool.query(
            `INSERT INTO whatsapp_auth (id, data) VALUES ($1, $2)
             ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data;`,
            [`${sessionId}:${id}`, json] // <-- O SEGREDO DO MULTI-TENANT ESTÁ AQUI
        );
    };

    const readData = async (id) => {
        try {
            const res = await pool.query(`SELECT data FROM whatsapp_auth WHERE id = $1;`, [`${sessionId}:${id}`]);
            if (res.rows.length > 0) return JSON.parse(res.rows[0].data, BufferJSON.reviver);
        } catch (error) { return null; }
        return null;
    };

    const removeData = async (id) => {
        await pool.query(`DELETE FROM whatsapp_auth WHERE id = $1;`, [`${sessionId}:${id}`]);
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
                            if (value) tasks.push(writeData(value, key));
                            else tasks.push(removeData(key));
                        }
                    }
                    await Promise.all(tasks);
                }
            }
        },
        saveCreds: () => writeData(creds, 'creds')
    };
}

const sessions = new Map(); // Guarda as conexões ativas: { 'idPelada': sock }
const sessionsStatus = new Map(); // 'disconnected', 'qr', 'connected'
const sessionsQR = new Map(); // Imagem Base64 do QR
const connectionPromises = new Map(); // Travas contra duplo-clique

async function ensureConnection(sessionId) {
    if (sessions.has(sessionId)) return sessions.get(sessionId);
    if (connectionPromises.has(sessionId)) return connectionPromises.get(sessionId);

    const promise = new Promise(async (resolve) => {
        console.log(`🔄 Iniciando conexão para a Pelada: ${sessionId}`);
        sessionsStatus.set(sessionId, 'starting');
        
        const { state, saveCreds } = await usePostgresAuthState(sessionId);

        const sock = makeWASocket({
            auth: state,
            printQRInTerminal: false,
            syncFullHistory: false,
            markOnlineOnConnect: false,
            browser: ['Gestor Pelada App', 'Desktop', '2.0.0'],
        });

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', (update) => {
            const { connection, lastDisconnect, qr } = update;

            if (qr) {
                console.log(`✅ Novo QR Code gerado para ${sessionId}!`);
                QRCode.toDataURL(qr, (err, url) => {
                    if (!err) {
                        sessionsQR.set(sessionId, url);
                        sessionsStatus.set(sessionId, 'qr');
                    }
                });
            }

            if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const isIntentional = (statusCode === undefined || statusCode === 1000);
                
                sessions.delete(sessionId);
                sessionsQR.delete(sessionId);
                sessionsStatus.set(sessionId, 'disconnected');
                connectionPromises.delete(sessionId);
                
                if (statusCode === DisconnectReason.loggedOut) {
                    console.log(`🚨 Sessão ${sessionId} desconectada do celular! Limpando banco...`);
                    pool.query(`DELETE FROM whatsapp_auth WHERE id LIKE '${sessionId}:%';`);
                    resolve(null);
                } else if (!isIntentional) {
                    console.log(`⚠️ Conexão ${sessionId} caiu (Erro ${statusCode}). Reconectando em 2s...`);
                    setTimeout(() => ensureConnection(sessionId), 2000);
                } else {
                    console.log(`💤 Conexão ${sessionId} encerrada de forma limpa.`);
                    resolve(null);
                }
            } else if (connection === 'open') {
                console.log(`✅ WhatsApp conectado com sucesso para ${sessionId}!`);
                sessions.set(sessionId, sock);
                sessionsStatus.set(sessionId, 'connected');
                sessionsQR.delete(sessionId);
                connectionPromises.delete(sessionId);
                
                sock.sendPresenceUpdate('unavailable');
                
                // Hibernação fantasma: Desliga sozinho em 15 segundos para não travar o celular do dono
                setTimeout(() => {
                    if (sessions.has(sessionId)) {
                        console.log(`👻 Modo Fantasma: Fechando a conexão ${sessionId} para economizar bateria...`);
                        const s = sessions.get(sessionId);
                        s.end(undefined);
                        sessions.delete(sessionId);
                    }
                }, 15000);

                resolve(sock);
            }
        });
    });

    connectionPromises.set(sessionId, promise);
    return promise;
}

async function enviarMensagem(sessionId, jidGrupo, texto) {
    if (!jidGrupo) {
        console.error(`❌ Pelada ${sessionId} tentou enviar mensagem, mas não tem whatsappJid configurado no Firebase.`);
        return false;
    }

    const sock = await ensureConnection(sessionId);
    if (!sock) return false;

    try {
        await sock.sendMessage(jidGrupo, { text: texto });
        console.log(`✅ Mensagem enviada para o grupo ${jidGrupo}!`);
        return true;
    } catch (error) {
        console.error('❌ Erro ao enviar mensagem:', error);
        return false;
    }
}

async function getPeladaDoFirebase(peladaId) {
    if (!db) return null;
    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/peladas`).doc(peladaId).get();
        if (snapshot.exists) return snapshot.data();
    } catch (e) {
        console.error("Erro ao buscar dados da pelada:", e);
    }
    return null;
}

async function getMensalistasDoFirebase(peladaId) {
    if (!db) return [];
    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/players`).get();
        const mensalistas = [];
        snapshot.forEach(doc => {
            const jogador = doc.data();
            if (String(jogador.peladaId).trim() === String(peladaId).trim() && String(jogador.type || '').trim().toLowerCase() === 'mensalista' && jogador.name) {
                mensalistas.push({ name: jogador.name.trim(), isSpecial: jogador.isSpecial === true });
            }
        });
        return mensalistas.sort((a, b) => a.name.localeCompare(b.name));
    } catch (error) { return []; }
}

function obterProximaDataPorDia(gameDayNum) {
    const hoje = new Date();
    let diasAteProximo = gameDayNum - hoje.getDay();
    if (diasAteProximo <= 0) diasAteProximo += 7;
    const proximaData = new Date(hoje);
    proximaData.setDate(hoje.getDate() + diasAteProximo);
    return `${String(proximaData.getDate()).padStart(2, '0')}/${String(proximaData.getMonth() + 1).padStart(2, '0')}`;
}

async function gerarTextoListaSemanal(peladaId) {
    const pelada = await getPeladaDoFirebase(peladaId);
    if (!pelada) return 'Erro ao obter dados da pelada';
    
    const gameDayNum = pelada.gameDay !== undefined ? pelada.gameDay : 3;
    const dataJogo = obterProximaDataPorDia(gameDayNum);
    const mensalistas = await getMensalistasDoFirebase(peladaId);
    const isVolley = String(pelada.sport || "futebol") === "volei";

    let texto = `*${pelada.name || "Pelada"} - ${dataJogo}`;
    if (pelada.time) texto += ` - ${pelada.time}`;
    texto += `*\n`;
    
    if (pelada.location || pelada.court) {
        let locStr = pelada.location || "";
        if (pelada.court) locStr += locStr ? ` - Quadra ${pelada.court}` : `Quadra ${pelada.court}`;
        texto += locStr ? `*${locStr}*\n\n` : `\n`;
    } else texto += `\n`;

    texto += `Valores:\nMensalidade: R$ ${pelada.monthlyFee || 0},00\n`;
    const plans = pelada.avulsoPlans && pelada.avulsoPlans.length > 0 ? pelada.avulsoPlans : [{name: "Avulso", fee: 20}];
    if (plans && plans.length > 0) {
       plans.forEach(plan => { if (plan.name !== "Avulso" || plan.fee > 0) texto += `${plan.name}: R$ ${plan.fee},00\n`; });
    }

    texto += `\n*- Pagar até a segunda pelada do mês.*\n\nPix: ${pelada.paymentMethod || 'XXX.XXX.XXX.-XX'}\n\n`;

    const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18; 
    if (isVolley) {
        for (let i = 0; i < max; i++) {
            texto += mensalistas[i] ? `${i + 1}. *${mensalistas[i].name}*\n` : `${i + 1}. \n`;
        }
    } else {
        texto += `Goleiros \n`;
        const goleiros = mensalistas.filter(p => p.isSpecial);
        for (let i = 0; i < 3; i++) texto += goleiros[i] ? `${i + 1}- *${goleiros[i].name}*\n` : `${i + 1}- \n`;
        
        texto += `\nLinha\n\n`;
        const linha = mensalistas.filter(p => !p.isSpecial);
        const numLinha = max > 3 ? max - 3 : 15;
        let countLinha = 1;
        for (let i = 0; i < linha.length; i++) { texto += `${countLinha}- *${linha[i].name}*\n`; countLinha++; }
        for (let i = countLinha; i <= numLinha; i++) { texto += `${i}- \n`; }
    }

    texto += `\nEspera \n1- \n2- \n3- \n4- \n5- \n`;

    // A GRANDE NOVIDADE: Adiciona o Evento Extra / Churrasco se estiver ativo!
    if (pelada.extraEvent && pelada.extraEvent.active) {
        texto += `\n--------------------------------------\n`;
        texto += `🎉 *EVENTO EXTRA: ${pelada.extraEvent.title}*\n`;
        texto += `📅 Data: ${pelada.extraEvent.date}\n`;
        texto += `💰 Valor Mensalista: R$ ${pelada.extraEvent.feeMen} | Avulso: R$ ${pelada.extraEvent.feeAvulso}\n\n`;
        texto += `*Coloque seu nome se for participar:*\n1.\n2.\n3.\n4.\n5.\n`;
    }

    return texto;
}

const verificarAPI = (req, res, next) => {
    const token = req.body.apiKey || req.query.apiKey;
    if (token !== BOT_API_KEY) return res.status(401).json({ erro: 'Não autorizado. Senha do bot inválida.' });
    next();
};

app.post('/api/bot/status', verificarAPI, async (req, res) => {
    const { peladaId } = req.body;
    if (!peladaId) return res.status(400).json({ erro: 'peladaId obrigatório' });
    const status = sessionsStatus.get(peladaId) || 'disconnected';
    const qr = sessionsQR.get(peladaId) || null;
    res.json({ status, qr });
});

app.post('/api/bot/connect', verificarAPI, async (req, res) => {
    const { peladaId } = req.body;
    if (!peladaId) return res.status(400).json({ erro: 'peladaId obrigatório' });
    
    // Dispara a conexão assíncrona (não damos await para não travar a requisição)
    ensureConnection(peladaId);
    res.json({ mensagem: 'Processo de conexão iniciado.' });
});

app.post('/api/bot/logout', verificarAPI, async (req, res) => {
    const { peladaId } = req.body;
    if (!peladaId) return res.status(400).json({ erro: 'peladaId obrigatório' });
    
    await pool.query(`DELETE FROM whatsapp_auth WHERE id LIKE '${peladaId}:%';`);
    if (sessions.has(peladaId)) {
        sessions.get(peladaId).end(undefined);
        sessions.delete(peladaId);
    }
    sessionsStatus.set(peladaId, 'disconnected');
    sessionsQR.delete(peladaId);
    connectionPromises.delete(peladaId);
    res.json({ mensagem: 'Sessão apagada.' });
});

app.post('/api/bot/groups', verificarAPI, async (req, res) => {
    const { peladaId } = req.body;
    if (!peladaId) return res.status(400).json({ erro: 'peladaId obrigatório' });
    
    const sock = await ensureConnection(peladaId);
    if (!sock) return res.status(400).json({ erro: 'Bot não está conectado.' });

    try {
        const groups = await sock.groupFetchAllParticipating();
        const groupList = Object.values(groups).map(g => ({ id: g.id, subject: g.subject }));
        res.json({ grupos: groupList });
    } catch (e) {
        res.status(500).json({ erro: 'Falha ao buscar grupos.' });
    }
});

app.post('/api/bot/send-lista', verificarAPI, async (req, res) => {
    const { peladaId } = req.body;
    const pelada = await getPeladaDoFirebase(peladaId);
    if (!pelada || !pelada.whatsappJid) return res.status(400).json({ erro: 'Pelada sem Grupo de WhatsApp configurado.' });
    
    const texto = await gerarTextoListaSemanal(peladaId);
    const enviado = await enviarMensagem(peladaId, pelada.whatsappJid, texto);
    
    if (enviado) res.json({ mensagem: 'Enviado com sucesso!' });
    else res.status(500).json({ erro: 'Falha ao enviar.' });
});

app.post('/api/bot/send-custom', verificarAPI, async (req, res) => {
    const { peladaId, text } = req.body;
    const pelada = await getPeladaDoFirebase(peladaId);
    if (!pelada || !pelada.whatsappJid) return res.status(400).json({ erro: 'Pelada sem Grupo configurado.' });
    if (!text) return res.status(400).json({ erro: 'Texto vazio.' });

    const enviado = await enviarMensagem(peladaId, pelada.whatsappJid, text);
    if (enviado) res.json({ mensagem: 'Enviado com sucesso!' });
    else res.status(500).json({ erro: 'Falha ao enviar.' });
});

// Roda todo dia ao Meio-Dia. Busca todas as peladas no banco.
cron.schedule('0 12 * * *', async () => {
    console.log("⏰ Super Cron Rodando! Verificando quem tem jogo para enviar lista...");
    if (!db) return;

    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/peladas`).get();
        const hoje = new Date();
        const diaSemanaHoje = hoje.getDay(); // 0 a 6 (Dom a Sab)

        snapshot.forEach(async (doc) => {
            const pelada = doc.data();
            // Se não tem zap configurado, ignora
            if (!pelada.whatsappJid) return;

            const gameDay = pelada.gameDay !== undefined ? pelada.gameDay : 3; // Padrão quarta
            
            // Regra de Negócio: O bot manda a lista SEMPRE 2 dias antes do jogo.
            // Ex: Jogo é Quarta (3). 3 - 2 = 1 (Segunda). Se hoje for Segunda (1), dispara!
            const diaDeDisparo = (gameDay - 2 + 7) % 7;

            if (diaSemanaHoje === diaDeDisparo) {
                console.log(`📢 Disparando lista semanal para pelada ${pelada.name}...`);
                const texto = await gerarTextoListaSemanal(pelada.id);
                await enviarMensagem(pelada.id, pelada.whatsappJid, texto);
            }
        });
    } catch (e) {
        console.error("Erro no Super Cron:", e);
    }
});

// Resposta simples na rota raiz para saber se tá vivo
app.get('/', (req, res) => res.send("🤖 Multi-Tenant WhatsApp Bot está Rodando. As conexões são iniciadas via API do App React."));

app.listen(PORT, () => console.log(`🚀 Servidor Multi-Sessão rodando na porta ${PORT}`));
