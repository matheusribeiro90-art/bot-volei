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

// Chave de segurança para o App React conversar com o Bot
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
// BANCO DE DADOS NEON (POSTGRESQL) - MULTI-SESSÃO E PROTEÇÃO CONTRA SOBRECARGA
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
                    // Loop sequencial para impedir limite de conexões no Neon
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
    }, 15000); // Dá 15 segundos para ele terminar de mandar as mensagens
}


// =========================================================================
// ROTAS DA API (CONSUMIDAS PELO SEU APP REACT)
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

app.post('/api/bot/disconnect/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    
    if (activeSockets.has(peladaId)) {
        activeSockets.get(peladaId).end(undefined);
        activeSockets.delete(peladaId);
    }
    
    await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
    res.json({ status: 'success', mensagem: 'Sessão apagada.' });
});

app.post('/api/bot/send/:peladaId', requireApiKey, async (req, res) => {
    const { peladaId } = req.params;
    const { text, groupId } = req.body; 
    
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
// GERADORES DE TEXTO PARA O BOT E RELÓGIO AUTOMÁTICO (CRON)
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

async function gerarTextoListaSemanalBot(pelada) {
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

    // INCLUINDO EVENTO/CHURRASCO NO BOT AUTOMÁTICO
    if (pelada.event && pelada.event.isActive) {
        texto += `\n--------------------------------------\n`;
        texto += `🍻 *EVENTO: ${pelada.event.name || 'Churrasco'}*\n`;
        if (pelada.event.date) texto += `📅 Data: ${pelada.event.date}\n`;
        texto += `💰 Valores: Mensalista R$ ${pelada.event.feeMen || 0} | Avulso R$ ${pelada.event.feeAv || 0}\n\n`;
        texto += `_Coloque seu nome abaixo se for participar:_\n1.\n2.\n3.\n4.\n5.\n`;
    }

    return texto;
}

async function gerarTextoRenovacaoBot(pelada) {
    const meses = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
    const gameDayNum = pelada.gameDay !== undefined ? pelada.gameDay : 3;
    const hoje = new Date();
    let diasAteJogo = gameDayNum - hoje.getDay();
    if (diasAteJogo <= 0) diasAteJogo += 7;
    const proximoJogo = new Date(hoje);
    proximoJogo.setDate(hoje.getDate() + diasAteJogo);
    const nomeMes = meses[proximoJogo.getMonth()];
    
    const jogadores = await getPeladaPlayers(pelada.id);
    const mensalistas = jogadores.filter(p => p.type === 'mensalista').sort((a,b) => a.name.localeCompare(b.name));
    const isVolley = String(pelada.sport || "futebol") === "volei";

    let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;
    const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18; 

    if (isVolley) {
        for (let i = 0; i < max; i++) {
            texto += `${i + 1}. ${mensalistas[i] ? `*${mensalistas[i].name}*` : ''}\n`;
        }
    } else {
        const linha = mensalistas.filter(p => !p.isSpecial);
        const numLinha = max > 3 ? max - 3 : 15;
        for (let i = 0; i < numLinha; i++) {
             texto += `${i + 1}- ${linha[i] ? `*${linha[i].name}*` : ''}\n`; 
        }
    }

    texto += `\n------------------------\nLista de espera pra mensalista \n1. \n2. \n3. \n \nQuem for continuar dá um 👍🏻, quem quiser virar coloca o nome e quem for sair tira o nome.`;
    return texto;
}

// ⏰ O CRON JOB (Roda todos os dias às 12:00)
cron.schedule('0 12 * * *', async () => {
    if (!db) return;
    const hoje = new Date();
    const diaAtual = hoje.getDay(); // 0 (Dom) a 6 (Sáb)
    
    console.log(`⏰ CRON [12:00] - Varrendo banco de dados para enviar listas...`);

    const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/peladas`).get();
    
    for (const doc of snapshot.docs) {
        const pelada = doc.data();
        
        // Só tenta enviar se o grupo de WhatsApp foi configurado no App
        if (!pelada.whatsappJid) continue;
        
        const gameDay = pelada.gameDay !== undefined ? pelada.gameDay : 3;
        
        // CÁLCULO DOS DIAS DE ENVIO
        let diaListaSemanal = gameDay - 2; // 2 dias antes do jogo
        if (diaListaSemanal < 0) diaListaSemanal += 7;
        
        let diaListaRenovacao = gameDay - 4; // 4 dias antes do jogo (2 antes da semanal)
        if (diaListaRenovacao < 0) diaListaRenovacao += 7;

        // CÁLCULO PARA DESCOBRIR A DATA DO PRÓXIMO JOGO
        let diasAteJogo = gameDay - diaAtual;
        if (diasAteJogo <= 0) diasAteJogo += 7;
        const dataProximoJogo = new Date(hoje);
        dataProximoJogo.setDate(hoje.getDate() + diasAteJogo);
        const diaDoMesDoJogo = dataProximoJogo.getDate();

        // 1. CHECAGEM DA LISTA DE RENOVAÇÃO
        if (diaAtual === diaListaRenovacao) {
            // Só manda a renovação se o próximo jogo cair na primeira semana do mês (dia 1 ao 7)
            if (diaDoMesDoJogo <= 7) {
                console.log(`-> Enviando RENOVAÇÃO para: ${pelada.name}`);
                try {
                    const textoRenovacao = await gerarTextoRenovacaoBot(pelada);
                    const conn = await ensureConnection(pelada.id);
                    if (conn.status === 'connected') {
                        await conn.sock.sendMessage(pelada.whatsappJid, { text: textoRenovacao });
                        sleepConnection(pelada.id);
                    }
                } catch (e) {
                    console.error(`Erro na renovação de ${pelada.id}`, e);
                }
            }
        }

        // 2. CHECAGEM DA LISTA SEMANAL (Normal)
        if (diaAtual === diaListaSemanal) {
            console.log(`-> Enviando SEMANAL para: ${pelada.name}`);
            try {
                const textoSemanal = await gerarTextoListaSemanalBot(pelada);
                const conn = await ensureConnection(pelada.id);
                if (conn.status === 'connected') {
                    await conn.sock.sendMessage(pelada.whatsappJid, { text: textoSemanal });
                    sleepConnection(pelada.id);
                }
            } catch (e) {
                console.error(`Erro na semanal de ${pelada.id}`, e);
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
