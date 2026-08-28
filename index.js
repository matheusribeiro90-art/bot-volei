const express = require('express');
const { default: makeWASocket, DisconnectReason, BufferJSON, initAuthCreds, proto, Browsers } = require('@whiskeysockets/baileys');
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
let qrCodeImage = '';

// =========================================================================
// INICIALIZAÇÃO FIREBASE ADMIN
// =========================================================================
const PELADA_ID = '1777572541567'; 
const APP_ID = 'meu-pelada-manager';

const firebaseBase64 = process.env.FIREBASE_CREDENTIALS_BASE64;
let db;

try {
    if (!firebaseBase64) {
        console.error("⚠️ Variável FIREBASE_CREDENTIALS_BASE64 não encontrada!");
    } else {
        const decodedKey = Buffer.from(firebaseBase64, 'base64').toString('utf-8');
        const serviceAccount = JSON.parse(decodedKey);

        const fbApp = initializeApp({
            credential: cert(serviceAccount)
        });

        db = getFirestore(fbApp);
        console.log("✅ Firebase Admin conectado com sucesso!");
    }
} catch (error) {
    console.error("❌ Erro ao inicializar o Firebase:", error.message);
}

// =========================================================================
// BANCO DE DADOS POSTGRESQL (PERSISTÊNCIA DE SESSÃO)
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

async function usePostgresAuthState() {
    await initDB();

    const writeData = async (data, id) => {
        const json = JSON.stringify(data, BufferJSON.replacer);
        await pool.query(
            `INSERT INTO whatsapp_auth (id, data) VALUES ($1, $2)
             ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data;`,
            [id, json]
        );
    };

    const readData = async (id) => {
        try {
            const res = await pool.query(`SELECT data FROM whatsapp_auth WHERE id = $1;`, [id]);
            if (res.rows.length > 0) {
                return JSON.parse(res.rows[0].data, BufferJSON.reviver);
            }
        } catch (error) {
            return null;
        }
        return null;
    };

    const removeData = async (id) => {
        await pool.query(`DELETE FROM whatsapp_auth WHERE id = $1;`, [id]);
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
// CONEXÃO WHATSAPP (MODO FANTASMA)
// =========================================================================
const GRUPO_JID = '120363430234145988@g.us'; 
let sock;

async function forceOfflineState() {
    if (sock) {
        try {
            await sock.sendPresenceUpdate('unavailable');
            console.log('👻 Bot entrou em Modo Fantasma (Desconectado da tela).');
        } catch (e) {
            console.error('Falha ao aplicar Modo Fantasma:', e.message);
        }
    }
}

async function connectToWhatsApp() {
    const { state, saveCreds } = await usePostgresAuthState();

    sock = makeWASocket({
        auth: state,
        printQRInTerminal: false,
        syncFullHistory: false, 
        markOnlineOnConnect: false,
        browser: Browsers.macOS('Desktop'),
        fireInitQueries: false,
        generateHighQualityLinkPreview: false,
    });

    let saveTimeout;
    sock.ev.on('creds.update', (update) => {
        clearTimeout(saveTimeout);
        saveTimeout = setTimeout(() => saveCreds(update), 1000);
    });

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            console.log('✅ Novo QR Code gerado!');
            QRCode.toDataURL(qr, (err, url) => {
                if (!err) qrCodeImage = url;
            });
        }

        if (connection === 'close') {
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            const shouldReconnect = (statusCode !== DisconnectReason.loggedOut);
            
            console.log(`⚠️ Conexão fechada. Código: ${statusCode}. Reconectar? ${shouldReconnect}`);
            
            if (shouldReconnect) {
                console.log('🔄 Reiniciando a conexão em 2 segundos...');
                setTimeout(connectToWhatsApp, 2000);
            } else {
                console.log('🚨 Sessão desconectada do celular! Limpando banco de dados para gerar novo QR Code...');
                pool.query('DELETE FROM whatsapp_auth;').then(() => {
                    qrCodeImage = '';
                    setTimeout(() => process.exit(0), 1500); 
                });
            }
        } else if (connection === 'open') {
            console.log('✅ WhatsApp conectado com sucesso via Banco de Dados!');
            qrCodeImage = '';
            
            await forceOfflineState();
            setTimeout(forceOfflineState, 3000);
        }
    });

    sock.ev.on('presence.update', async () => {
         await forceOfflineState();
    });
}

// =========================================================================
// FUNÇÕES DO FIREBASE E GERAÇÃO DE TEXTO
// =========================================================================
async function getMensalistasDoFirebase() {
    if (!db) return [];
    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/players`).get();
        const mensalistas = [];
        
        snapshot.forEach(doc => {
            const jogador = doc.data();
            const dbPeladaId = String(jogador.peladaId).trim();
            const targetPeladaId = String(PELADA_ID).trim();
            const isMensalista = String(jogador.type || '').trim().toLowerCase() === 'mensalista';

            if (dbPeladaId === targetPeladaId && isMensalista && jogador.name) {
                mensalistas.push(jogador.name.trim());
            }
        });
        
        return mensalistas.sort((a, b) => a.localeCompare(b));
    } catch (error) {
        console.error('❌ Erro no Firebase:', error);
        return [];
    }
}

function obterProximaQuarta() {
    const hoje = new Date();
    const diaDaSemana = hoje.getDay();
    let diasAteQuarta = 3 - diaDaSemana;
    if (diasAteQuarta <= 0) {
        diasAteQuarta += 7;
    }
    const proximaQuarta = new Date(hoje);
    proximaQuarta.setDate(hoje.getDate() + diasAteQuarta);

    const dia = String(proximaQuarta.getDate()).padStart(2, '0');
    const mes = String(proximaQuarta.getMonth() + 1).padStart(2, '0');
    return `${dia}/${mes}`;
}

// NOVA FUNÇÃO: Calcula o mês olhando para a próxima quarta-feira
function obterNomeMesRenovacao() {
    const meses = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
    const hoje = new Date();
    let diasAteQuarta = 3 - hoje.getDay();
    if (diasAteQuarta <= 0) {
        diasAteQuarta += 7;
    }
    const proximaQuarta = new Date(hoje);
    proximaQuarta.setDate(hoje.getDate() + diasAteQuarta);
    
    return meses[proximaQuarta.getMonth()];
}

async function gerarTextoListaSemanal() {
    texto += `Lista de espera\n`;
    texto += `1. \n2. \n3. \n4. \n`;

    return texto;
}

async function gerarTextoListaRenovacao() {
    // Usa o cálculo inteligente do mês
    const nomeMes = obterNomeMesRenovacao();
    const mensalistas = await getMensalistasDoFirebase();

    let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;
    
    // Coloca as vagas até o limite de 18
    const totalVagas = 18; 
    for (let i = 0; i < totalVagas; i++) {
        if (mensalistas[i]) {
            texto += `${i + 1}. *${mensalistas[i]}*\n`;
        } else {
            texto += `${i + 1}. \n`; 
        }
    }
    
    texto += `\n------------------------\n`;
    texto += `_____________\n`;
    texto += `Lista de espera pra mensalista \n`;
    texto += `1. \n2. \n3. \n \n`;
    texto += `Quem for continuar de um 👍🏻, quem quiser virar coloca o nome e quem for sair so tira o seu nome`;

    return texto;
}

async function enviarMensagem(texto) {
    if (!sock) return false;
    try {
        await sock.sendMessage(GRUPO_JID, { text: texto });
        await forceOfflineState();
        return true;
    } catch (error) {
        console.error('❌ Erro ao enviar mensagem:', error);
        return false;
    }
}

// =========================================================================
// AGENDAMENTOS AUTOMÁTICOS (CRON)
// =========================================================================
cron.schedule('0 12 * * 1', async () => {
    const texto = await gerarTextoListaSemanal();
    await enviarMensagem(texto);
});

cron.schedule('0 10 * * 6', async () => {
    const hoje = new Date();
    const proximaSemana = new Date(hoje);
    proximaSemana.setDate(hoje.getDate() + 7);

    if (hoje.getMonth() !== proximaSemana.getMonth()) {
        const texto = await gerarTextoListaRenovacao();
        await enviarMensagem(texto);
    }
});

// =========================================================================
// ROTAS HTTP (API) E PAINEL DE CONTROLE
// =========================================================================
app.get('/', (req, res) => {
    res.send(`
        <html>
            <head>
                <meta name="viewport" content="width=device-width, initial-scale=1">
                <title>Painel do Bot</title>
                <style>
                    body { font-family: sans-serif; background-color: #f0f2f5; display: flex; flex-direction: column; align-items: center; padding-top: 50px; }
                    .card { background: white; padding: 30px; border-radius: 15px; box-shadow: 0 4px 10px rgba(0,0,0,0.1); text-align: center; max-width: 400px; width: 90%; }
                    button { width: 100%; padding: 15px; margin: 10px 0; border: none; border-radius: 8px; font-weight: bold; font-size: 16px; cursor: pointer; color: white; transition: 0.2s; }
                    .btn-lista { background-color: #25D366; }
                    .btn-lista:hover { background-color: #1DA851; }
                    .btn-renov { background-color: #34B7F1; }
                    .btn-renov:hover { background-color: #2AA2D6; }
                    .btn-qr { background-color: #333; margin-top: 30px;}
                    .btn-qr:hover { background-color: #000; }
                    .btn-reset { background-color: #ff3b30; }
                    .btn-reset:hover { background-color: #cc2f26; }
                </style>
            </head>
            <body>
                <div class="card">
                    <h2 style="margin-top:0; color: #333;">🏐 Painel do Bot</h2>
                    <p style="color: #666; font-size: 14px; margin-bottom: 25px;">Modo Fantasma Ativado.</p>
                    <button class="btn-lista" onclick="fetch('/send-lista').then(()=>alert('Enviado!'))">📅 Disparar Lista Semanal</button>
                    <button class="btn-renov" onclick="fetch('/send-renovacao').then(()=>alert('Enviado!'))">🔄 Disparar Lista Renovação</button>
                    <button class="btn-qr" onclick="window.location.href='/qrcode';">📱 Ver QR Code</button>
                    <hr style="margin: 20px 0; border: 0; border-top: 1px solid #eee;">
                    <button class="btn-reset" onclick="if(confirm('Tem a certeza?')) window.location.href='/reset';">🔌 Forçar Desconexão (Reset)</button>
                </div>
            </body>
        </html>
    `);
});

app.get('/qrcode', (req, res) => {
    if (!qrCodeImage) {
        return res.send('<div style="text-align:center;padding:50px;"><h2>Aguardando QR Code...</h2><button onclick="window.location.reload()">Atualizar</button><br><br><a href="/">Voltar</a></div>');
    }
    res.send(`<html><body style="text-align:center;padding:50px;"><h2>Escaneie o QR Code:</h2><img src="${qrCodeImage}" width="300"/><br><button onclick="window.location.reload()">Atualizar</button></body></html>`);
});

app.get('/reset', async (req, res) => {
    try {
        await pool.query('DELETE FROM whatsapp_auth;');
        qrCodeImage = '';
        res.send('<div style="text-align:center;padding:50px;"><h2 style="color:green;">Sessão apagada!</h2><a href="/qrcode">Gerar Novo QR Code</a></div>');
        setTimeout(() => process.exit(0), 1000);
    } catch (error) {
        res.send('Erro: ' + error.message);
    }
});

// Endpoints consumidos pelo Frontend
app.get('/send-lista', async (req, res) => {
    const texto = await gerarTextoListaSemanal();
    const enviado = await enviarMensagem(texto);
    if (enviado) return res.status(200).json({ status: 'Sucesso' });
    return res.status(500).json({ status: 'Erro' });
});

app.get('/send-renovacao', async (req, res) => {
    const texto = await gerarTextoListaRenovacao();
    const enviado = await enviarMensagem(texto);
    if (enviado) return res.status(200).json({ status: 'Sucesso' });
    return res.status(500).json({ status: 'Erro' });
});

app.post('/send-custom', async (req, res) => {
    const { text } = req.body;
    if (!text) return res.status(400).json({ status: 'Erro' });
    const enviado = await enviarMensagem(text);
    if (enviado) return res.status(200).json({ status: 'Sucesso' });
    return res.status(500).json({ status: 'Erro' });
});

app.listen(PORT, () => {
    console.log(`🚀 Servidor rodando na porta ${PORT}`);
    connectToWhatsApp();
});
