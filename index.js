const express = require('express');
const { default: makeWASocket, DisconnectReason, BufferJSON, initAuthCreds, proto } = require('@whiskeysockets/baileys');
const cron = require('node-cron');
const QRCode = require('qrcode');
const { Pool } = require('pg');
const cors = require('cors'); // <-- NOVO: Importando o CORS

// IMPORTAÇÃO MODULAR (Corrige o erro de "cert" e "firestore")
const { initializeApp, cert } = require('firebase-admin/app');
const { getFirestore } = require('firebase-admin/firestore');

const app = express();
app.use(cors()); // <-- NOVO: Permite que o App no CodeSandbox envie comandos para cá
app.use(express.json());

const PORT = process.env.PORT || 3000;
let qrCodeImage = '';

// =========================================================================
// INICIALIZACAO FIREBASE ADMIN
// =========================================================================
// ID EXATO E CORRIGIDO DA PELADA DE VÔLEI
const PELADA_ID = '1777572541567'; 
const APP_ID = 'meu-pelada-manager';

// Lê a chave em Base64 do Render e converte de volta para JSON
const firebaseBase64 = process.env.FIREBASE_CREDENTIALS_BASE64;
let db;

try {
    if (!firebaseBase64) {
        console.error("⚠️ Variável FIREBASE_CREDENTIALS_BASE64 não encontrada!");
    } else {
        const decodedKey = Buffer.from(firebaseBase64, 'base64').toString('utf-8');
        const serviceAccount = JSON.parse(decodedKey);

        initializeApp({
            credential: cert(serviceAccount)
        });

        db = getFirestore();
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
// CONEXÃO WHATSAPP E INTEGRAÇÃO FIREBASE
// =========================================================================

// JID do seu Grupo do WhatsApp
const GRUPO_JID = '120363430234145988@g.us'; 
let sock;

async function connectToWhatsApp() {
    const { state, saveCreds } = await usePostgresAuthState();

    sock = makeWASocket({
        auth: state,
        printQRInTerminal: false,
        // RESOLVE O ERRO DE TIMEOUT! Evita baixar mensagens antigas e trava o servidor
        syncFullHistory: false 
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            QRCode.toDataURL(qr, (err, url) => {
                if (!err) qrCodeImage = url;
            });
        }

        if (connection === 'close') {
            const shouldReconnect = (lastDisconnect?.error?.output?.statusCode !== DisconnectReason.loggedOut);
            console.log('Conexao fechada. Reconectando...', shouldReconnect);
            if (shouldReconnect) {
                connectToWhatsApp();
            }
        } else if (connection === 'open') {
            console.log('✅ WhatsApp conectado com sucesso via Banco de Dados!');
            qrCodeImage = '';
        }
    });
}

// =========================================================================
// FUNÇÃO PARA BUSCAR MENSALISTAS NO FIREBASE (À Prova de Balas)
// =========================================================================

async function getMensalistasDoFirebase() {
    if (!db) {
        console.error('❌ Firebase não está configurado.');
        return [];
    }

    try {
        console.log("🔍 Buscando jogadores no Firebase de forma flexivel...");
        
        // Puxa TODOS os jogadores da coleção para filtrarmos manualmente
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/players`).get();

        const mensalistas = [];
        
        snapshot.forEach(doc => {
            const jogador = doc.data();
            
            // 1. Força a comparação de ID como Texto
            const isDoGrupo = String(jogador.peladaId) === String(PELADA_ID);
            
            // 2. Força a verificação do tipo ignorando maiúsculas e minúsculas
            const isMensalista = String(jogador.type || '').toLowerCase() === 'mensalista';

            if (isDoGrupo && isMensalista && jogador.name) {
                mensalistas.push(jogador.name.trim());
            }
        });

        console.log(`✅ A busca encontrou ${mensalistas.length} mensalistas no total.`);
        
        // Retorna a lista em ordem alfabética
        return mensalistas.sort();
    } catch (error) {
        console.error('❌ Erro ao buscar dados no Firebase:', error);
        return [];
    }
}

// =========================================================================
// LOGICA E FORMATACAO DAS LISTAS
// =========================================================================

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

function obterNomeMesAtual() {
    const meses = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
    const mesAtualIndex = new Date().getMonth();
    return meses[mesAtualIndex];
}

async function gerarTextoListaSemanal() {
    const dataQuarta = obterProximaQuarta();
    const mensalistas = await getMensalistasDoFirebase();

    let texto = `Voleizinho quarta (${dataQuarta})\n`;
    texto += `*Quadra 7 (20h às 23h)*\n\n`;
    texto += `Mensal: R$67\n`;
    texto += `Avulso 2h: R$20\n`;
    texto += `Avulso 3h: R$25\n\n`;
    texto += `PIX: 107.917.826-03\n\n`;
    texto += `*• - Pagar ate a segunda pelada do mês*\n`;

    mensalistas.forEach((nome, index) => {
        texto += `${index + 1}. *${nome}*\n`;
    });

    texto += `----------------------\n`;
    texto += `Lista de espera\n`;
    texto += `1. \n2. \n3. \n4. \n`;

    return texto;
}

async function gerarTextoListaRenovacao() {
    const nomeMes = obterNomeMesAtual();
    const mensalistas = await getMensalistasDoFirebase();

    let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;

    mensalistas.forEach((nome, index) => {
        texto += `${index + 1}. *${nome}*\n`;
    });

    texto += `------------------------\n`;
    texto += `_____________\n`;
    texto += `Lista de espera pra mensalista \n`;
    texto += `1. \n2. \n3. \n \n`;
    texto += `Quem for continuar de um 👍🏻, quem quiser virar coloca o nome e quem for sair so tira o seu nome`;

    return texto;
}

async function enviarMensagem(texto) {
    if (!sock) {
        console.log('⚠️ WhatsApp nao esta conectado ainda.');
        return false;
    }
    try {
        await sock.sendMessage(GRUPO_JID, { text: texto });
        console.log('✅ Mensagem enviada com sucesso!');
        return true;
    } catch (error) {
        console.error('❌ Erro ao enviar mensagem:', error);
        return false;
    }
}

// =========================================================================
// AGENDAMENTOS AUTOMATICOS (CRON)
// =========================================================================

// Toda Segunda-feira às 12:00
cron.schedule('0 12 * * 1', async () => {
    console.log('⏰ Disparando lista semanal agendada (Segunda-feira 12h)...');
    const texto = await gerarTextoListaSemanal();
    await enviarMensagem(texto);
});

// Todo Sábado entre os dias 1 e 7 às 10:00
cron.schedule('0 10 * * 6', async () => {
    const hoje = new Date();
    const diaDoMes = hoje.getDate();
    
    if (diaDoMes >= 1 && diaDoMes <= 7) {
        console.log('⏰ Disparando lista de renovacao mensal agendada...');
        const texto = await gerarTextoListaRenovacao();
        await enviarMensagem(texto);
    }
});

// =========================================================================
// ROTAS HTTP (API) E PAINEL DE CONTROLE VISUAL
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
                </style>
            </head>
            <body>
                <div class="card">
                    <h2 style="margin-top:0; color: #333;">🏐 Painel do Bot</h2>
                    <p style="color: #666; font-size: 14px; margin-bottom: 25px;">WhatsApp e Banco de Dados estão Conectados.</p>
                    
                    <button class="btn-lista" onclick="fetch('/send-lista').then(()=>alert('Comando Enviado! Verifique o grupo.'))">
                        📅 Disparar Lista Semanal
                    </button>
                    
                    <button class="btn-renov" onclick="fetch('/send-renovacao').then(()=>alert('Comando Enviado! Verifique o grupo.'))">
                        🔄 Disparar Lista Renovação
                    </button>
                </div>
            </body>
        </html>
    `);
});

app.get('/qrcode', (req, res) => {
    if (!qrCodeImage) {
        return res.send('<div style="font-family:sans-serif;text-align:center;padding:50px;"><h2>QR Code indisponivel ou WhatsApp ja conectado!</h2><p>Se o bot ja esta conectado, nao e necessario escanear novamente.</p></div>');
    }
    res.send(`
        <html>
            <body style="display:flex;justify-content:center;align-items:center;height:100vh;background-color:#f0f0f0;flex-direction:column;font-family:sans-serif;">
                <h2>Escaneie o QR Code no seu WhatsApp:</h2>
                <img src="${qrCodeImage}" alt="QR Code WhatsApp" style="border: 10px solid white; border-radius: 8px; box-shadow: 0 4px 6px rgba(0,0,0,0.1);"/>
                <p>Atualize a pagina se o QR Code expirar.</p>
            </body>
        </html>
    `);
});

app.get('/send-lista', async (req, res) => {
    const texto = await gerarTextoListaSemanal();
    const enviado = await enviarMensagem(texto);
    if (enviado) {
        return res.status(200).json({ status: 'Sucesso', mensagem: 'Lista semanal enviada!' });
    }
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha ao enviar mensagem.' });
});

app.get('/send-renovacao', async (req, res) => {
    const texto = await gerarTextoListaRenovacao();
    const enviado = await enviarMensagem(texto);
    if (enviado) {
        return res.status(200).json({ status: 'Sucesso', mensagem: 'Lista de renovacao enviada!' });
    }
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha ao enviar mensagem.' });
});

// NOVO: Rota para receber textos personalizados (como a lista de devedores) do App
app.post('/send-custom', async (req, res) => {
    const { text } = req.body;
    if (!text) return res.status(400).json({ status: 'Erro', mensagem: 'Texto não fornecido.' });
    
    const enviado = await enviarMensagem(text);
    if (enviado) {
        return res.status(200).json({ status: 'Sucesso', mensagem: 'Mensagem enviada com sucesso!' });
    }
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha ao enviar mensagem.' });
});

// =========================================================================
// INICIALIZACAO
// =========================================================================

app.listen(PORT, () => {
    console.log(`Servidor rodando na porta ${PORT}`);
    connectToWhatsApp();
});