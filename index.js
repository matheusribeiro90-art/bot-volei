const express = require('express');
const { default: makeWASocket, DisconnectReason, BufferJSON, initAuthCreds, proto } = require('@whiskeysockets/baileys');
const cron = require('node-cron');
const QRCode = require('qrcode');
const { Pool } = require('pg');
const { initializeApp, cert } = require('firebase-admin/app');
const { getFirestore } = require('firebase-admin/firestore');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3000;

let qrCodeImage = '';

// =========================================================================
// CONFIGURAÇÃO DO FIREBASE (COM BASE64)
// =========================================================================
let serviceAccount = {};

if (process.env.FIREBASE_CREDENTIALS_BASE64) {
    try {
        const buff = Buffer.from(process.env.FIREBASE_CREDENTIALS_BASE64, 'base64');
        const decodedString = buff.toString('utf-8');
        serviceAccount = JSON.parse(decodedString);
    } catch (e) {
        console.error('❌ Erro ao decodificar a chave Base64 do Firebase:', e);
    }
} else {
    console.log('⚠️ AVISO: Variável FIREBASE_CREDENTIALS_BASE64 não encontrada.');
}

let db;
if (Object.keys(serviceAccount).length > 0) {
    try {
        const appFirebase = initializeApp({
            credential: cert(serviceAccount)
        });
        db = getFirestore(appFirebase);
        console.log('✅ Firebase Admin conectado com sucesso!');
    } catch (firebaseError) {
        console.error('❌ Erro ao inicializar o Firebase:', firebaseError.message);
    }
} else {
    console.log('⚠️ AVISO: Chave do Firebase falhou. O Bot não conseguirá ler os jogadores.');
}

const APP_ID = 'meu-pelada-manager';
const PELADA_ID = 1777548631874; 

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
// CONEXÃO COM O WHATSAPP
// =========================================================================
const GRUPO_JID = '120363430234145988@g.us'; 
let sock;

async function connectToWhatsApp() {
    const { state, saveCreds } = await usePostgresAuthState();

    sock = makeWASocket({
        auth: state,
        printQRInTerminal: false,
        syncFullHistory: false, // Ignora histórico antigo para evitar Timeout no Render
        markOnlineOnConnect: false // Fica invisível ao conectar para economizar processamento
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
// BUSCA NO FIREBASE E FORMATACAO DAS LISTAS
// =========================================================================

async function getMensalistasDoFirebase() {
    try {
        if (!PELADA_ID) throw new Error("PELADA_ID não configurado.");
        if (!db) throw new Error("Banco de dados do Firebase não inicializado.");
        
        // Puxa da coleção de jogadores do nosso App
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/players`)
            .where('peladaId', '==', PELADA_ID)
            .where('type', '==', 'mensalista')
            .get();

        const mensalistas = [];
        snapshot.forEach(doc => {
            mensalistas.push(doc.data().name);
        });

        // Retorna a lista em ordem alfabética para ficar bonito no zap
        return mensalistas.sort();
    } catch (error) {
        console.error('❌ Erro ao buscar dados no Firebase:', error);
        return []; // Retorna vazio se der erro, pra não travar o bot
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

function obterNomeMesAtual() {
    const meses = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
    const mesAtualIndex = new Date().getMonth();
    return meses[mesAtualIndex];
}

function gerarTextoListaSemanal(listaMensalistas) {
    const dataQuarta = obterProximaQuarta();

    let texto = `Voleizinho quarta (${dataQuarta})\n`;
    texto += `*Quadra 7 (20h às 23h)*\n\n`;
    texto += `Mensal: R$67\n`;
    texto += `Avulso 2h: R$20\n`;
    texto += `Avulso 3h: R$25\n\n`;
    texto += `PIX: 107.917.826-03\n\n`;
    texto += `*• - Pagar ate a segunda pelada do mês*\n`;

    listaMensalistas.forEach((nome, index) => {
        texto += `${index + 1}. *${nome}*\n`;
    });

    texto += `----------------------\n`;
    texto += `Lista de espera\n`;
    texto += `1. \n2. \n3. \n4. \n`;

    return texto;
}

function gerarTextoListaRenovacao(listaMensalistas) {
    const nomeMes = obterNomeMesAtual();

    let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;

    listaMensalistas.forEach((nome, index) => {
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
    const mensalistas = await getMensalistasDoFirebase();
    const texto = gerarTextoListaSemanal(mensalistas);
    await enviarMensagem(texto);
});

// Todo Sábado entre os dias 1 e 7 às 10:00
cron.schedule('0 10 * * 6', async () => {
    const hoje = new Date();
    const diaDoMes = hoje.getDate();
    
    if (diaDoMes >= 1 && diaDoMes <= 7) {
        console.log('⏰ Disparando lista de renovacao mensal agendada...');
        const mensalistas = await getMensalistasDoFirebase();
        const texto = gerarTextoListaRenovacao(mensalistas);
        await enviarMensagem(texto);
    }
});

// =========================================================================
// ROTAS HTTP (API)
// =========================================================================

app.get('/', (req, res) => {
    res.send(`
        <html>
            <head><meta name="viewport" content="width=device-width, initial-scale=1"></head>
            <body style="font-family: sans-serif; display: flex; flex-direction: column; align-items: center; justify-content: center; min-height: 100vh; background-color: #f8fafc; margin: 0;">
                <h2 style="color: #4338ca; margin-bottom: 30px; text-align: center;">🤖 Painel do Bot de Vôlei</h2>
                
                <button onclick="enviar('/send-lista')" style="padding: 15px 30px; margin: 10px; width: 250px; background-color: #10b981; color: white; border: none; border-radius: 12px; font-weight: bold; cursor: pointer; font-size: 16px; box-shadow: 0 4px 6px rgba(0,0,0,0.1);">
                    📲 Disparar Lista Semanal
                </button>
                
                <button onclick="enviar('/send-renovacao')" style="padding: 15px 30px; margin: 10px; width: 250px; background-color: #f59e0b; color: white; border: none; border-radius: 12px; font-weight: bold; cursor: pointer; font-size: 16px; box-shadow: 0 4px 6px rgba(0,0,0,0.1);">
                    🔄 Disparar Renovação
                </button>
                
                <p id="status" style="margin-top: 20px; color: #64748b; font-size: 14px; font-weight: bold;"></p>

                <script>
                    function enviar(rota) {
                        document.getElementById('status').innerText = "Enviando comando... Aguarde!";
                        fetch(rota, { method: 'POST' })
                            .then(response => response.json())
                            .then(data => {
                                document.getElementById('status').innerText = data.mensagem + " ✅ Verifique o WhatsApp!";
                                document.getElementById('status').style.color = "#10b981";
                            })
                            .catch(err => {
                                document.getElementById('status').innerText = "Erro ao enviar. Veja os logs.";
                                document.getElementById('status').style.color = "#ef4444";
                            });
                    }
                </script>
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

app.post('/send-lista', async (req, res) => {
    try {
        const mensalistas = await getMensalistasDoFirebase();
        const texto = gerarTextoListaSemanal(mensalistas);
        const enviado = await enviarMensagem(texto);
        if (enviado) {
            return res.status(200).json({ status: 'Sucesso', mensagem: 'Lista semanal enviada!' });
        }
        return res.status(500).json({ status: 'Erro', mensagem: 'Falha ao enviar mensagem.' });
    } catch(e) {
        return res.status(500).json({ status: 'Erro', mensagem: e.message });
    }
});

app.post('/send-renovacao', async (req, res) => {
    try {
        const mensalistas = await getMensalistasDoFirebase();
        const texto = gerarTextoListaRenovacao(mensalistas);
        const enviado = await enviarMensagem(texto);
        if (enviado) {
            return res.status(200).json({ status: 'Sucesso', mensagem: 'Lista de renovacao enviada!' });
        }
        return res.status(500).json({ status: 'Erro', mensagem: 'Falha ao enviar mensagem.' });
    } catch(e) {
        return res.status(500).json({ status: 'Erro', mensagem: e.message });
    }
});

// =========================================================================
// INICIALIZACAO
// =========================================================================

app.listen(PORT, () => {
    console.log(`Servidor rodando na porta ${PORT}`);
    connectToWhatsApp();
});