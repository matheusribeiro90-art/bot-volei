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
// BANCO DE DADOS NEON (POSTGRESQL) - PERSISTÊNCIA VITALÍCIA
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
// CONEXÃO WHATSAPP - MODO HIBERNAÇÃO / FANTASMA
// =========================================================================

const GRUPO_JID = '120363430234145988@g.us'; 
let sock = null;
let connectionPromise = null; // <-- CORREÇÃO: Trava de promessa para evitar corrida!

async function ensureConnection() {
    // Se já estiver conectado, reaproveita a conexão
    if (sock) return true;
    
    // CORREÇÃO: Se já existir uma conexão sendo criada, aguarda ela terminar em vez de abrir outra
    if (connectionPromise) return connectionPromise;

    connectionPromise = new Promise(async (resolve) => {
        console.log('🔄 Iniciando conexão com o WhatsApp...');
        const { state, saveCreds } = await usePostgresAuthState();

        sock = makeWASocket({
            auth: state,
            printQRInTerminal: false,
            syncFullHistory: false, // Ignora mensagens antigas
            markOnlineOnConnect: false, // Não fica online
            browser: ['Gestor Pelada', 'Desktop', '1.0.0'],
        });

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', (update) => {
            const { connection, lastDisconnect, qr } = update;

            if (qr) {
                console.log('✅ Novo QR Code gerado! Aguardando leitura...');
                QRCode.toDataURL(qr, (err, url) => {
                    if (!err) qrCodeImage = url;
                });
            }

            if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                
                // O código 1000 ou undefined significa que nós fechamos intencionalmente.
                const isIntentional = (statusCode === undefined || statusCode === 1000);
                sock = null;
                connectionPromise = null; // CORREÇÃO: Libera a trava
                
                if (statusCode === DisconnectReason.loggedOut) {
                    console.log('🚨 Sessão desconectada do celular! Apagando banco de dados...');
                    pool.query('DELETE FROM whatsapp_auth;').then(() => {
                        qrCodeImage = '';
                    });
                    resolve(false);
                } else if (!isIntentional) {
                    console.log(`⚠️ Conexão caiu devido a instabilidade (Erro ${statusCode}). Reconectando em 2s...`);
                    setTimeout(() => ensureConnection(), 2000);
                } else {
                    console.log('💤 Conexão encerrada intencionalmente (Celular liberado para receber notificações).');
                    resolve(false);
                }
            } else if (connection === 'open') {
                console.log('✅ WhatsApp conectado com sucesso via Banco de Dados!');
                qrCodeImage = '';
                connectionPromise = null; // CORREÇÃO: Libera a trava
                
                // Força o status de "Invisível"
                sock.sendPresenceUpdate('unavailable');
                
                // A GRANDE MÁGICA: O Bot se mata sozinho após 10 segundos!
                // Isso garante que ele mande a mensagem e liberte o celular imediatamente.
                setTimeout(() => {
                    if (sock) {
                        console.log('👻 Modo Fantasma: Fechando a conexão para não roubar as notificações do celular...');
                        sock.end(undefined); // Desconecta limpamente
                        sock = null;
                    }
                }, 10000);

                resolve(true);
            }
        });
    });

    return connectionPromise;
}

async function enviarMensagem(texto) {
    const isConnected = await ensureConnection();
    if (!isConnected) {
        console.error('❌ Não foi possível conectar ao WhatsApp para enviar a mensagem.');
        return false;
    }

    try {
        await sock.sendMessage(GRUPO_JID, { text: texto });
        console.log('✅ Mensagem enviada para o grupo!');
        return true;
    } catch (error) {
        console.error('❌ Erro ao enviar mensagem:', error);
        return false;
    }
}

// =========================================================================
// FIREBASE GETTERS E CALCULADORES DE DATA
// =========================================================================

async function getPeladaDoFirebase() {
    if (!db) return null;
    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/peladas`).doc(PELADA_ID).get();
        if (snapshot.exists) return snapshot.data();
    } catch (e) {
        console.error("Erro ao buscar dados da pelada:", e);
    }
    return null;
}

async function getMensalistasDoFirebase() {
    if (!db) {
        console.error('❌ Firebase não está configurado.');
        return [];
    }
    try {
        const snapshot = await db.collection(`artifacts/${APP_ID}/public/data/players`).get();
        const mensalistas = [];
        
        snapshot.forEach(doc => {
            const jogador = doc.data();
            const dbPeladaId = String(jogador.peladaId).trim();
            const targetPeladaId = String(PELADA_ID).trim();
            const isDoGrupo = dbPeladaId === targetPeladaId;
            const isMensalista = String(jogador.type || '').trim().toLowerCase() === 'mensalista';

            if (isDoGrupo && isMensalista && jogador.name) {
                mensalistas.push({
                    name: jogador.name.trim(),
                    isSpecial: jogador.isSpecial === true
                });
            }
        });
        
        return mensalistas.sort((a, b) => a.name.localeCompare(b.name));
    } catch (error) {
        console.error('❌ Erro ao buscar dados no Firebase:', error);
        return [];
    }
}

function obterProximaDataPorDia(gameDayNum) {
    const hoje = new Date();
    const currentDay = hoje.getDay();
    let diasAteProximo = gameDayNum - currentDay;
    if (diasAteProximo <= 0) {
        diasAteProximo += 7;
    }
    const proximaData = new Date(hoje);
    proximaData.setDate(hoje.getDate() + diasAteProximo);

    const dia = String(proximaData.getDate()).padStart(2, '0');
    const mes = String(proximaData.getMonth() + 1).padStart(2, '0');
    return `${dia}/${mes}`;
}

function obterNomeMesProximoJogo(gameDayNum) {
    const meses = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
    const hoje = new Date();
    let diasAteJogo = gameDayNum - hoje.getDay();
    if (diasAteJogo <= 0) diasAteJogo += 7;
    
    const proximoJogo = new Date(hoje);
    proximoJogo.setDate(hoje.getDate() + diasAteJogo);
    
    return meses[proximoJogo.getMonth()];
}

async function gerarTextoListaSemanal() {
    const pelada = await getPeladaDoFirebase();
    if (!pelada) return 'Erro ao obter dados da pelada';
    
    const gameDayNum = pelada.gameDay !== undefined ? pelada.gameDay : 3;
    const dataJogo = obterProximaDataPorDia(gameDayNum);
    const mensalistas = await getMensalistasDoFirebase();
    const isVolley = String(pelada.sport || "futebol") === "volei";

    let texto = `*${pelada.name || "Pelada"} - ${dataJogo}`;
    if (pelada.time) texto += ` - ${pelada.time}`;
    texto += `*\n`;
    
    if (pelada.location || pelada.court) {
        let locStr = pelada.location || "";
        if (pelada.court) locStr += locStr ? ` - Quadra ${pelada.court}` : `Quadra ${pelada.court}`;
        if (locStr) texto += `*${locStr}*\n\n`;
        else texto += `\n`;
    } else {
        texto += `\n`;
    }

    texto += `Valores:\nMensalidade: R$ ${pelada.monthlyFee || 0},00\n`;
    const plans = pelada.avulsoPlans && pelada.avulsoPlans.length > 0 ? pelada.avulsoPlans : [{name: "Avulso", fee: 20}];
    if (plans && plans.length > 0) {
       plans.forEach(plan => { 
           if (plan.name !== "Avulso" || plan.fee > 0) { 
               texto += `${plan.name}: R$ ${plan.fee},00\n`; 
           } 
       });
    }

    texto += `\n*- Pagar até a segunda pelada do mês.*\n\n`;

    if (pelada.paymentMethod) { texto += `Pix: ${pelada.paymentMethod}\n\n`; } 
    else { texto += `Pix: XXX.XXX.XXX.-XX\n\n`; }

    const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18; 

    if (isVolley) {
        for (let i = 0; i < max; i++) {
            if (mensalistas[i]) { texto += `${i + 1}. *${mensalistas[i].name}*\n`; } 
            else { texto += `${i + 1}. \n`; }
        }
    } else {
        texto += `Goleiros \n`;
        const goleiros = mensalistas.filter(p => p.isSpecial);
        const numGoleiros = 3;
        for (let i = 0; i < numGoleiros; i++) {
             if (goleiros[i]) { texto += `${i + 1}- *${goleiros[i].name}*\n`; } 
             else { texto += `${i + 1}- \n`; }
        }
        
        texto += `\nLinha\n\n`;
        const linha = mensalistas.filter(p => !p.isSpecial);
        const numLinha = max > 3 ? max - 3 : 15;
        let countLinha = 1;
        
        for (let i = 0; i < linha.length; i++) {
             texto += `${countLinha}- *${linha[i].name}*\n`;
             countLinha++;
        }
        for (let i = countLinha; i <= numLinha; i++) {
             texto += `${i}- \n`;
        }
    }

    texto += `\nEspera \n1- \n2- \n3- \n4- \n5- \n`;

    return texto;
}

async function gerarTextoListaRenovacao() {
    const pelada = await getPeladaDoFirebase();
    if (!pelada) return 'Erro ao obter dados do grupo.';

    const gameDayNum = pelada.gameDay !== undefined ? pelada.gameDay : 3;
    const nomeMes = obterNomeMesProximoJogo(gameDayNum);
    const mensalistas = await getMensalistasDoFirebase();
    const isVolley = String(pelada.sport || "futebol") === "volei";

    let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;
    const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18; 
    
    if (isVolley) {
        for (let i = 0; i < max; i++) {
            if (mensalistas[i]) { texto += `${i + 1}. *${mensalistas[i].name}*\n`; } 
            else { texto += `${i + 1}. \n`; }
        }
    } else {
        const linha = mensalistas.filter(p => !p.isSpecial);
        const numLinha = max > 3 ? max - 3 : 15;
        
        for (let i = 0; i < numLinha; i++) {
             if (linha[i]) { texto += `${i + 1}- *${linha[i].name}*\n`; } 
             else { texto += `${i + 1}- \n`; }
        }
    }

    texto += `\n------------------------\nLista de espera pra mensalista \n1. \n2. \n3. \n \nQuem for continuar dá um 👍🏻, quem quiser virar coloca o nome e quem for sair tira o nome.`;
    return texto;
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
    const diaDoMes = hoje.getDate();
    // Envia lista de renovação na primeira semana do mês
    if (diaDoMes >= 1 && diaDoMes <= 7) {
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
                    .btn-reset { background-color: #ff3b30; margin-top: 30px;}
                    .btn-reset:hover { background-color: #cc2f26; }
                </style>
            </head>
            <body>
                <div class="card">
                    <h2 style="margin-top:0; color: #333;">🤖 Painel do Bot</h2>
                    <p style="color: #666; font-size: 14px; margin-bottom: 25px;">Modo Hibernação Ativo. O seu celular não perderá notificações.</p>
                    
                    <button class="btn-lista" onclick="fetch('/send-lista').then(()=>alert('Comando Enviado! Verifique o grupo.'))">
                        📅 Disparar Lista Semanal
                    </button>
                    
                    <button class="btn-renov" onclick="fetch('/send-renovacao').then(()=>alert('Comando Enviado! Verifique o grupo.'))">
                        🔄 Disparar Lista Renovação
                    </button>

                    <hr style="margin: 20px 0; border: 0; border-top: 1px solid #eee;">
                    <p style="color: #666; font-size: 12px; margin-bottom: 5px;">Bot travou, não gera QR Code ou bloqueia notificações?</p>
                    <button class="btn-reset" onclick="if(confirm('Tem certeza? Isso vai deslogar o bot e gerar um QR Code novo.')) { window.location.href='/reset'; }">
                        🔌 Forçar Desconexão (Reset)
                    </button>
                </div>
            </body>
        </html>
    `);
});

app.get('/qrcode', (req, res) => {
    if (!qrCodeImage) {
        return res.send(`
            <div style="font-family:sans-serif;text-align:center;padding:50px;">
                <h2>Aguardando QR Code...</h2>
                <p>O WhatsApp pode já estar conectado de forma oculta, ou o servidor está gerando a imagem.</p>
                <button onclick="window.location.reload()" style="padding:10px 20px; font-weight:bold; cursor:pointer;">Atualizar Página</button>
                <br><br>
                <a href="/" style="color: blue; text-decoration: underline;">Voltar para o Menu Inicial</a>
            </div>
        `);
    }
    res.send(`
        <html>
            <body style="display:flex;justify-content:center;align-items:center;height:100vh;background-color:#f0f0f0;flex-direction:column;font-family:sans-serif;">
                <h2>Escaneie o QR Code no seu WhatsApp:</h2>
                <img src="${qrCodeImage}" alt="QR Code WhatsApp" style="border: 10px solid white; border-radius: 8px; box-shadow: 0 4px 6px rgba(0,0,0,0.1); width: 300px; height: 300px;"/>
                <p>Atualize a pagina se o QR Code expirar.</p>
                <button onclick="window.location.reload()" style="padding:10px 20px; margin-top: 10px; cursor:pointer;">Atualizar Imagem</button>
            </body>
        </html>
    `);
});

app.get('/reset', async (req, res) => {
    try {
        await pool.query('DELETE FROM whatsapp_auth;');
        qrCodeImage = '';
        
        if (sock) {
            sock.end(undefined);
            sock = null;
        }
        
        // Força o bot a acordar para gerar um QR Code novo
        ensureConnection();
        
        res.send(`
            <div style="font-family:sans-serif;text-align:center;padding:50px;">
                <h2 style="color: green;">Sessão apagada com sucesso! 🧹</h2>
                <p>O servidor vai iniciar a geração do QR Code nos próximos segundos.</p>
                <p>Aguarde uns 15 segundos e <a href="/qrcode" style="color:blue;">clique aqui para ver o novo QR Code</a>.</p>
            </div>
        `);
    } catch (error) {
        res.send('<h2 style="color: red;">Erro ao apagar banco de dados.</h2>' + error.message);
    }
});

app.get('/send-lista', async (req, res) => {
    const texto = await gerarTextoListaSemanal();
    const enviado = await enviarMensagem(texto);
    if (enviado) return res.status(200).json({ status: 'Sucesso', mensagem: 'Enviado' });
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha no envio' });
});

app.get('/send-renovacao', async (req, res) => {
    const texto = await gerarTextoListaRenovacao();
    const enviado = await enviarMensagem(texto);
    if (enviado) return res.status(200).json({ status: 'Sucesso', mensagem: 'Enviado' });
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha no envio' });
});

app.post('/send-custom', async (req, res) => {
    const { text } = req.body;
    if (!text) return res.status(400).json({ status: 'Erro', mensagem: 'Texto não fornecido' });
    const enviado = await enviarMensagem(text);
    if (enviado) return res.status(200).json({ status: 'Sucesso', mensagem: 'Enviado' });
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha no envio' });
});

// =========================================================================
// INICIALIZAÇÃO
// =========================================================================
app.listen(PORT, () => {
    console.log(`🚀 Servidor rodando na porta ${PORT}`);
    
    // Tenta iniciar a conexão silenciosamente.
    // Se não tiver login, ele vai ficar aguardando o QR Code na aba /qrcode.
    // Se tiver login, ele conecta e desconecta sozinho em 10 segundos.
    ensureConnection();
});
