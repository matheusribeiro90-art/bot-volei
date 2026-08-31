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
let isGeneratingQR = false; 

// =========================================================================
// INICIALIZAÇÃO FIREBASE ADMIN
// =========================================================================
const PELADA_ID = '1777572541567'; // O ID do seu grupo principal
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
// BANCO DE DADOS (PERSISTÊNCIA DE SESSÃO)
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
// MODO "DISPARO RÁPIDO": CONECTA, ENVIA E MORRE (PROTEGE NOTIFICAÇÕES)
// =========================================================================
const GRUPO_JID = '120363430234145988@g.us'; 

async function dispararMensagemOnDemand(texto) {
    return new Promise(async (resolve) => {
        console.log("⚡ Acordando o WhatsApp para disparo rápido...");
        const { state, saveCreds } = await usePostgresAuthState();
        
        const socket = makeWASocket({
            auth: state,
            printQRInTerminal: false,
            syncFullHistory: false,
            markOnlineOnConnect: false, // Fica invisível
            generateHighQualityLinkPreview: false,
            browser: Browsers.macOS('Desktop'),
        });

        socket.ev.on('creds.update', saveCreds);

        let timeout = setTimeout(() => {
            console.log("⏳ Timeout: Demorou muito para conectar. Abortando...");
            if(socket.ws) socket.ws.close();
            resolve(false);
        }, 25000);

        socket.ev.on('connection.update', async (update) => {
            const { connection, qr } = update;

            if (qr) {
                console.log("🚨 Sessão inexistente! Não posso enviar a mensagem. O admin precisa ler o QR Code.");
                clearTimeout(timeout);
                if(socket.ws) socket.ws.close(); 
                resolve(false);
            }

            if (connection === 'open') {
                clearTimeout(timeout);
                console.log("✅ Conectado! Disparando a mensagem agora...");
                try {
                    await socket.sendMessage(GRUPO_JID, { text: texto });
                    console.log("✅ Mensagem enviada com sucesso no grupo!");
                } catch (e) {
                    console.error("❌ Falha no envio:", e.message);
                }
                
                // Assassina a conexão após 2 segundos para liberar o celular
                setTimeout(() => {
                    console.log("💤 Missão cumprida. Desligando a conexão do WhatsApp Web...");
                    if(socket.ws) socket.ws.close();
                    resolve(true);
                }, 2000);
            }
        });
    });
}

// =========================================================================
// ROTINA DE LEITURA DO QR CODE (SÓ RODA NO PAINEL)
// =========================================================================
async function iniciarPareamentoQRCode() {
    if (isGeneratingQR) return; 
    isGeneratingQR = true;
    qrCodeImage = '';

    console.log("📸 Iniciando modo de Pareamento de QR Code...");
    const { state, saveCreds } = await usePostgresAuthState();
    
    const socket = makeWASocket({
        auth: state,
        printQRInTerminal: false,
        syncFullHistory: false,
        browser: Browsers.macOS('Desktop'),
    });

    socket.ev.on('creds.update', saveCreds);

    socket.ev.on('connection.update', (update) => {
        const { connection, qr, lastDisconnect } = update;

        if (qr) {
            QRCode.toDataURL(qr, (err, url) => {
                if (!err) qrCodeImage = url;
            });
        }

        if (connection === 'open') {
            console.log("🎉 Pareamento concluído! O Banco de Dados já tem a sua sessão.");
            qrCodeImage = '';
            
            // Depois de ler o código, aguardamos 60 segundos para ele sincronizar e matamos a conexão!
            setTimeout(() => {
                console.log("💤 Desligando conexão de pareamento. Pronto para Modo Fantasma.");
                isGeneratingQR = false;
                if(socket.ws) socket.ws.close();
            }, 60000);
        }

        if (connection === 'close') {
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            const shouldReconnect = (statusCode !== DisconnectReason.loggedOut);
            
            if (shouldReconnect) {
                console.log(`⚠️ Conexão fechada. Código: ${statusCode}. Reconectar? ${shouldReconnect}`);
                console.log('🔄 Reiniciando a conexão em 2 segundos para completar o pareamento...');
                isGeneratingQR = false;
                setTimeout(iniciarPareamentoQRCode, 2000);
            } else {
                isGeneratingQR = false;
                console.log("🛑 Conexão de pareamento fechada.");
            }
        }
    });
}

// =========================================================================
// FUNÇÕES DO FIREBASE (DADOS DINÂMICOS DA PELADA)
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
                mensalistas.push({
                    name: jogador.name.trim(),
                    isSpecial: jogador.isSpecial || false
                });
            }
        });
        
        // Retorna a lista de objetos ordenados alfabeticamente
        return mensalistas.sort((a, b) => a.name.localeCompare(b.name));
    } catch (error) {
        console.error('❌ Erro no Firebase:', error);
        return [];
    }
}

function obterProximaDataPorDia(gameDayNum) {
    const hoje = new Date();
    let diasAteJogo = gameDayNum - hoje.getDay();
    if (diasAteJogo <= 0) diasAteJogo += 7;
    
    const proximoJogo = new Date(hoje);
    proximoJogo.setDate(hoje.getDate() + diasAteJogo);
    
    const dia = String(proximoJogo.getDate()).padStart(2, '0');
    const mes = String(proximoJogo.getMonth() + 1).padStart(2, '0');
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

// =========================================================================
// GERAÇÃO DE TEXTO INTELIGENTE (FUTEBOL VS VÔLEI)
// =========================================================================
async function gerarTextoListaSemanal() {
    const pelada = await getPeladaDoFirebase();
    if (!pelada) return 'Erro ao obter dados do grupo.';
    
    const gameDayNum = pelada.gameDay !== undefined ? pelada.gameDay : 3;
    const dataJogo = obterProximaDataPorDia(gameDayNum);
    const diasDaSemana = ["Domingo", "Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado"];
    const nomeDia = diasDaSemana[gameDayNum];

    const mensalistas = await getMensalistasDoFirebase();
    const isVolley = String(pelada.sport || "futebol") === "volei";

    let texto = `*Pelada ${nomeDia.toLowerCase()} ${dataJogo} ${pelada.time || ""}*\n`;
    
    if (pelada.location || pelada.court) {
        let locStr = pelada.name || pelada.location || "Arena";
        if (pelada.location && pelada.name) locStr += ` - ${pelada.location}`;
        if (pelada.court) locStr += ` - Quadra ${pelada.court}`;
        texto += `*${locStr}*\n\n`;
    } else {
        texto += `\n`;
    }

    texto += `Valor:\n${pelada.monthlyFee || 0},00 (mensal)\n`;
    const plans = pelada.avulsoPlans && pelada.avulsoPlans.length > 0 ? pelada.avulsoPlans : [{name: "avulso", fee: 25}];
    if (plans && plans.length > 0) {
       plans.forEach(plan => { if (plan.name !== "Avulso" || plan.fee > 0) { texto += `${plan.fee},00 (${plan.name.toLowerCase()})\n`; } });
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
        // Formato Futebol
        texto += `Goleiros \n`;
        const goleiros = mensalistas.filter(p => p.isSpecial);
        const numGoleiros = 3;
        for (let i = 0; i < numGoleiros; i++) {
             if (goleiros[i]) { texto += `${i + 1}- *${goleiros[i].name}*\n`; } 
             else { texto += `${i + 1}- \n`; }
        }
        
        texto += `\nLinha\n\n`;
        const linha = mensalistas.filter(p => !p.isSpecial);
        const numLinha = max - numGoleiros > 0 ? max - numGoleiros : 15;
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
    
    let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;
    
    const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18; 
    for (let i = 0; i < max; i++) {
        if (mensalistas[i]) { texto += `${i + 1}. *${mensalistas[i].name}*\n`; } 
        else { texto += `${i + 1}. \n`; }
    }
    
    texto += `\n------------------------\n_____________\nLista de espera pra mensalista \n1. \n2. \n3. \n \nQuem for continuar dá um 👍🏻, quem quiser virar coloca o nome e quem for sair tira o nome.`;
    return texto;
}

// =========================================================================
// AGENDAMENTOS AUTOMÁTICOS (CRON)
// =========================================================================
cron.schedule('0 12 * * 1', async () => {
    console.log("⏰ Cron disparado: Lista Semanal de Segunda-feira");
    const texto = await gerarTextoListaSemanal();
    await dispararMensagemOnDemand(texto);
});

cron.schedule('0 10 * * 6', async () => {
    const hoje = new Date();
    const proximaSemana = new Date(hoje);
    proximaSemana.setDate(hoje.getDate() + 7);

    if (hoje.getMonth() !== proximaSemana.getMonth()) {
        console.log("⏰ Cron disparado: Lista de Renovação (Último sábado do mês)");
        const texto = await gerarTextoListaRenovacao();
        await dispararMensagemOnDemand(texto);
    } else {
        console.log("Sábado ignorado. Hoje não é o último sábado do mês.");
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
                    .btn-qr { background-color: #333; margin-top: 30px;}
                    .btn-qr:hover { background-color: #000; }
                    .btn-reset { background-color: #ff3b30; }
                    .btn-reset:hover { background-color: #cc2f26; }
                </style>
            </head>
            <body>
                <div class="card">
                    <h2 style="margin-top:0; color: #333;">🏐 Painel do Bot</h2>
                    <p style="color: #666; font-size: 14px; margin-bottom: 25px;">Modo Disparo Rápido Ativado (Protege suas notificações).</p>
                    
                    <button class="btn-lista" onclick="alert('Disparando... Aguarde uns 5 segundos!'); fetch('/send-lista');">
                        📅 Disparar Lista Semanal
                    </button>
                    
                    <button class="btn-renov" onclick="alert('Disparando... Aguarde uns 5 segundos!'); fetch('/send-renovacao');">
                        🔄 Disparar Lista Renovação
                    </button>

                    <button class="btn-qr" onclick="window.location.href='/qrcode';">
                        📱 Ver / Ler QR Code
                    </button>

                    <hr style="margin: 20px 0; border: 0; border-top: 1px solid #eee;">
                    <p style="color: #666; font-size: 12px; margin-bottom: 5px;">Apenas se mudar de número ou bugar:</p>
                    <button class="btn-reset" onclick="if(confirm('Isso vai apagar a sua conexão atual. Tem a certeza?')) { window.location.href='/reset'; }">
                        🔌 Forçar Desconexão (Reset)
                    </button>
                </div>
            </body>
        </html>
    `);
});

app.get('/qrcode', (req, res) => {
    if (!qrCodeImage && !isGeneratingQR) {
        iniciarPareamentoQRCode();
    }

    if (!qrCodeImage) {
        return res.send(`
            <div style="font-family:sans-serif;text-align:center;padding:50px;">
                <h2>Acordando o WhatsApp...</h2>
                <p>Aguarde uns 5 a 10 segundos e clique em atualizar.</p>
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
                <p>Após ler o código, o sistema pode pedir para reconectar (é normal). Aguarde 60s.</p>
                <a href="/" style="padding:10px 20px; margin-top: 10px; cursor:pointer; background: #333; color: white; text-decoration: none; border-radius: 8px;">Voltar ao Menu</a>
            </body>
        </html>
    `);
});

app.get('/reset', async (req, res) => {
    try {
        await pool.query('DELETE FROM whatsapp_auth;');
        qrCodeImage = '';
        res.send(`
            <div style="font-family:sans-serif;text-align:center;padding:50px;">
                <h2 style="color: green;">Sessão apagada com sucesso! 🧹</h2>
                <p>Clique abaixo para gerar um novo QR Code.</p>
                <a href="/qrcode" style="color:blue; font-weight: bold; font-size: 18px;">Gerar Novo QR Code</a>
            </div>
        `);
    } catch (error) {
        res.send('<h2 style="color: red;">Erro ao apagar banco de dados.</h2>' + error.message);
    }
});

app.get('/send-lista', async (req, res) => {
    const texto = await gerarTextoListaSemanal();
    const enviado = await dispararMensagemOnDemand(texto);
    if (enviado) return res.status(200).json({ status: 'Sucesso', mensagem: 'Enviado' });
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha no envio' });
});

app.get('/send-renovacao', async (req, res) => {
    const texto = await gerarTextoListaRenovacao();
    const enviado = await dispararMensagemOnDemand(texto);
    if (enviado) return res.status(200).json({ status: 'Sucesso', mensagem: 'Enviado' });
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha no envio' });
});

app.post('/send-custom', async (req, res) => {
    const { text } = req.body;
    if (!text) return res.status(400).json({ status: 'Erro', mensagem: 'Texto não fornecido' });
    const enviado = await dispararMensagemOnDemand(text);
    if (enviado) return res.status(200).json({ status: 'Sucesso', mensagem: 'Enviado' });
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha no envio' });
});

app.listen(PORT, () => {
    console.log(`🚀 Servidor Express rodando na porta ${PORT}`);
    console.log(`💤 O WhatsApp está dormindo para poupar suas notificações.`);
});
