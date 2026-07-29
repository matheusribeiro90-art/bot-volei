const express = require('express');
const { default: makeWASocket, useMultiFileAuthState, DisconnectReason, BufferJSON } = require('@whiskeysockets/baileys');
const cron = require('node-cron');
const QRCode = require('qrcode');
const fs = require('fs');
const path = require('path');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3000;

// Variavel global para armazenar a imagem do QR Code
let qrCodeImage = '';

// Pasta local da sessão
const AUTH_DIR = path.join(__dirname, 'auth_info');

// =========================================================================
// LISTA DE MENSALISTAS DE VOLEI (18 Jogadores)
// =========================================================================
const MENSALISTAS_PADRAO = [
    'Samarone',
    'Caíque',
    'Pedro Schetinni',
    'Katia',
    'Deivid',
    'Henrique',
    'Aline',
    'Giovanni',
    'Max',
    'Cici',
    'Samuel',
    'Renan',
    'Thais',
    'Isabela',
    'Luan',
    'Ramon',
    'Rachel',
    'Naru'
];

// ID do Grupo do WhatsApp
const GRUPO_JID = '120363430234145988@g.us'; 

let sock;

async function connectToWhatsApp() {
    // Restaura a sessão da variável de ambiente se ela existir no Render
    if (process.env.WHATSAPP_SESSION && !fs.existsSync(AUTH_DIR)) {
        try {
            fs.mkdirSync(AUTH_DIR, { recursive: true });
            const sessionData = JSON.parse(
                Buffer.from(process.env.WHATSAPP_SESSION, 'base64').toString('utf-8'),
                BufferJSON.reviver
            );

            for (const [file, content] of Object.entries(sessionData)) {
                fs.writeFileSync(path.join(AUTH_DIR, file), JSON.stringify(content));
            }
            console.log('✅ Sessão do WhatsApp restaurada a partir da variável de ambiente!');
        } catch (err) {
            console.error('❌ Erro ao restaurar a sessão da variável:', err);
        }
    }

    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);

    sock = makeWASocket({
        auth: state,
        printQRInTerminal: false
    });

    sock.ev.on('creds.update', async () => {
        await saveCreds();

        // Exporta a sessão em Base64 para os Logs do Render
        try {
            if (fs.existsSync(AUTH_DIR)) {
                const files = fs.readdirSync(AUTH_DIR);
                const sessionObj = {};

                for (const file of files) {
                    const filePath = path.join(AUTH_DIR, file);
                    if (fs.statSync(filePath).isFile()) {
                        const content = fs.readFileSync(filePath, 'utf-8');
                        sessionObj[file] = JSON.parse(content, BufferJSON.replacer);
                    }
                }

                const sessionBase64 = Buffer.from(JSON.stringify(sessionObj)).toString('base64');
                console.log('\n=== COPIE A LINHA ABAIXO PARA O RENDER (WHATSAPP_SESSION) ===');
                console.log(sessionBase64);
                console.log('=============================================================\n');
            }
        } catch (e) {
            // Ignora leituras temporárias em lote
        }
    });

    sock.ev.on('connection.update', (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            // Converte o QR code em uma imagem base64 para exibir no /qrcode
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
            console.log('✅ WhatsApp conectado com sucesso!');
            qrCodeImage = ''; // Limpa o QR Code apos conectar
        }
    });
}

// =========================================================================
// LOGICA E FORMATACAO DAS LISTAS
// =========================================================================

// Gerador da Lista Semanal Padrao
function gerarTextoListaSemanal() {
    let texto = `*LISTA DA PELADA / VOLEI*\n\n`;
    
    // Primeiras 18 vagas para os mensalistas
    MENSALISTAS_PADRAO.slice(0, 18).forEach((nome, index) => {
        texto += `${index + 1}. ${nome}\n`;
    });

    // Completa ate a vaga 18 se a lista tiver menos de 18 nomes
    for (let i = MENSALISTAS_PADRAO.length; i < 18; i++) {
        texto += `${i + 1}. \n`;
    }

    texto += `\n*LISTA DE ESPERA*\n`;
    texto += `19. \n20. \n`;

    return texto;
}

// Gerador da Lista de Renovacao Mensal
function gerarTextoListaRenovacao() {
    const meses = ['JANEIRO', 'FEVEREIRO', 'MARCO', 'ABRIL', 'MAIO', 'JUNHO', 'JULHO', 'AGOSTO', 'SETEMBRO', 'OUTUBRO', 'NOVEMBRO', 'DEZEMBRO'];
    const mesAtual = meses[new Date().getMonth()];

    let texto = `*RENOVACAO MENSALISTAS - ${mesAtual}*\n\n`;
    texto += `Atencao mensalistas, confirmem a renovacao para o proximo mes!\n\n`;
    
    MENSALISTAS_PADRAO.slice(0, 18).forEach((nome, index) => {
        texto += `${index + 1}. ${nome}\n`;
    });

    for (let i = MENSALISTAS_PADRAO.length; i < 18; i++) {
        texto += `${i + 1}. \n`;
    }

    texto += `\n*LISTA DE ESPERA*\n`;
    texto += `19. \n20. \n`;

    return texto;
}

// Funcao auxiliar de envio de mensagem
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

// Toda Segunda-feira as 12:00 -> Envia Lista Semanal
cron.schedule('0 12 * * 1', async () => {
    console.log('⏰ Disparando lista semanal agendada (Segunda-feira 12h)...');
    const texto = gerarTextoListaSemanal();
    await enviarMensagem(texto);
});

// Todo Sabado as 10:00 -> Verifica se e o sabado antes da primeira quarta e dispara Renovacao
cron.schedule('0 10 * * 6', async () => {
    const hoje = new Date();
    const diaDoMes = hoje.getDate();
    
    // Se estiver entre o dia 1 e 7, e o sabado que antecede a primeira quarta-feira do mes
    if (diaDoMes >= 1 && diaDoMes <= 7) {
        console.log('⏰ Disparando lista de renovacao mensal agendada...');
        const texto = gerarTextoListaRenovacao();
        await enviarMensagem(texto);
    }
});

// =========================================================================
// ROTAS HTTP (API)
// =========================================================================

app.get('/', (req, res) => {
    res.send('Bot de Volei online!');
});

// Rota visual para escaneamento do QR Code no navegador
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

// Rota manual para disparar a lista semanal via requisicao
app.post('/send-lista', async (req, res) => {
    const texto = gerarTextoListaSemanal();
    const enviado = await enviarMensagem(texto);
    if (enviado) {
        return res.status(200).json({ status: 'Sucesso', mensagem: 'Lista semanal enviada!' });
    }
    return res.status(500).json({ status: 'Erro', mensagem: 'Falha ao enviar mensagem.' });
});

// Rota manual para disparar a lista de renovacao via requisicao
app.post('/send-renovacao', async (req, res) => {
    const texto = gerarTextoListaRenovacao();
    const enviado = await enviarMensagem(texto);
    if (enviado) {
        return res.status(200).json({ status: 'Sucesso', mensagem: 'Lista de renovacao enviada!' });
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
