const express = require('express');
const cron = require('node-cron');
const qrcode = require('qrcode-terminal');
const { 
    default: makeWASocket, 
    useMultiFileAuthState, 
    DisconnectReason, 
    fetchLatestWaWebVersion 
} = require('@whiskeysockets/baileys');

const app = express();
app.use(express.json());

let sock;

async function connectToWhatsApp() {
    const { state, saveCreds } = await useMultiFileAuthState('auth_info');

    const { version, isLatest } = await fetchLatestWaWebVersion().catch(() => ({ 
        version: [2, 3000, 1015901307], 
        isLatest: false 
    }));
    
    console.log(`ℹ️ Usando WhatsApp Web v${version.join('.')}` + (isLatest ? ' (Mais recente)' : ''));

    sock = makeWASocket({
        version,
        auth: state,
        browser: ['Ubuntu', 'Chrome', '20.0.04']
    });

    sock.ev.on('connection.update', (update) => {
        const { connection, lastDisconnect, qr } = update;
        
        if (qr) {
            console.log('⚡ QR Code gerado! Escaneie pelo WhatsApp no celular:\n');
            qrcode.generate(qr, { small: true });
        }

        if (connection === 'close') {
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            const isLoggedOut = statusCode === DisconnectReason.loggedOut || statusCode === 405 || statusCode === 403;
            
            console.log(`❌ Conexão fechada. Código: ${statusCode}. Reconectando: ${!isLoggedOut}`);
            
            if (!isLoggedOut) {
                connectToWhatsApp();
            } else {
                console.log('⚠️ Sessão expirada/derrubada. Apague a pasta auth_info e rode node server.js novamente.');
            }
        } else if (connection === 'open') {
            console.log('✅ API do WhatsApp conectada com sucesso!');
        }
    });

    sock.ev.on('creds.update', saveCreds);
}

connectToWhatsApp();

// ID do grupo do WhatsApp
const TARGET_GROUP = "120363430234145988@g.us";

// 📌 FONTE ÚNICA DE MENSALISTAS
const MENSALISTAS_PADRAO = [
    "Samarone", "Caíque", "Pedro Schetinni", "Katia", "Deivid",
    "Henrique", "Aline", "Giovanni", "Max", "Cici",
    "Samuel", "Renan", "Thais", "Isabela", "Luan",
    "Ramon", "Rachel", "Naru"
];

const MESES = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];

// --- AUXILIAR: CALCULA A PRÓXIMA QUARTA-FEIRA ---
function getProximaQuartaData() {
    const hoje = new Date();
    const diaSemana = hoje.getDay(); // 0 = Dom, 1 = Seg, 6 = Sáb
    
    let diasAteQuarta = (3 - diaSemana + 7) % 7;
    if (diasAteQuarta === 0) diasAteQuarta = 7;

    const proximaQuarta = new Date(hoje);
    proximaQuarta.setDate(hoje.getDate() + diasAteQuarta);

    const dia = String(proximaQuarta.getDate()).padStart(2, '0');
    const mes = String(proximaQuarta.getMonth() + 1).padStart(2, '0');

    return {
        textoData: `${dia}/${mes}`,
        dataObjeto: proximaQuarta
    };
}

// --- 1. FUNÇÃO DA LISTA SEMANAL DA PELADA ---
async function dispararListaSemanal(cabecalhoTexto) {
    if (!sock) {
        throw new Error("WhatsApp ainda não foi inicializado.");
    }

    const { textoData } = getProximaQuartaData();
    const dataTexto = cabecalhoTexto || `Voleizinho quarta (${textoData})`;

    const listaMensalistas = MENSALISTAS_PADRAO
        .map((nome, index) => `${index + 1}. *${nome}*`)
        .join('\n');

    const mensagemFinal = `${dataTexto}
*Quadra 7 (20h às 23h)*

Mensal: R$67
Avulso 2h: R$20
Avulso 3h: R$25

PIX: 107.917.826-03

*• - Pagar ate a segunda pelada do mês*
${listaMensalistas}
----------------------
Lista de espera
1. 
2. 
3. 
4. `;

    await sock.sendMessage(TARGET_GROUP, { text: mensagemFinal });
    console.log(`⚽ Lista semanal enviada! (${dataTexto})`);
}

// --- 2. FUNÇÃO DA LISTA DE RENOVAÇÃO MENSAL ---
async function dispararRenovacaoMensal(nomeMesCustom) {
    if (!sock) {
        throw new Error("WhatsApp ainda não foi inicializado.");
    }

    const LIMITE_MENSALISTAS = 18;
    const linhas = [];

    for (let i = 0; i < LIMITE_MENSALISTAS; i++) {
        const numero = i + 1;
        if (MENSALISTAS_PADRAO[i]) {
            linhas.push(`${numero}. *${MENSALISTAS_PADRAO[i]}*`);
        } else {
            linhas.push(`${numero}. `);
        }
    }

    const listaFormatada = linhas.join('\n');

    const { dataObjeto } = getProximaQuartaData();
    const mesNome = nomeMesCustom || MESES[dataObjeto.getMonth()];

    const mensagemFinal = `*Quem vai continuar/virar mensalista de ${mesNome}?*

${listaFormatada}
------------------------
_____________
Lista de espera pra mensalista 
1. Max 
2. 
3. 

Quem for continuar de um 👍🏻, quem quiser virar coloca o nome e quem for sair so tira o seu nome`;

    await sock.sendMessage(TARGET_GROUP, { text: mensagemFinal });
    console.log(`🔄 Lista de renovação enviada para o mês de ${mesNome}!`);
}

// --- ROTAS HTTP PARA TESTE MANUAL ---
app.post('/send-lista', async (req, res) => {
    try {
        await dispararListaSemanal(req.body ? req.body.cabecalhoData : undefined);
        return res.status(200).json({ status: 'sucesso' });
    } catch (error) {
        console.error('❌ Erro no endpoint /send-lista:', error);
        return res.status(500).json({ error: error.message || 'Falha ao enviar a lista semanal.' });
    }
});

app.post('/send-renovacao', async (req, res) => {
    try {
        await dispararRenovacaoMensal(req.body ? req.body.mes : undefined);
        return res.status(200).json({ status: 'sucesso' });
    } catch (error) {
        console.error('❌ Erro no endpoint /send-renovacao:', error);
        return res.status(500).json({ error: error.message || 'Falha ao enviar a lista de renovação.' });
    }
});

// --- CRON JOBS (NOVOS HORÁRIOS AUTOMÁTICOS) ---

// Segunda-feira às 12:00 (Meio-dia) - Dispara a lista semanal
cron.schedule('0 12 * * 1', () => {
    console.log('⏰ Executando agendamento: Lista Semanal (Segunda 12h)...');
    dispararListaSemanal().catch(err => console.error('Erro no cron semanal:', err));
});

// Sábado às 10:00 - Dispara renovação mensal se a próxima quarta for a 1ª do mês (dias 1 a 7)
cron.schedule('0 10 * * 6', () => {
    const { dataObjeto } = getProximaQuartaData();
    if (dataObjeto.getDate() <= 7) {
        console.log('⏰ Executando agendamento: Renovação Mensal (Sábado 10h)...');
        dispararRenovacaoMensal().catch(err => console.error('Erro no cron mensal:', err));
    }
});

const PORT = 3000;
app.listen(PORT, () => {
    console.log(`🚀 Servidor rodando na porta ${PORT}`);
});