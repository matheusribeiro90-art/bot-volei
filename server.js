const { default: makeWASocket, useMultiFileAuthState, DisconnectReason } = require('@whiskeysockets/baileys');
const express = require('express');
const qrcode = require('qrcode');
const cron = require('node-cron');
const fs = require('fs');
const path = require('path');

const app = express();
const port = process.env.PORT || 3000;

let sock = null;
let qrCodeData = '';
let isConnected = false;

// ==========================================
// LISTA ÚNICA E OFICIAL DE MENSALISTAS (18 NOMES)
// ==========================================
const mensalistas = [
  "Samarone",
  "Caique",
  "Pedro Schetinni",
  "Katia",
  "Deivid",
  "Henrique",
  "Aline",
  "Giovanni",
  "Max",
  "Cici",
  "Samuel",
  "Renan",
  "Thais",
  "Isabela",
  "Luan",
  "Ramon",
  "Rachel",
  "Naru"
];

const JID_GRUPO = '120363430234145988@g.us';

// Função para pegar a data da próxima quarta-feira (DD/MM)
function getProximaQuarta() {
  const hoje = new Date();
  const diaSemana = hoje.getDay(); // 0 = Dom, 1 = Seg, ... 3 = Qua
  const diasAteQuarta = (3 - diaSemana + 7) % 7;
  const quarta = new Date(hoje);
  quarta.setDate(hoje.getDate() + diasAteQuarta);

  const dia = String(quarta.getDate()).padStart(2, '0');
  const mes = String(quarta.getMonth() + 1).padStart(2, '0');
  return `${dia}/${mes}`;
}

// Conexão com o WhatsApp
async function connectToWhatsApp() {
  const { state, saveCreds } = await useMultiFileAuthState('auth_info');

  sock = makeWASocket({
    auth: state,
    printQRInTerminal: true,
    connectTimeoutMs: 60000,
    defaultQueryTimeoutMs: 60000
  });

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('connection.update', (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      qrcode.toDataURL(qr, (err, url) => {
        if (!err) qrCodeData = url;
      });
    }

    if (connection === 'close') {
      isConnected = false;
      const statusCode = lastDisconnect?.error?.output?.statusCode;
      const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
      
      console.log(`Conexão fechada. Motivo: ${statusCode}. Reconectando: ${shouldReconnect}`);
      
      if (shouldReconnect) {
        setTimeout(connectToWhatsApp, 5000);
      } else {
        console.log('Sessão encerrada/deslogada. Acesse /reset para limpar e gerar novo QR Code.');
      }
    } else if (connection === 'open') {
      console.log('WhatsApp conectado com sucesso!');
      isConnected = true;
      qrCodeData = '';
    }
  });
}

connectToWhatsApp();

// ROTA PRINCIPAL
app.get('/', (req, res) => {
  res.send('Bot de Volei online!');
});

// ROTA QR CODE
app.get('/qrcode', (req, res) => {
  if (isConnected) {
    res.send('<h2>WhatsApp já está conectado com sucesso!</h2>');
  } else if (qrCodeData) {
    res.send(`<h2>Escaneie o QR Code abaixo com o seu celular:</h2><br><img src="${qrCodeData}"/>`);
  } else {
    res.send('<h2>Aguardando geração do QR Code... Recarregue a página em 5 segundos.</h2>');
  }
});

// ROTA PARA APAGAR SESSÃO ANTIGA E FORÇAR NOVO QR CODE
app.get('/reset', (req, res) => {
  try {
    const authPath = path.join(__dirname, 'auth_info');
    if (fs.existsSync(authPath)) {
      fs.rmSync(authPath, { recursive: true, force: true });
    }
    isConnected = false;
    qrCodeData = '';
    connectToWhatsApp();
    res.send('<h2>Sessão limpa com sucesso! Acesse <a href="/qrcode">/qrcode</a> para escanear o novo código.</h2>');
  } catch (error) {
    res.status(500).send('Erro ao resetar sessão: ' + error.message);
  }
});

// FUNÇÃO PARA ENVIAR LISTA SEMANAL
async function dispararListaSemanal() {
  if (!sock || !isConnected) {
    throw new Error('WhatsApp não está conectado no momento. Acesse /qrcode para conectar.');
  }

  const dataQuarta = getProximaQuarta();
  
  let mensagem = `Voleizinho quarta (${dataQuarta})\n`;
  mensagem += `*Quadra 7 (20h às 23h)*\n\n`;
  mensagem += `Mensal: R$67\n`;
  mensagem += `Avulso 2h: R$20\n`;
  mensagem += `Avulso 3h: R$25\n\n`;
  mensagem += `PIX: 107.917.826-03\n\n`;
  mensagem += `*• - Pagar ate a segunda pelada do mês*\n`;

  mensalistas.forEach((nome, i) => {
    mensagem += `${i + 1}. *${nome}*\n`;
  });

  mensagem += `----------------------\n`;
  mensagem += `Lista de espera\n`;
  mensagem += `1. \n2. \n3. \n4.`;

  await sock.sendMessage(JID_GRUPO, { text: mensagem });
}

// FUNÇÃO PARA ENVIAR LISTA DE RENOVAÇÃO
async function dispararListaRenovacao() {
  if (!sock || !isConnected) {
    throw new Error('WhatsApp não está conectado no momento. Acesse /qrcode para conectar.');
  }

  const meses = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];
  const mesAtual = meses[new Date().getMonth()];

  let mensagem = "```Quem vai continuar/virar mensalista de " + mesAtual + "?```\n\n";

  mensalistas.forEach((nome, i) => {
    mensagem += `${i + 1}. *${nome}*\n`;
  });

  mensagem += `------------------------\n`;
  mensagem += `_____________\n`;
  mensagem += `Lista de espera pra mensalista \n`;
  mensagem += `1. \n2. \n3. \n\n`;
  mensagem += `Quem for continuar de um 👍🏻, quem quiser virar coloca o nome e quem for sair so tira o seu nome`;

  await sock.sendMessage(JID_GRUPO, { text: mensagem });
}

// ROTAS PARA DISPARO MANUAL (POST E GET)
app.all('/send-lista', async (req, res) => {
  try {
    await dispararListaSemanal();
    res.json({ status: 'Sucesso', mensagem: 'Lista semanal enviada com sucesso!' });
  } catch (error) {
    console.error('Erro ao enviar lista semanal:', error.message);
    res.status(500).json({ status: 'Erro', detalhe: error.message });
  }
});

app.all('/send-renovacao', async (req, res) => {
  try {
    await dispararListaRenovacao();
    res.json({ status: 'Sucesso', mensagem: 'Lista de renovação enviada com sucesso!' });
  } catch (error) {
    console.error('Erro ao enviar lista de renovação:', error.message);
    res.status(500).json({ status: 'Erro', detalhe: error.message });
  }
});

// AGENDAMENTOS AUTOMÁTICOS (CRON)
// Segunda-feira às 12:00
cron.schedule('0 12 * * 1', () => {
  console.log('Executando envio automático da lista semanal...');
  dispararListaSemanal().catch(err => console.error('Erro no cron semanal:', err.message));
});

// Primeiro sábado do mês às 10:00
cron.schedule('0 10 1-7 * 6', () => {
  console.log('Executando envio automático da lista de renovação...');
  dispararListaRenovacao().catch(err => console.error('Erro no cron de renovação:', err.message));
});

app.listen(port, () => {
  console.log(`Servidor rodando na porta ${port}`);
});