require('dotenv').config();
const express = require('express');
const {
  default: makeWASocket,
  DisconnectReason,
  BufferJSON,
  initAuthCreds,
  proto,
  fetchLatestBaileysVersion,
  Browsers,
} = require('@whiskeysockets/baileys');
const cron = require('node-cron');
const QRCode = require('qrcode');
const { Pool } = require('pg');
const cors = require('cors');

const { initializeApp, cert } = require('firebase-admin/app');
const { getFirestore } = require('firebase-admin/firestore');
const { getAuth } = require('firebase-admin/auth');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;

// =========================================================================
// INICIALIZAÇÃO FIREBASE ADMIN (Para ler dados da pelada e validar login)
// =========================================================================
const APP_ID = 'meu-pelada-manager';
const firebaseBase64 = process.env.FIREBASE_CREDENTIALS_BASE64;
let db;
let fbAuth;

try {
  if (firebaseBase64) {
    const decodedKey = Buffer.from(firebaseBase64, 'base64').toString('utf-8');
    const serviceAccount = JSON.parse(decodedKey);
    const fbApp = initializeApp({ credential: cert(serviceAccount) });
    db = getFirestore(fbApp);
    fbAuth = getAuth(fbApp);
    console.log('✅ Firebase Admin conectado com sucesso!');
  }
} catch (error) {
  console.error('❌ Erro ao inicializar o Firebase:', error.message);
}

// =========================================================================
// SEGURANÇA: TOKEN DO FIREBASE AUTH + COMPATIBILIDADE COM BOT_API_KEY
// =========================================================================
const API_KEY = process.env.BOT_API_KEY || '';

async function requireApiKey(req, res, next) {
  // 1) Modo seguro (App Novo / Play Store): valida sessão do Firebase Auth
  const authHeader = req.headers.authorization || '';
  if (authHeader.startsWith('Bearer ') && fbAuth && db) {
    try {
      const token = authHeader.slice(7);
      const decoded = await fbAuth.verifyIdToken(token);
      const peladaId = req.params.peladaId;

      if (peladaId) {
        const snap = await db
          .doc(`artifacts/${APP_ID}/public/data/peladas/${peladaId}`)
          .get();
        const pelada = snap.data();
        const isAllowed =
          pelada &&
          (pelada.ownerId === decoded.uid ||
            (pelada.admins || []).includes(decoded.uid));

        if (!isAllowed) {
          return res
            .status(403)
            .json({ erro: 'Apenas administradores do grupo podem controlar o bot.' });
        }
      }
      return next();
    } catch {
      return res.status(401).json({ erro: 'Sessão inválida ou expirada.' });
    }
  }

  // 2) Compatibilidade temporária com o app original (usa BOT_API_KEY do Render)
  const key = req.headers['x-api-key'] || req.body?.apiKey || req.query?.apiKey;
  if (API_KEY && key === API_KEY) {
    return next();
  }

  return res.status(401).json({ erro: 'Acesso negado. Autenticação inválida.' });
}

// =========================================================================
// BANCO DE DADOS NEON (POSTGRESQL) - PROTEÇÃO CONTRA SOBRECARGA
// =========================================================================
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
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
    } catch {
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
        },
      },
    },
    saveCreds: () => writeData(creds, 'creds'),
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
  if (activeSockets.has(peladaId)) {
    return { status: 'connected', sock: activeSockets.get(peladaId) };
  }
  if (currentQrCodes.has(peladaId) && !connectionLocks.has(peladaId)) {
    return { status: 'qr', qrUrl: currentQrCodes.get(peladaId) };
  }

  if (connectionLocks.has(peladaId)) {
    await connectionLocks.get(peladaId);
    if (activeSockets.has(peladaId)) {
      return { status: 'connected', sock: activeSockets.get(peladaId) };
    }
    if (currentQrCodes.has(peladaId)) {
      return { status: 'qr', qrUrl: currentQrCodes.get(peladaId) };
    }
    return { status: 'disconnected' };
  }

  let resolveLock;
  const lockPromise = new Promise((res) => {
    resolveLock = res;
  });
  connectionLocks.set(peladaId, lockPromise);

  const timeoutId = setTimeout(() => {
    console.log(`⏳ [${peladaId}] Tempo esgotado aguardando QR Code.`);
    resolveLock();
    connectionLocks.delete(peladaId);
  }, 15000);

  console.log(`🔄 [${peladaId}] Iniciando processo de conexão...`);
  const { state, saveCreds } = await usePostgresAuthState(peladaId);

  let waVersion = [2, 3000, 1015901307];
  try {
    const { version } = await fetchLatestBaileysVersion();
    waVersion = version;
    console.log(`📡 [${peladaId}] Usando versão WhatsApp Web: ${waVersion.join('.')}`);
  } catch {
    console.warn(`⚠️ [${peladaId}] Falha ao buscar versão recente, usando fallback.`);
  }

  const sock = makeWASocket({
    version: waVersion,
    auth: state,
    printQRInTerminal: false,
    syncFullHistory: false,
    markOnlineOnConnect: false,
    browser: Browsers.macOS('Desktop'),
  });

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('connection.update', async (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      try {
        const url = await QRCode.toDataURL(qr);
        currentQrCodes.set(peladaId, url);
        clearTimeout(timeoutId);
        resolveLock();
        connectionLocks.delete(peladaId);
      } catch {
        clearTimeout(timeoutId);
        resolveLock();
        connectionLocks.delete(peladaId);
      }
    }

    if (connection === 'close') {
      const statusCode = lastDisconnect?.error?.output?.statusCode;
      console.log(`⚠️ [${peladaId}] Conexão fechada. Código: ${statusCode}`);

      activeSockets.delete(peladaId);
      currentQrCodes.delete(peladaId);
      clearTimeout(timeoutId);
      resolveLock();
      connectionLocks.delete(peladaId);

      // Código 515 (restartRequired) acontece logo após ler o QR Code! Não apagar o banco!
      if (statusCode === DisconnectReason.restartRequired || statusCode === 515) {
        console.log(
          `🔄 [${peladaId}] Reinício solicitado pelo WhatsApp após leitura do QR. Reconectando...`
        );
        setTimeout(() => ensureConnection(peladaId), 1000);
      } else if (
        statusCode === DisconnectReason.loggedOut ||
        statusCode === 401 ||
        statusCode === 403 ||
        statusCode === 405
      ) {
        console.log(`🚨 [${peladaId}] Sessão inválida ou deslogada. Apagando dados antigos...`);
        await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
      }
    } else if (connection === 'open') {
      console.log(`✅ [${peladaId}] Conectado com sucesso no WhatsApp!`);
      currentQrCodes.delete(peladaId);
      activeSockets.set(peladaId, sock);

      sock.sendPresenceUpdate('unavailable');
      clearTimeout(timeoutId);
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
    }
  }, 15000);
}

// =========================================================================
// ROTAS DA API DE WHATSAPP
// =========================================================================
app.get('/', (req, res) => {
  res.status(200).send('🤖 Servidor do Bot Gestor Pelada está Online e Rodando!');
});

app.post('/api/bot/connect/:peladaId', requireApiKey, async (req, res) => {
  const { peladaId } = req.params;
  const result = await ensureConnection(peladaId);

  if (result.status === 'qr') res.json({ status: 'qr', qrUrl: result.qrUrl });
  else if (result.status === 'connected') {
    res.json({ status: 'connected' });
    sleepConnection(peladaId);
  } else res.status(500).json({ status: 'error' });
});

app.get('/api/bot/groups/:peladaId', requireApiKey, async (req, res) => {
  const { peladaId } = req.params;
  const result = await ensureConnection(peladaId);
  if (result.status !== 'connected' || !result.sock) {
    return res.status(400).json({ erro: 'Desconectado.' });
  }
  try {
    const groups = await result.sock.groupFetchAllParticipating();
    const listaGrupos = Object.values(groups).map((g) => ({
      id: g.id,
      name: g.subject,
    }));
    sleepConnection(peladaId);
    res.json({ groups: listaGrupos });
  } catch {
    res.status(500).json({ erro: 'Erro ao buscar grupos' });
  }
});

app.post('/api/bot/disconnect/:peladaId', requireApiKey, async (req, res) => {
  const { peladaId } = req.params;
  if (activeSockets.has(peladaId)) {
    activeSockets.get(peladaId).end(undefined);
    activeSockets.delete(peladaId);
  }
  await pool.query('DELETE FROM whatsapp_auth WHERE id LIKE $1;', [`${peladaId}_%`]);
  res.json({ status: 'success' });
});

app.post('/api/bot/send/:peladaId', requireApiKey, async (req, res) => {
  const { peladaId } = req.params;
  const { text, groupId } = req.body;
  if (!text || !groupId) return res.status(400).json({ erro: 'Faltam dados.' });
  const result = await ensureConnection(peladaId);
  if (result.status !== 'connected' || !result.sock) {
    return res.status(400).json({ erro: 'Desconectado.' });
  }
  try {
    await result.sock.sendMessage(groupId, { text });
    sleepConnection(peladaId);
    res.json({ status: 'success' });
  } catch {
    res.status(500).json({ erro: 'Falha.' });
  }
});

// =========================================================================
// GERADORES DE TEXTO PARA O BOT E RELÓGIO AUTOMÁTICO (CRON)
// =========================================================================
async function getPeladaPlayers(peladaId) {
  if (!db) return [];
  try {
    const snapNum = await db
      .collection(`artifacts/${APP_ID}/public/data/players`)
      .where('peladaId', '==', Number(peladaId))
      .get();
    let jogadores = snapNum.docs.map((doc) => doc.data());

    if (jogadores.length === 0) {
      const snapStr = await db
        .collection(`artifacts/${APP_ID}/public/data/players`)
        .where('peladaId', '==', String(peladaId))
        .get();
      jogadores = snapStr.docs.map((doc) => doc.data());
    }

    return jogadores;
  } catch {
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
  return `${String(proximaData.getDate()).padStart(2, '0')}/${String(
    proximaData.getMonth() + 1
  ).padStart(2, '0')}`;
}

function normalizeEventDayMonth(dateStr, isoDate) {
  if (isoDate && /^\d{4}-\d{2}-\d{2}$/.test(String(isoDate).trim())) {
    const [, mm, dd] = String(isoDate).trim().split('-');
    return `${dd}/${mm}`;
  }
  if (!dateStr) return '';
  const clean = String(dateStr).trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(clean)) {
    const [, mm, dd] = clean.split('-');
    return `${dd}/${mm}`;
  }
  const parts = clean.split('/');
  if (parts.length >= 2) {
    const dd = parts[0].replace(/\D/g, '').padStart(2, '0');
    const mm = parts[1].replace(/\D/g, '').padStart(2, '0');
    if (dd.length === 2 && mm.length === 2) return `${dd}/${mm}`;
  }
  return '';
}

function shouldIncludeScheduledEvent(pelada, dataJogo) {
  if (!pelada.event || !pelada.event.isActive) return false;
  const scheduledDM = normalizeEventDayMonth(pelada.event.date, pelada.event.isoDate);
  // Se não tiver data definida, envia sempre; se tiver data, só envia quando bater com a data da lista
  if (!scheduledDM) return true;
  return scheduledDM === dataJogo;
}

function formatEventBlockText(pelada) {
  if (!pelada.event) return '';
  const ev = pelada.event;
  const formattedDate = normalizeEventDayMonth(ev.date, ev.isoDate) || ev.date || '';

  let block = `\n--------------------------------------\n`;
  block += `🍻 *EVENTO: ${ev.name || 'Churrasco'}*\n`;
  if (formattedDate) block += `📅 Data: ${formattedDate}\n`;
  if (ev.description && String(ev.description).trim()) {
    block += `📝 ${String(ev.description).trim()}\n`;
  }

  const showMen = ev.hasFeeMen !== undefined ? ev.hasFeeMen : Number(ev.feeMen || 0) > 0;
  const showAv = ev.hasFeeAv !== undefined ? ev.hasFeeAv : Number(ev.feeAv || 0) > 0;
  const feeMenVal = Number(ev.feeMen || 0);
  const feeAvVal = Number(ev.feeAv || 0);

  const feeParts = [];
  if (showMen && feeMenVal > 0) feeParts.push(`Mensalista R$ ${feeMenVal}`);
  if (showAv && feeAvVal > 0) feeParts.push(`Avulso R$ ${feeAvVal}`);

  if (feeParts.length > 0) {
    block += `💰 ${feeParts.length > 1 ? 'Valores' : 'Valor'}: ${feeParts.join(' | ')}\n`;
  }

  block += `\n_Coloque seu nome abaixo se for participar:_\n1.\n2.\n3.\n4.\n5.\n`;
  return block;
}

async function gerarTextoListaSemanalBot(pelada) {
  const dataJogo = obterProximaDataPorDia(
    pelada.gameDay !== undefined ? pelada.gameDay : 3
  );
  const jogadores = await getPeladaPlayers(pelada.id);
  const mensalistas = jogadores
    .filter((p) => p.type === 'mensalista')
    .sort((a, b) => String(a.name || '').localeCompare(String(b.name || '')));
  const isVolley =
    String(pelada.sport || 'futebol').trim().toLowerCase() === 'volei';

  let texto = `*${pelada.name || 'Pelada'} - ${dataJogo}`;
  if (pelada.startTime && pelada.endTime) {
    texto += ` - ${pelada.startTime} às ${pelada.endTime}`;
  } else if (pelada.time) {
    texto += ` - ${pelada.time}`;
  }
  texto += `*\n`;

  if (pelada.location || pelada.court) {
    let locStr = pelada.location || '';
    if (pelada.court) {
      locStr += locStr ? ` - Quadra ${pelada.court}` : `Quadra ${pelada.court}`;
    }
    if (locStr) texto += `*${locStr}*\n\n`;
    else texto += `\n`;
  } else {
    texto += `\n`;
  }

  texto += `Valores:\nMensalidade: R$ ${pelada.monthlyFee || 0},00\n`;
  const plans =
    pelada.avulsoPlans && pelada.avulsoPlans.length > 0
      ? pelada.avulsoPlans
      : [{ name: 'Avulso', fee: 20 }];
  plans.forEach((plan) => {
    if (plan.name !== 'Avulso' || plan.fee > 0) {
      texto += `${plan.name}: R$ ${plan.fee},00\n`;
    }
  });

  texto += `\n*- Pagar até a segunda pelada do mês.*\n\n`;
  texto += `Pix: ${pelada.paymentMethod || 'XXX.XXX.XXX.-XX'}\n\n`;

  const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18;
  if (isVolley) {
    if (
      pelada.dropoutPenaltyActive &&
      pelada.dropoutPenaltyHours &&
      pelada.dropoutPenaltyFee
    ) {
      texto += `⚠️ *Aviso:* Desistências com menos de ${pelada.dropoutPenaltyHours}h do jogo pagam multa de R$ ${pelada.dropoutPenaltyFee},00.\n\n`;
    }
    for (let i = 0; i < max; i++) {
      texto += `${i + 1}. ${mensalistas[i] ? `*${mensalistas[i].name}*` : ''}\n`;
    }
  } else {
    texto += `*Goleiros*\n`;
    if (pelada.gkPenaltyActive && pelada.gkPenaltyHours && pelada.gkPenaltyFee) {
      texto += `🧤 Desistências com menos de ${pelada.gkPenaltyHours}h pagam multa de R$ ${pelada.gkPenaltyFee},00.\n`;
    }
    const goleiros = mensalistas.filter((p) => p.isSpecial);
    for (let i = 0; i < 3; i++) {
      texto += `${i + 1}- ${goleiros[i] ? `*${goleiros[i].name}*` : ''}\n`;
    }

    texto += `\n*Linha*\n`;
    if (
      pelada.dropoutPenaltyActive &&
      pelada.dropoutPenaltyHours &&
      pelada.dropoutPenaltyFee
    ) {
      texto += `⚠️ Desistências com menos de ${pelada.dropoutPenaltyHours}h pagam multa de R$ ${pelada.dropoutPenaltyFee},00.\n`;
    }
    const linha = mensalistas.filter((p) => !p.isSpecial);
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

  if (shouldIncludeScheduledEvent(pelada, dataJogo)) {
    texto += formatEventBlockText(pelada);
  }

  return texto;
}

async function gerarTextoRenovacaoBot(pelada) {
  const meses = [
    'janeiro',
    'fevereiro',
    'março',
    'abril',
    'maio',
    'junho',
    'julho',
    'agosto',
    'setembro',
    'outubro',
    'novembro',
    'dezembro',
  ];
  const gameDayNum = pelada.gameDay !== undefined ? pelada.gameDay : 3;
  const hoje = new Date();
  let diasAteJogo = gameDayNum - hoje.getDay();
  if (diasAteJogo <= 0) diasAteJogo += 7;
  const proximoJogo = new Date(hoje);
  proximoJogo.setDate(hoje.getDate() + diasAteJogo);
  const nomeMes = meses[proximoJogo.getMonth()];

  const jogadores = await getPeladaPlayers(pelada.id);
  const mensalistas = jogadores
    .filter((p) => p.type === 'mensalista')
    .sort((a, b) => String(a.name || '').localeCompare(String(b.name || '')));
  const isVolley =
    String(pelada.sport || 'futebol').trim().toLowerCase() === 'volei';

  let texto = `\`\`\`Quem vai continuar/virar mensalista de ${nomeMes}?\`\`\`\n\n`;
  const max = pelada.maxPlayers ? Number(pelada.maxPlayers) : 18;

  if (isVolley) {
    for (let i = 0; i < max; i++) {
      texto += `${i + 1}. ${mensalistas[i] ? `*${mensalistas[i].name}*` : ''}\n`;
    }
  } else {
    const linha = mensalistas.filter((p) => !p.isSpecial);
    const numLinha = max > 3 ? max - 3 : 15;
    for (let i = 0; i < numLinha; i++) {
      texto += `${i + 1}- ${linha[i] ? `*${linha[i].name}*` : ''}\n`;
    }
  }

  texto += `\n------------------------\nLista de espera pra mensalista \n1. \n2. \n3. \n \nQuem for continuar dá um 👍🏻, quem quiser virar coloca o nome e quem for sair tira o nome.`;
  return texto;
}

// ⏰ O CRON JOB (Roda de HORA em HORA)
cron.schedule(
  '0 * * * *',
  async () => {
    if (!db) return;

    const agora = new Date();
    const diaAtual = agora.getDay(); // 0 (Dom) a 6 (Sáb)
    const horaAtual = agora.getHours();

    console.log(
      `⏰ CRON [Hora: ${horaAtual}:00] - Varrendo banco de dados para enviar listas configuradas para este horário...`
    );
    const snapshot = await db
      .collection(`artifacts/${APP_ID}/public/data/peladas`)
      .get();

    for (const doc of snapshot.docs) {
      const pelada = doc.data();
      if (!pelada.whatsappJid) continue;

      const gameDay = pelada.gameDay !== undefined ? pelada.gameDay : 3;
      const botSendTime = pelada.botSendTime || '12:00';
      const targetHour = parseInt(botSendTime.split(':')[0], 10);

      if (horaAtual !== targetHour) continue;

      const daysWeekly =
        pelada.botDaysWeekly !== undefined ? pelada.botDaysWeekly : 2;
      const daysRenewal =
        pelada.botDaysRenewal !== undefined ? pelada.botDaysRenewal : 4;

      let diaListaSemanal = gameDay - daysWeekly;
      if (diaListaSemanal < 0) diaListaSemanal += 7;

      let diaListaRenovacao = gameDay - daysRenewal;
      if (diaListaRenovacao < 0) diaListaRenovacao += 7;

      let diasAteJogo = gameDay - diaAtual;
      if (diasAteJogo <= 0) diasAteJogo += 7;
      const dataProximoJogo = new Date(agora);
      dataProximoJogo.setDate(agora.getDate() + diasAteJogo);
      const diaDoMesDoJogo = dataProximoJogo.getDate();

      // RENOVAÇÃO
      if (diaAtual === diaListaRenovacao && diaDoMesDoJogo <= 7) {
        console.log(
          `-> Enviando RENOVAÇÃO para: ${pelada.name} (Agendado para ${botSendTime})`
        );
        try {
          const textoRenovacao = await gerarTextoRenovacaoBot(pelada);
          const conn = await ensureConnection(pelada.id);
          if (conn.status === 'connected') {
            await conn.sock.sendMessage(pelada.whatsappJid, {
              text: textoRenovacao,
            });
            sleepConnection(pelada.id);
          }
        } catch (e) {
          console.error(e);
        }
      }

      // SEMANAL
      if (diaAtual === diaListaSemanal) {
        console.log(
          `-> Enviando SEMANAL para: ${pelada.name} (Agendado para ${botSendTime})`
        );
        try {
          const textoSemanal = await gerarTextoListaSemanalBot(pelada);
          const conn = await ensureConnection(pelada.id);
          if (conn.status === 'connected') {
            await conn.sock.sendMessage(pelada.whatsappJid, {
              text: textoSemanal,
            });
            sleepConnection(pelada.id);
          }
        } catch (e) {
          console.error(e);
        }
      }
    }
  },
  {
    timezone: 'America/Sao_Paulo',
  }
);

// =========================================================================
// INICIALIZAÇÃO
// =========================================================================
app.listen(PORT, () => {
  console.log(`🚀 Servidor BOT Multi-Sessão rodando na porta ${PORT}`);
});