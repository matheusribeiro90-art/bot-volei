const { default: makeWASocket, useMultiFileAuthState, DisconnectReason } = require('@whiskeysockets/baileys');
const qrcode = require('qrcode-terminal');

async function connectToWhatsApp() {
    // Salva as credenciais da sessão na pasta "auth_info" para não pedir QR Code toda vez
    const { state, saveCreds } = await useMultiFileAuthState('auth_info');

    const sock = makeWASocket({
        auth: state,
        printQRInTerminal: false // Vamos usar a biblioteca qrcode-terminal para renderizar melhor
    });

    // Evento de atualização da conexão
    sock.ev.on('connection.update', (update) => {
        const { connection, lastDisconnect, qr } = update;

        // Desenha o QR Code no terminal quando gerado
        if (qr) {
            console.log('\n--- ESCANEE O QR CODE ABAIXO COM O NÚMERO PRÉ-PAGO ---\n');
            qrcode.generate(qr, { small: true });
        }

        if (connection === 'close') {
            const shouldReconnect = (lastDisconnect?.error?.output?.statusCode !== DisconnectReason.loggedOut);
            console.log('Conexão fechada. Tentando reconectar...', shouldReconnect);
            if (shouldReconnect) {
                connectToWhatsApp();
            }
        } else if (connection === 'open') {
            console.log('\n✅ Bot conectado com sucesso ao WhatsApp!\n');
        }
    });

    // Salva as credenciais sempre que atualizadas
    sock.ev.on('creds.update', saveCreds);

    // Escuta mensagens recebidas (útil para descobrir o ID do grupo)
    sock.ev.on('messages.upsert', async ({ messages, type }) => {
        if (type === 'notify') {
            for (const msg of messages) {
                if (!msg.key.fromMe) {
                    const from = msg.key.remoteJid;
                    const texto = msg.message?.conversation || msg.message?.extendedTextMessage?.text;

                    console.log(`[Mensagem Recebida] De: ${from} | Texto: ${texto}`);

                    // Se a mensagem vier de um grupo, o id termina com @g.us
                    if (from.endsWith('@g.us')) {
                        console.log(`📌 ID DO GRUPO ENCONTRADO: ${from}`);
                    }
                }
            }
        }
    });
}

connectToWhatsApp();