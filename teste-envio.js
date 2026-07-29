const { default: makeWASocket, useMultiFileAuthState } = require('@whiskeysockets/baileys');

async function enviarMensagemTeste() {
    // Reutiliza a sessão autenticada na pasta "auth_info"
    const { state } = await useMultiFileAuthState('auth_info');

    const sock = makeWASocket({
        auth: state,
        printQRInTerminal: false
    });

    sock.ev.on('connection.update', async (update) => {
        const { connection } = update;

        if (connection === 'open') {
            console.log('✅ Bot conectado! Enviando mensagem para o grupo de TESTES...');

            // ID do seu grupo de testes
            const groupId = '120363430234145988@g.us';

            const mensagem = 
`🧪 *[GRUPO DE TESTES]*

⚽ *Pelada de Quarta*
📅 *Data:* 29/07/2026
⏰ *Horário:* 20:00

*Lista de Confirmados:*
1. João (Goleiro) - *Pago*
2. Pedro - *Pendente*
3. Lucas - *Pago*

---
_Mensagem gerada automaticamente pelo Bot._`;

            // Envia a mensagem no grupo de teste
            await sock.sendMessage(groupId, { text: mensagem });

            console.log('🚀 Mensagem enviada para o grupo de testes!');
            
            // Finaliza o script após 3 segundos
            setTimeout(() => process.exit(0), 3000);
        }
    });
}

enviarMensagemTeste();