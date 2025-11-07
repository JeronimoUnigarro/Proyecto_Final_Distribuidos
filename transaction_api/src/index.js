import express from 'express';
import amqp from 'amqplib';
import { v4 as uuidv4 } from 'uuid';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const PORT = process.env.PORT || 3000;
const COMMAND_QUEUE = 'transfer_commands';

let amqpConn;
let amqpChannel;

async function connectRabbit() {
  while (!amqpConn) {
    try {
      amqpConn = await amqp.connect(RABBITMQ_URL);
      amqpConn.on('error', (err) => {
        console.error('[transaction_api] RabbitMQ connection error', err.message);
        amqpConn = null;
      });
      amqpConn.on('close', () => {
        console.error('[transaction_api] RabbitMQ connection closed, retrying...');
        amqpConn = null;
        setTimeout(connectRabbit, 5000);
      });
      amqpChannel = await amqpConn.createChannel();
      await amqpChannel.assertQueue(COMMAND_QUEUE, { durable: true });
      console.log('[transaction_api] Connected to RabbitMQ and queue asserted');
    } catch (err) {
      console.error('[transaction_api] RabbitMQ connect failed, retrying in 5s', err.message);
      await new Promise((res) => setTimeout(res, 5000));
    }
  }
}

const app = express();
app.use(express.json());

app.post('/transfer', async (req, res) => {
  const { from_user, to_user, amount } = req.body || {};
  if (!from_user || !to_user || typeof amount !== 'number') {
    return res.status(400).json({ error: 'Invalid body. Expected { from_user, to_user, amount:number }' });
  }
  const tx_id = uuidv4();
  const command = {
    tx_id,
    from_user,
    to_user,
    amount,
    created_at: new Date().toISOString(),
  };
  try {
    if (!amqpChannel) {
      return res.status(503).json({ error: 'RabbitMQ not ready' });
    }
    const payload = Buffer.from(JSON.stringify(command));
    const ok = amqpChannel.sendToQueue(COMMAND_QUEUE, payload, {
      contentType: 'application/json',
      deliveryMode: 2, // persistent
      messageId: tx_id,
    });
    if (!ok) console.warn('[transaction_api] sendToQueue returned false (buffered)');
    console.log('[transaction_api] Published command', command);
    res.status(202).json({ status: 'QUEUED', tx_id });
  } catch (err) {
    console.error('[transaction_api] Failed to publish command', err);
    res.status(500).json({ error: 'Failed to publish command' });
  }
});

app.get('/health', (req, res) => {
  res.json({ status: 'ok', rabbitmq: !!amqpChannel });
});

app.listen(PORT, async () => {
  console.log(`[transaction_api] Listening on port ${PORT}`);
  await connectRabbit();
});