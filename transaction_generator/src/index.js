import amqp from 'amqplib';
import { v4 as uuidv4 } from 'uuid';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const COMMAND_QUEUE = 'transfer_commands';
const RATE_MS = Number(process.env.RATE_MS || 2000);

const users = ['Alice', 'Bob', 'Carol', 'Dave', 'Eve', 'Frank'];

function pickUsers() {
  const fromIdx = Math.floor(Math.random() * users.length);
  let toIdx = Math.floor(Math.random() * users.length);
  if (toIdx === fromIdx) toIdx = (toIdx + 1) % users.length;
  return { from_user: users[fromIdx], to_user: users[toIdx] };
}

function pickAmount() {
  // 20% high-amount to provocar fraude, 80% normal
  if (Math.random() < 0.2) {
    return Math.floor(10000 + Math.random() * 10000); // 10k - 20k
  }
  return Math.floor(10 + Math.random() * 490); // 10 - 500
}

async function start() {
  let conn, ch;
  while (!conn) {
    try {
      conn = await amqp.connect(RABBITMQ_URL);
      ch = await conn.createChannel();
      await ch.assertQueue(COMMAND_QUEUE, { durable: true });
      console.log('[transaction_generator] Connected to RabbitMQ, publishing every', RATE_MS, 'ms');
    } catch (err) {
      console.error('[transaction_generator] RabbitMQ connect failed', err.message);
      await new Promise((r) => setTimeout(r, 3000));
    }
  }

  setInterval(() => {
    const { from_user, to_user } = pickUsers();
    const amount = pickAmount();
    const tx_id = uuidv4();
    const command = {
      tx_id,
      from_user,
      to_user,
      amount,
      created_at: new Date().toISOString(),
    };
    ch.sendToQueue(COMMAND_QUEUE, Buffer.from(JSON.stringify(command)), {
      contentType: 'application/json', deliveryMode: 2, messageId: tx_id,
    });
    console.log('[transaction_generator] Published command', command);
  }, RATE_MS);
}

start().catch((err) => {
  console.error('[transaction_generator] Fatal error', err);
  process.exit(1);
});