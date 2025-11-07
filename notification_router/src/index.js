import amqp from 'amqplib';
import { Kafka } from 'kafkajs';
import fs from 'fs';
import path from 'path';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const INPUT_TOPIC = 'transactions_log';
const EMAIL_QUEUE = 'email_queue';
const STORE_DIR = '/data';
const STORE_FILE = path.join(STORE_DIR, 'processed.json');

let processed = new Set();
function loadProcessed() {
  try {
    if (fs.existsSync(STORE_FILE)) {
      processed = new Set(JSON.parse(fs.readFileSync(STORE_FILE, 'utf8')));
      console.log('[notification_router] Loaded processed store', processed.size);
    }
  } catch (err) {
    console.warn('[notification_router] Failed to load store', err.message);
  }
}
function markProcessed(id) {
  processed.add(id);
  try {
    fs.mkdirSync(STORE_DIR, { recursive: true });
    fs.writeFileSync(STORE_FILE, JSON.stringify(Array.from(processed), null, 2));
  } catch (err) {
    console.warn('[notification_router] Failed to persist store', err.message);
  }
}

let amqpConn; let channel;
async function connectRabbit() {
  while (!amqpConn) {
    try {
      amqpConn = await amqp.connect(RABBITMQ_URL);
      channel = await amqpConn.createChannel();
      await channel.assertQueue(EMAIL_QUEUE, { durable: true });
      console.log('[notification_router] Connected to RabbitMQ');
    } catch (err) {
      console.error('[notification_router] RabbitMQ connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

const kafka = new Kafka({ clientId: 'notification-router', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'notification-router-group' });

async function start() {
  loadProcessed();
  await connectRabbit();
  while (true) {
    try {
      await consumer.connect();
      await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: true });
      break;
    } catch (err) {
      console.error('[notification_router] Kafka connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const evt = JSON.parse(message.value?.toString() || '{}');
        const id = `${evt.tx_id}:${message.offset}`;
        if (processed.has(id)) return;
        if (evt.status === 'COMPLETED') {
          const email = {
            to: evt.to_user,
            subject: `Transferencia completada ${evt.tx_id}`,
            body: `Se transfirieron ${evt.amount} de ${evt.from_user} a ${evt.to_user}.`
          };
          channel.sendToQueue(EMAIL_QUEUE, Buffer.from(JSON.stringify(email)), {
            contentType: 'application/json',
            deliveryMode: 2,
            messageId: evt.tx_id,
          });
          console.log('[notification_router] Enqueued email notification', email);
        }
        markProcessed(id);
      } catch (err) {
        console.error('[notification_router] Processing error', err);
      }
    }
  });
}

start().catch((err) => {
  console.error('[notification_router] Fatal error', err);
  process.exit(1);
});