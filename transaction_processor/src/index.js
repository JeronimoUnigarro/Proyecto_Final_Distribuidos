import amqp from 'amqplib';
import { Kafka } from 'kafkajs';
import fs from 'fs';
import path from 'path';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const COMMAND_QUEUE = 'transfer_commands';
const LEDGER_TOPIC = 'transactions_log';
const STORE_DIR = '/data';
const STORE_FILE = path.join(STORE_DIR, 'processed.json');

let processed = new Set();
function loadProcessed() {
  try {
    if (fs.existsSync(STORE_FILE)) {
      const data = JSON.parse(fs.readFileSync(STORE_FILE, 'utf8'));
      processed = new Set(data);
      console.log('[transaction_processor] Loaded processed store with', processed.size, 'items');
    }
  } catch (err) {
    console.warn('[transaction_processor] Failed to load processed store', err.message);
  }
}
function markProcessed(tx_id) {
  processed.add(tx_id);
  try {
    fs.mkdirSync(STORE_DIR, { recursive: true });
    fs.writeFileSync(STORE_FILE, JSON.stringify(Array.from(processed), null, 2));
  } catch (err) {
    console.warn('[transaction_processor] Failed to persist processed store', err.message);
  }
}

let amqpConn; let amqpChannel;
async function connectRabbit() {
  while (!amqpConn) {
    try {
      amqpConn = await amqp.connect(RABBITMQ_URL);
      amqpConn.on('error', (err) => { console.error('[transaction_processor] RabbitMQ error', err.message); amqpConn = null; });
      amqpConn.on('close', () => { console.error('[transaction_processor] RabbitMQ closed'); amqpConn = null; setTimeout(connectRabbit, 5000); });
      amqpChannel = await amqpConn.createChannel();
      await amqpChannel.assertQueue(COMMAND_QUEUE, { durable: true });
      amqpChannel.prefetch(1);
      console.log('[transaction_processor] Connected to RabbitMQ');
    } catch (err) {
      console.error('[transaction_processor] RabbitMQ connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

const kafka = new Kafka({ clientId: 'transaction-processor', brokers: [KAFKA_BROKER] });
const producer = kafka.producer();
async function connectKafka() {
  while (true) {
    try {
      await producer.connect();
      console.log('[transaction_processor] Connected to Kafka');
      return;
    } catch (err) {
      console.error('[transaction_processor] Kafka connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

function validateFunds(amount) {
  // Simulación: 80% éxito, 20% insuficiente
  const ok = Math.random() < 0.8;
  return ok ? { ok: true } : { ok: false, reason: 'INSUFFICIENT_FUNDS' };
}

async function start() {
  loadProcessed();
  await connectRabbit();
  await connectKafka();

  amqpChannel.consume(COMMAND_QUEUE, async (msg) => {
    if (!msg) return;
    try {
      const command = JSON.parse(msg.content.toString());
      const tx_id = command.tx_id;
      if (processed.has(tx_id)) {
        console.log('[transaction_processor] Duplicate command ignored', tx_id);
        amqpChannel.ack(msg);
        return;
      }
      const validation = validateFunds(command.amount);
      const event = {
        ...command,
        status: validation.ok ? 'COMPLETED' : 'REJECTED',
        reason: validation.ok ? undefined : validation.reason,
        processed_at: new Date().toISOString(),
      };
      await producer.send({
        topic: LEDGER_TOPIC,
        messages: [{ key: tx_id, value: JSON.stringify(event) }],
      });
      console.log('[transaction_processor] Wrote event to Kafka', event);
      markProcessed(tx_id);
      amqpChannel.ack(msg);
    } catch (err) {
      console.error('[transaction_processor] Processing failed, requeueing', err);
      amqpChannel.nack(msg, false, true);
    }
  }, { noAck: false });
}

start().catch((err) => {
  console.error('[transaction_processor] Fatal error', err);
  process.exit(1);
});