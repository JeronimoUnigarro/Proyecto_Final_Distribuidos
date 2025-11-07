import { Kafka } from 'kafkajs';
import fs from 'fs';
import path from 'path';

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const INPUT_TOPIC = 'transactions_log';
const OUTPUT_TOPIC = 'fraud_alerts';
const THRESHOLD = 10000;
const STORE_DIR = '/data';
const STORE_FILE = path.join(STORE_DIR, 'processed.json');

let processed = new Set();
function loadProcessed() {
  try {
    if (fs.existsSync(STORE_FILE)) {
      processed = new Set(JSON.parse(fs.readFileSync(STORE_FILE, 'utf8')));
      console.log('[fraud_detector] Loaded processed store', processed.size);
    }
  } catch (err) {
    console.warn('[fraud_detector] Failed to load processed store', err.message);
  }
}
function markProcessed(id) {
  processed.add(id);
  try {
    fs.mkdirSync(STORE_DIR, { recursive: true });
    fs.writeFileSync(STORE_FILE, JSON.stringify(Array.from(processed), null, 2));
  } catch (err) {
    console.warn('[fraud_detector] Failed to persist processed store', err.message);
  }
}

const kafka = new Kafka({ clientId: 'fraud-detector', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'fraud-detector-group' });
const producer = kafka.producer();

async function start() {
  loadProcessed();
  while (true) {
    try {
      await consumer.connect();
      await producer.connect();
      break;
    } catch (err) {
      console.error('[fraud_detector] Kafka connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
  await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: true });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const value = message.value?.toString();
        const evt = JSON.parse(value);
        const id = `${evt.tx_id}:${message.offset}`;
        if (processed.has(id)) return;
        if (evt.status === 'COMPLETED' && Number(evt.amount) > THRESHOLD) {
          const alert = { tx_id: evt.tx_id, amount: evt.amount, detected_at: new Date().toISOString() };
          await producer.send({ topic: OUTPUT_TOPIC, messages: [{ key: evt.tx_id, value: JSON.stringify(alert) }] });
          console.log('[fraud_detector] Fraud alert published', alert);
        }
        markProcessed(id);
      } catch (err) {
        console.error('[fraud_detector] Processing failed', err);
      }
    }
  });
}

start().catch((err) => {
  console.error('[fraud_detector] Fatal error', err);
  process.exit(1);
});