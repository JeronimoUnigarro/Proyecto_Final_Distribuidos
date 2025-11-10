import { Kafka } from 'kafkajs';
import { WebSocketServer } from 'ws';

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const WS_PORT = Number(process.env.WS_PORT || 8081);

const LEDGER_TOPIC = 'transactions_log';
const ALERTS_TOPIC = 'fraud_alerts';

const kafka = new Kafka({ clientId: 'dashboard-aggregator', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'dashboard-aggregator-group' });

const wss = new WebSocketServer({ port: WS_PORT });
const clients = new Set();
const state = new Map(); // tx_id -> { tx_id, amount, status, suspicious }

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.on('close', () => clients.delete(ws));
  // Send current snapshot
  ws.send(JSON.stringify({ type: 'snapshot', data: Array.from(state.values()) }));
});

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of clients) {
    try { ws.send(msg); } catch { /* ignore */ }
  }
}

async function startKafka() {
  while (true) {
    try {
      await consumer.connect();
      await consumer.subscribe({ topic: LEDGER_TOPIC, fromBeginning: true });
      await consumer.subscribe({ topic: ALERTS_TOPIC, fromBeginning: true });
      await consumer.run({
        eachMessage: async ({ topic, message }) => {
          try {
            const payload = JSON.parse(message.value?.toString() || '{}');
            if (topic === LEDGER_TOPIC) {
              const { tx_id, amount, status, from_user, to_user } = payload;
              const prev = state.get(tx_id) || { tx_id, suspicious: false };
              const next = { ...prev, amount, status, from_user, to_user };
              state.set(tx_id, next);
              broadcast({ type: 'transaction_update', data: next });
              console.log('[dashboard_aggregator] Ledger update', next);
            } else if (topic === ALERTS_TOPIC) {
              const { tx_id } = payload;
              const prev = state.get(tx_id) || { tx_id };
              const next = { ...prev, suspicious: true };
              state.set(tx_id, next);
              broadcast({ type: 'fraud_alert', data: next });
              console.log('[dashboard_aggregator] Fraud alert', next);
            }
          } catch (err) {
            console.error('[dashboard_aggregator] Message handling error', err);
          }
        }
      });
      break;
    } catch (err) {
      console.error('[dashboard_aggregator] Kafka connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

console.log(`[dashboard_aggregator] WebSocket server on ws://0.0.0.0:${WS_PORT}`);
startKafka().catch((err) => {
  console.error('[dashboard_aggregator] Fatal error', err);
  process.exit(1);
});