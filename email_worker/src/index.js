import amqp from 'amqplib';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const EMAIL_QUEUE = 'email_queue';

async function start() {
  let conn, ch;
  while (!conn) {
    try {
      conn = await amqp.connect(RABBITMQ_URL);
      ch = await conn.createChannel();
      await ch.assertQueue(EMAIL_QUEUE, { durable: true });
      ch.prefetch(5);
      console.log('[email_worker] Connected to RabbitMQ, consuming email_queue');
    } catch (err) {
      console.error('[email_worker] RabbitMQ connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }

  ch.consume(EMAIL_QUEUE, async (msg) => {
    if (!msg) return;
    try {
      const email = JSON.parse(msg.content.toString());
      // Simulación de envío
      await new Promise((r) => setTimeout(r, 500));
      console.log(`[email_worker] Sent email to ${email.to}: ${email.subject}`);
      ch.ack(msg);
    } catch (err) {
      console.error('[email_worker] Failed to send email, requeueing', err);
      ch.nack(msg, false, true);
    }
  }, { noAck: false });
}

start().catch((err) => {
  console.error('[email_worker] Fatal error', err);
  process.exit(1);
});