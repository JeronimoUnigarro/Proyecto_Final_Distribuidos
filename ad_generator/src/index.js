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
      console.log('[ad_generator] Connected to RabbitMQ');
    } catch (err) {
      console.error('[ad_generator] RabbitMQ connect failed', err.message);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }

  setInterval(() => {
    const ad = {
      to: 'all-users@example.com',
      subject: 'Promoción bancaria',
      body: 'Aprovecha nuestras tasas preferenciales hoy mismo!',
      ad: true,
      created_at: new Date().toISOString(),
    };
    ch.sendToQueue(EMAIL_QUEUE, Buffer.from(JSON.stringify(ad)), {
      contentType: 'application/json', deliveryMode: 2, messageId: `ad-${Date.now()}`
    });
    console.log('[ad_generator] Published ad to email_queue');
  }, 30000);
}

start().catch((err) => {
  console.error('[ad_generator] Fatal error', err);
  process.exit(1);
});