const { Client } = require('pg');

const sleep = (ms) =>
  new Promise((resolve) => setTimeout(resolve, ms));

exports.handler = async (event) => {
  const failures = [];

  for (const record of event.Records) {
    let client;

    try {
      const data = JSON.parse(record.body);

      if (typeof data.type !== 'string' || !data.type) {
        throw new Error('Invalid event type');
      }

      if (data.type !== 'capsule.sealed') {
        continue;
      }

      if (
        !Number.isSafeInteger(data.capsuleId) ||
        data.capsuleId <= 0 ||
        !Number.isSafeInteger(data.userId) ||
        data.userId <= 0 ||
        data.eventId !== `capsule.sealed:${data.capsuleId}` ||
        typeof data.recipient !== 'string' ||
        !data.recipient.trim() ||
        data.recipient.length > 255 ||
        typeof data.message !== 'string' ||
        !data.message.trim()
      ) {
        throw new Error('Invalid capsule.sealed event');
      }

      const delay = Number(process.env.MAIL_DELAY_SECONDS ?? 3);

      if (!Number.isFinite(delay)) {
        throw new Error('Invalid MAIL_DELAY_SECONDS');
      }

      if (delay > 0) {
        await sleep(delay * 1000);
      }

      client = new Client({
        host: process.env.DB_HOST,
        port: Number(process.env.DB_PORT ?? 5432),
        database: process.env.DB_NAME,
        user: process.env.DB_USER,
        password: process.env.DB_PASSWORD,
        ssl: { rejectUnauthorized: false },
        connectionTimeoutMillis: 5000
      });

      await client.connect();

      await client.query(
        `INSERT INTO notifications
          (capsule_id, user_id, recipient, message, event_id)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (event_id) DO NOTHING`,
        [
          data.capsuleId,
          data.userId,
          data.recipient,
          data.message,
          data.eventId
        ]
      );

      console.log('Processed event:', data.eventId);

    } catch (error) {
      console.error(
        'Message processing failed:',
        record.messageId,
        error.message
      );

      failures.push({
        itemIdentifier: record.messageId
      });

    } finally {
      if (client) {
        await client.end().catch(() => {});
      }
    }
  }

  return {
    batchItemFailures: failures
  };
};
