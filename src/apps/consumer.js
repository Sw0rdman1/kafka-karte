import Confluent from "@confluentinc/kafka-javascript";
import { config } from "../shared/config.js";
import { pool, saveEvent } from "../shared/db.js";
import { parseEvent } from "../events/validator.js";

const { Kafka } = Confluent.KafkaJS;

const kafka = new Kafka({ kafkaJS: { brokers: config.brokers } });
const dlqProducer = kafka.producer();
const consumer = kafka.consumer({
  kafkaJS: { groupId: "ticket-storage", fromBeginning: true },
  // Kafka ovo poziva kad dodeli ili oduzme particije
  rebalance_cb: (event, partitions) => {
    const list = partitions.map((p) => p.partition).join(", ");
    const assigned = event.code === Confluent.CODES.ERRORS.ERR__ASSIGN_PARTITIONS;
    console.log(`${assigned ? "Dodeljene" : "Oduzete"} particije: ${list}`);
  },
});

async function sendToDlq(topic, partition, message, reason) {
  await dlqProducer.send({
    topic: config.topics.dlq,
    messages: [{
      key: message.key,
      value: JSON.stringify({
        reason,
        source: { topic, partition, offset: message.offset },
        failed_at: new Date().toISOString(),
        original: message.value?.toString() ?? null,
      }),
    }],
  });
}

async function handleMessage({ topic, partition, message }) {
  const place = `particija=${partition} offset=${message.offset}`;

  let event;
  try {
    event = parseEvent(message.value?.toString());
  } catch (error) {
    await sendToDlq(topic, partition, message, error.message);
    console.log(`DLQ       ${place} razlog: ${error.message}`);
    return;
  }

  const saved = await saveEvent(event);
  console.log(`${saved ? "UPISANO  " : "DUPLIKAT "} ${place} ${event.event_type} ${event.reservation_id}`);
}

async function shutdown() {
  console.log("Gasim consumer...");
  await consumer.disconnect();
  await dlqProducer.disconnect();
  await pool.end();
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

await dlqProducer.connect();
await consumer.connect();
await consumer.subscribe({ topics: [config.topics.events] });
await consumer.run({ eachMessage: handleMessage });
console.log("Consumer čeka poruke... (Ctrl+C za kraj)");