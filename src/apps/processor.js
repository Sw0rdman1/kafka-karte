import Confluent from "@confluentinc/kafka-javascript";
import { config } from "../shared/config.js";
import { pool } from "../shared/db.js";
import { createEvent, EVENT_TYPES } from "../events/events.js";
import { parseEvent } from "../events/validator.js";

const { Kafka } = Confluent.KafkaJS;

const kafka = new Kafka({ kafkaJS: { brokers: config.brokers } });
const producer = kafka.producer();
const consumer = kafka.consumer({
  kafkaJS: { groupId: "ticket-processor", fromBeginning: true },
});

// Neplaćene rezervacije: id -> { concert, deadline }
const pending = new Map();

const NOTIFICATIONS = {
  [EVENT_TYPES.RESERVED]: "Rezervacija je primljena, čekamo uplatu.",
  [EVENT_TYPES.PAID]: "Uplata je primljena, vidimo se na koncertu!",
  [EVENT_TYPES.CANCELLED]: "Rezervacija je otkazana.",
  [EVENT_TYPES.SCANNED]: "Karta je skenirana, uživaj u koncertu!",
};

function addPending(id, concert) {
  pending.set(id, { concert, deadline: Date.now() + config.paymentTimeoutMs });
}

// Posle ponovnog pokretanja nastavljamo da pratimo neplaćene iz baze
async function loadPending() {
  const { rows } = await pool.query(
    "SELECT reservation_id, concert FROM reservations WHERE status = 'reserved'",
  );
  for (const row of rows) addPending(row.reservation_id, row.concert);
  console.log(`Neplaćenih rezervacija iz baze: ${rows.length}`);
}

async function handleMessage({ message }) {
  let event;
  try {
    event = parseEvent(message.value?.toString());
  } catch {
    return; // neispravne poruke u DLQ šalje consumer.js
  }

  const { event_id, event_type, reservation_id, payload } = event;
  if (event_type === EVENT_TYPES.RESERVED) addPending(reservation_id, payload.concert);
  else pending.delete(reservation_id);

  await producer.send({
    topic: config.topics.notifications,
    messages: [{
      key: reservation_id,
      value: JSON.stringify({
        event_id,
        reservation_id,
        text: `${payload.concert}: ${NOTIFICATIONS[event_type]}`,
      }),
    }],
  });
  console.log(`OBAVEŠTENJE ${reservation_id} ${event_type}`);
}

// Otkazuje rezervacije kojima je istekao rok za plaćanje
async function cancelExpired() {
  for (const [id, { concert, deadline }] of pending) {
    if (deadline > Date.now()) continue;

    pending.delete(id);
    try {
      const event = createEvent(EVENT_TYPES.CANCELLED, id, {
        concert,
        reason: "istekao rok za plaćanje",
      });
      await producer.send({
        topic: config.topics.events,
        messages: [{ key: id, value: JSON.stringify(event) }],
      });
      console.log(`OTKAZANO    ${id} istekao rok za plaćanje`);
    } catch (error) {
      addPending(id, concert); // pokušaj ponovo kasnije
      console.error(`Otkazivanje ${id} nije uspelo: ${error.message}`);
    }
  }
}

async function shutdown() {
  console.log("Gasim processor...");
  clearInterval(timer);
  await consumer.disconnect();
  await producer.disconnect();
  await pool.end();
  process.exit(0);
}

await loadPending();
await producer.connect();
await consumer.connect();
await consumer.subscribe({ topics: [config.topics.events] });
await consumer.run({ eachMessage: handleMessage });
const timer = setInterval(cancelExpired, 1000);
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
console.log("Processor čeka poruke... (Ctrl+C za kraj)");