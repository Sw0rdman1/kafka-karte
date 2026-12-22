import Confluent from "@confluentinc/kafka-javascript";
import { config } from "../shared/config.js";
import { generateInvalid, generateReservation } from "../events/generator.js";

const { Kafka } = Confluent.KafkaJS;

// Broj rezervacija se zadaje pri pokretanju: node src/producer.js 50
const count = Number(process.argv[2] ?? 20);

const kafka = new Kafka({ kafkaJS: { brokers: config.brokers } });
const producer = kafka.producer();

await producer.connect();
console.log(`Šaljem događaje za ${count} rezervacija...`);

let sent = 0;
try {
  for (let i = 0; i < count; i++) {
    const messages = generateReservation();
    if (Math.random() < 0.2) messages.push(generateInvalid());

    for (const message of messages) {
      const [result] = await producer.send({
        topic: config.topics.events,
        messages: [message],
      });
      sent++;
      console.log(`Poslato: ključ=${message.key} particija=${result.partition} offset=${result.baseOffset}`);
    }
  }
} finally {
  await producer.disconnect();
}
console.log(`Gotovo, poslato poruka: ${sent}`);