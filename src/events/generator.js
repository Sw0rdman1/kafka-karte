import { randomUUID } from "node:crypto";
import { createEvent, EVENT_TYPES } from "./events.js";

const CONCERTS = ["Rock veče", "Jazz festival", "Simfonijski orkestar"];
const PRICES = { parter: 3000, tribina: 4500, vip: 9000 };
const CUSTOMERS = ["Ana", "Marko", "Jelena", "Nikola", "Milica"];

const pick = (list) => list[Math.floor(Math.random() * list.length)];

// Kafka poruka: ključ određuje particiju, a vrednost je JSON tekst
const toMessage = (event) => ({
  key: event.reservation_id,
  value: JSON.stringify(event),
});

// Svi događaji jedne rezervacije, redom kojim se dešavaju
export function generateReservation() {
  const id = `R-${randomUUID().slice(0, 8)}`;
  const category = pick(Object.keys(PRICES));
  const quantity = 1 + Math.floor(Math.random() * 4);
  const amount = PRICES[category] * quantity;
  const concert = pick(CONCERTS);

  const events = [
    createEvent(EVENT_TYPES.RESERVED, id, {
      concert, category, quantity, amount, customer: pick(CUSTOMERS),
    }),
  ];

  const outcome = Math.random();
  if (outcome < 0.7) {
    events.push(createEvent(EVENT_TYPES.PAID, id, { concert, amount, method: "kartica" }));
    if (Math.random() < 0.6) {
      events.push(createEvent(EVENT_TYPES.SCANNED, id, { concert, gate: pick(["A", "B"]) }));
    }
  } else if (outcome < 0.85) {
    events.push(createEvent(EVENT_TYPES.CANCELLED, id, { concert, reason: "kupac odustao" }));
  }
  // Ostalih 15% ostaje neplaćeno

  return events.map(toMessage);
}

// Namerno neispravna poruka, za proveru DLQ-a
export function generateInvalid() {
  const id = `R-${randomUUID().slice(0, 8)}`;
  const event = createEvent(EVENT_TYPES.PAID, id, { concert: pick(CONCERTS), amount: 3000 });

  switch (pick(["json", "polje", "tip", "iznos"])) {
    case "json":
      return { key: id, value: '{"event_id": "123", "event_type": ' };
    case "polje":
      delete event.reservation_id;
      break;
    case "tip":
      event.event_type = "nepoznat_tip";
      break;
    case "iznos":
      event.payload.amount = -500;
      break;
  }
  return { key: id, value: JSON.stringify(event) };
}