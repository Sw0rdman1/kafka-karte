import { EVENT_TYPES } from "./events.js";

const REQUIRED_FIELDS = ["event_id", "event_type", "timestamp", "reservation_id", "payload"];

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// Vraća ispravan događaj ili baca grešku sa razlogom
export function parseEvent(text) {
  let event;
  try {
    event = JSON.parse(text);
  } catch {
    throw new Error("Neispravan JSON");
  }

  if (typeof event !== "object" || event === null) {
    throw new Error("Poruka nije JSON objekat");
  }

  for (const field of REQUIRED_FIELDS) {
    if (!event[field]) throw new Error(`Nedostaje polje ${field}`);
  }
  
  if (!UUID.test(event.event_id)) {
    throw new Error("event_id nije ispravan UUID");
  }
  if (!Object.values(EVENT_TYPES).includes(event.event_type)) {
    throw new Error(`Nepoznat tip događaja: ${event.event_type}`);
  }
  
  if (Number.isNaN(Date.parse(event.timestamp))) {
    throw new Error("Neispravan timestamp");
  }
  
  if (typeof event.payload !== "object" || !event.payload.concert) {
    throw new Error("Payload mora da sadrži concert");
  }

  // Rezervacija i plaćanje moraju imati pozitivan iznos
  const needsAmount = [EVENT_TYPES.RESERVED, EVENT_TYPES.PAID].includes(event.event_type);
  if (needsAmount && !(typeof event.payload.amount === "number" && event.payload.amount > 0)) {
    throw new Error("Iznos mora biti pozitivan broj");
  }
  return event;
}