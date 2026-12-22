import { randomUUID } from "node:crypto";

export const EVENT_TYPES = {
  RESERVED: "ticket_reserved",
  PAID: "ticket_paid",
  CANCELLED: "ticket_cancelled",
  SCANNED: "ticket_scanned",
};

// Pravi događaj u formatu koji koriste sve aplikacije
export function createEvent(eventType, reservationId, payload) {
  return {
    event_id: randomUUID(),
    event_type: eventType,
    timestamp: new Date().toISOString(),
    reservation_id: reservationId,
    payload,
  };
}