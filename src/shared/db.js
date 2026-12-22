import pg from "pg";
import { config } from "./config.js";
import { EVENT_TYPES } from "../events/events.js";

export const pool = new pg.Pool(config.postgres);

pool.on("error", (error) => console.error("Baza:", error.message));

const STATUS = {
  [EVENT_TYPES.PAID]: "paid",
  [EVENT_TYPES.CANCELLED]: "cancelled",
  [EVENT_TYPES.SCANNED]: "scanned",
};

// Upisuje događaj i menja stanje rezervacije. Vraća false ako je duplikat.
export async function saveEvent(event) {
  const { event_id, event_type, reservation_id, timestamp, payload } = event;
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const inserted = await client.query(
      `INSERT INTO events (event_id, event_type, reservation_id, event_time, payload)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (event_id) DO NOTHING`,
      [event_id, event_type, reservation_id, timestamp, payload],
    );
    if (inserted.rowCount === 0) {
      await client.query("ROLLBACK");
      return false;
    }

    if (event_type === EVENT_TYPES.RESERVED) {
      await client.query(
        `INSERT INTO reservations
           (reservation_id, concert, category, quantity, amount, customer, status, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'reserved', $7)
         ON CONFLICT (reservation_id) DO NOTHING`,
        [reservation_id, payload.concert, payload.category, payload.quantity,
          payload.amount, payload.customer, timestamp],
      );
    } else {
      await client.query(
        "UPDATE reservations SET status = $2, updated_at = $3 WHERE reservation_id = $1",
        [reservation_id, STATUS[event_type], timestamp],
      );
    }

    await client.query("COMMIT");
    return true;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}