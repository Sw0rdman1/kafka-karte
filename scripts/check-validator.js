import { generateInvalid, generateReservation } from "../src/events/generator.js";
import { parseEvent } from "../src/events/validator.js";

const messages = [...generateReservation()];
for (let i = 0; i < 8; i++) messages.push(generateInvalid());

for (const { value } of messages) {
  try {
    const event = parseEvent(value);
    console.log("ISPRAVNA  ", event.event_type);
  } catch (error) {
    console.log("NEISPRAVNA", error.message);
  }
}