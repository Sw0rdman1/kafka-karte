import "dotenv/config";

// Čita env varijablu i odmah javlja grešku ako nije podešena
function required(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Nedostaje ${name} u .env fajlu`);
  }
  return value;
}

export const config = {
    brokers: required("KAFKA_BROKERS").split(","),
    paymentTimeoutMs: Number(required("PAYMENT_TIMEOUT_SECONDS")) * 1000,
    dashboardPort: Number(required("DASHBOARD_PORT")),
    topics: {
      events: required("TOPIC_EVENTS"),
      notifications: required("TOPIC_NOTIFICATIONS"),
      dlq: required("TOPIC_DLQ"),
    },
    postgres: {
      host: required("POSTGRES_HOST"),
      port: Number(required("POSTGRES_PORT")),
      user: required("POSTGRES_USER"),
      password: required("POSTGRES_PASSWORD"),
      database: required("POSTGRES_DB"),
    },
  };