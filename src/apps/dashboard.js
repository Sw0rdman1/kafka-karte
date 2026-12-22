import express from "express";
import { config } from "../shared/config.js";
import { pool } from "../shared/db.js";

const app = express();
app.use(express.static("public"));

// Prodato = plaćeno ili već skenirano na ulazu
app.get("/api/stats", async (req, res) => {
  const [totals, concerts, events] = await Promise.all([
    pool.query(`
      SELECT
        COALESCE(SUM(amount) FILTER (WHERE status IN ('paid', 'scanned')), 0)::int AS revenue,
        COALESCE(SUM(quantity) FILTER (WHERE status IN ('paid', 'scanned')), 0)::int AS tickets,
        COUNT(*) FILTER (WHERE status = 'cancelled')::int AS cancelled,
        COUNT(*) FILTER (WHERE status = 'reserved')::int AS waiting
      FROM reservations`),
    pool.query(`
      SELECT concert, SUM(amount)::int AS revenue, SUM(quantity)::int AS tickets
      FROM reservations
      WHERE status IN ('paid', 'scanned')
      GROUP BY concert
      ORDER BY revenue DESC`),
    pool.query(`
      SELECT event_time, event_type, reservation_id, payload->>'concert' AS concert
      FROM events
      ORDER BY event_time DESC
      LIMIT 10`),
  ]);
  res.json({ totals: totals.rows[0], concerts: concerts.rows, events: events.rows });
});

app.listen(config.dashboardPort, () => {
  console.log(`Dashboard: http://localhost:${config.dashboardPort}`);
});