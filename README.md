# Kafka karte: prodaja karata za koncerte

Domaći zadatak 2: Apache Kafka. Sistem simulira prodaju karata za koncerte kroz događaje: rezervaciju, plaćanje, otkazivanje i skeniranje karte na ulazu.

## 1. Opis problema i događaji

Kupac rezerviše kartu i ima ograničeno vreme da je plati. Ako ne plati na vreme, sistem sam otkazuje rezervaciju. Plaćena karta se skenira na ulazu.

Domen je pogodan za event-driven arhitekturu jer na isti događaj reaguje više nezavisnih delova sistema: jedan ga čuva u bazi, a drugi obaveštava kupca i prati rok za plaćanje.

| Tip događaja | Značenje | Podaci u `payload` |
|---|---|---|
| `ticket_reserved` | Kreirana rezervacija | concert, category, quantity, amount, customer |
| `ticket_paid` | Rezervacija plaćena | concert, amount, method |
| `ticket_cancelled` | Rezervacija otkazana | concert, reason |
| `ticket_scanned` | Karta skenirana na ulazu | concert, gate |

Primer događaja:

```json
{
  "event_id": "bfa44087-9ab7-425b-9f45-01f66bbe2369",
  "event_type": "ticket_reserved",
  "timestamp": "2026-12-22T17:49:43.904Z",
  "reservation_id": "R-75c5dc47",
  "payload": {
    "concert": "Simfonijski orkestar",
    "category": "vip",
    "quantity": 1,
    "amount": 9000,
    "customer": "Marko"
  }
}
```

- `event_id`: jedinstveni identifikator događaja (UUID)
- `event_type`: tip događaja
- `timestamp`: vreme nastanka (ISO 8601, UTC)
- `reservation_id`: poslovni identifikator, isti za sve događaje jedne rezervacije
- `payload`: dodatni podaci, zavise od tipa

## 2. Arhitektura

```
producer.js ──> ticket-events ──┬──> consumer.js ──┬──> PostgreSQL ──> dashboard.js
                     ^          │                  └──> ticket-events-dlq
                     │          │
                     │          └──> processor.js ──> ticket-notifications
                     │                    │
                     └── otkazivanje ─────┘
```

| Fajl | Uloga |
|---|---|
| `src/apps/producer.js` | Producer: šalje nasumične ispravne i neispravne poruke |
| `src/apps/consumer.js` | Consumer: proverava poruke, upisuje ih u bazu ili šalje u DLQ |
| `src/apps/processor.js` | Producer-Consumer: šalje obaveštenja i otkazuje neplaćene rezervacije |
| `src/apps/dashboard.js` | Express aplikacija koja prikazuje statistiku iz baze |
| `src/events/events.js` | Tipovi i struktura događaja |
| `src/events/generator.js` | Pravi nasumične poruke za simulaciju |
| `src/events/validator.js` | Provera strukture i vrednosti događaja |
| `src/shared/db.js` | Upis u PostgreSQL |
| `src/shared/config.js` | Čitanje podešavanja iz env varijabli |

### Topic-i

| Topic | Particije | Svrha |
|---|---|---|
| `ticket-events` | 3 | Glavni topic sa svim događajima |
| `ticket-notifications` | 3 | Obaveštenja za kupce |
| `ticket-events-dlq` | 1 | Neispravne poruke |

- Tri particije omogućavaju da do tri consumer-a iste grupe rade paralelno.
- DLQ ima jednu particiju jer je neispravnih poruka malo i ne obrađuju se paralelno.
- Faktor replikacije je 1 jer postoji samo jedan broker.
- Automatsko kreiranje topic-a je isključeno, pa ih pravi samo skripta `scripts/create_topics.sh`.

Kafka radi u Dockeru, u KRaft režimu (bez ZooKeeper-a).

## 3. Producer i consumer logika

**Producer** za svaku rezervaciju pravi niz događaja i uz oko 20% rezervacija dodaje jednu neispravnu poruku. Ključ poruke je `reservation_id`. Kafka iz ključa računa particiju, pa svi događaji iste rezervacije završavaju u istoj particiji i čitaju se redom. Za svaku poruku loguje se ključ, particija i offset.

**Consumer** (grupa `ticket-storage`) loguje dodeljene particije i status svake poruke: `UPISANO`, `DUPLIKAT` ili `DLQ`. Ako baza privremeno nije dostupna, poruka se obrađuje ponovo dok upis ne uspe.

**Processor** (grupa `ticket-processor`) je u posebnoj grupi, pa nezavisno od consumer-a dobija sve događaje. Za svaki ispravan događaj šalje obaveštenje. Ako rezervacija nije plaćena u roku `PAYMENT_TIMEOUT_SECONDS`, šalje `ticket_cancelled` u glavni topic, odakle ga consumer upisuje u bazu.

Ograničenje: spisak neplaćenih rezervacija je u memoriji, pa se pokreće samo jedan processor. Posle ponovnog pokretanja spisak se učitava iz baze.

## 4. DLQ mehanizam

Poruka je neispravna ako:

- nije ispravan JSON objekat
- nema neko obavezno polje
- `event_id` nije UUID, tip je nepoznat ili timestamp nije ispravan
- u `payload` nema koncerta
- iznos rezervacije ili plaćanja nije pozitivan broj

Takva poruka ide u `ticket-events-dlq` zajedno sa razlogom, originalnim tekstom, vremenom greške i mestom odakle je došla (topic, particija, offset). Consumer zatim nastavlja sa sledećom porukom.

## 5. Perzistencija

Tabele pravi `db/init.sql` pri prvom pokretanju baze.

- **`events`**: svaki obrađen događaj (`event_id`, `event_type`, `reservation_id`, `event_time`, `payload`). Kolona `payload` čuva originalni JSON payload.
- **`reservations`**: trenutno stanje svake rezervacije, koje koristi dashboard.

**Idempotentnost:** `event_id` je primarni ključ, a upis koristi `ON CONFLICT (event_id) DO NOTHING`. Ako ista poruka stigne ponovo, preskače se. Događaj i stanje rezervacije upisuju se u istoj transakciji.

## 6. Pokretanje

Potrebni su Docker sa Compose dodatkom, Node.js 20 ili noviji i Git. Komande su za Linux.

```sh
git clone https://github.com/Sw0rdman1/kafka-karte.git
cd kafka-karte
cp .env.example .env
npm install
docker compose up -d
```

Sačekati oko 15 sekundi da se Kafka pokrene, pa kreirati topic-e:

```sh
sh scripts/create_topics.sh
```

Svaku aplikaciju pokrenuti u posebnom terminalu:

```sh
npm run consumer
npm run processor
npm run dashboard
npm run producer 50
```

Broj na kraju je broj rezervacija koje producer simulira.

- Dashboard: http://localhost:3000
- Kafka UI: http://localhost:8080

Provera validacije bez Kafke: `npm run check`

Gašenje: `docker compose down`. Komanda `docker compose down -v` briše i podatke.

### Env varijable

| Varijabla | Značenje |
|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Pristup bazi |
| `POSTGRES_HOST`, `POSTGRES_PORT` | Adresa baze |
| `KAFKA_BROKERS` | Adresa Kafka brokera |
| `TOPIC_EVENTS`, `TOPIC_NOTIFICATIONS`, `TOPIC_DLQ` | Imena topic-a |
| `PAYMENT_TIMEOUT_SECONDS` | Rok za plaćanje rezervacije |
| `DASHBOARD_PORT` | Port dashboarda |

## 7. Izvori

- Primer sa časa, korišćen kao uzor za Docker konfiguraciju i podelu na servise: https://github.com/MilosJolovic123/kafka-mas-26
