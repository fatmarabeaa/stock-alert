# How the Stock Alert System Works (the simple version)

> Want the details? See [GUIDE.md](GUIDE.md). This page is the 10-minute version.

## What does it do?

A user says: **"Tell me when Apple (AAPL) goes above $190."**

The system remembers that request, watches stock prices all the time, and the moment AAPL hits
$190 it sends the user a message, in **less than 1 second**.

It must work for **5,000 stocks**, **5 million users**, and **thousands of price changes every second**.

---

## The pieces (think of a restaurant)

| Piece | Restaurant version | What it really does |
|---|---|---|
| **Api** | The waiter | Takes the user's alert request and gives a receipt (201 Created). |
| **SQL Server** | The order book | Permanent storage. Nothing written here is ever lost. |
| **Redis** | The board in the kitchen | Super-fast memory. The engine reads alerts from here, not from SQL. |
| **OutboxWorker** | The runner | Copies new orders from the order book to the kitchen board. |
| **Simulator** | The stock market | Makes fake prices (2,000 per second) so we can test. |
| **Engine – Matcher** | The chef | Checks every new price: "Did this price hit anyone's target?" |
| **Engine – Notifier** | The bell | Tells the user "Your alert fired!", and makes sure it rings **only once**. |

```mermaid
flowchart LR
    U([User]) -->|1. create alert| API[Api]
    API -->|2. save| SQL[(SQL Server)]
    SQL -->|3. copy| OW[OutboxWorker]
    OW -->|4. put in fast memory| R[(Redis)]
    SIM[Simulator] -->|5. prices| R
    R -->|6. check prices| M[Matcher]
    M -->|7. 'alert fired'| N[Notifier]
    N -->|8. mark done once| SQL
    N -->|9. message| U
```

---

## The journey of one alert

1. User sends: *AAPL, above, $190*.
2. Api saves it in SQL Server and answers **"OK, got it"** right away.
3. OutboxWorker copies it into Redis (fast memory).
4. Prices keep flowing in: AAPL 185… 187… 189… **190**.
5. Matcher sees 190 ≥ 190 → "this alert fired!"
6. Notifier marks the alert as **triggered** in SQL and sends the user a message.
7. The alert is removed from Redis so it never fires again.

---

## The three problems we had to solve

The project asks us to **build the simple (naive) version first, break it on purpose, then fix it.**
Every fix can be switched on and off, so we can show the before and after.

### Problem 1: Redis goes down (T1)

**Naive way:** The Api saves to SQL, *then* saves to Redis.
If Redis is down → the user gets an error, but the alert **was already saved** in SQL.
The user clicks "try again" → now there are **2 copies** of the same alert.

**Our fix: the "Outbox" (a to-do list)**
- The Api only writes to SQL: the alert **plus** a note on a to-do list: *"copy alert 42 to Redis"*.
  Both are saved together, or neither is.
- The user gets "OK" immediately; Redis isn't needed for that.
- The OutboxWorker works through the to-do list. If Redis is down it just waits and tries again.
  When Redis is back, the alert arrives there.
- Bonus: each request carries an **Idempotency-Key** (a unique request ID). If the user retries
  with the same ID, we return the same alert instead of making a new one.

> Like a waiter who writes the order in the book and pins a ticket for the kitchen. If the
> kitchen is closed for a minute, the ticket waits. Nobody has to order twice.

### Problem 2: Too many alerts on one stock (T2)

**Naive way:** All alerts for AAPL are in one big list. For **every** new price, the engine
checks **every** alert. 100,000 alerts × 1,000 prices per second = 100 million checks per second.
The engine can't keep up and alerts arrive **seconds late**.

**Our fix: a sorted list (Redis Sorted Set)**
- Keep the alerts **sorted by target price**, like a phone book sorted by name.
- When the price is $190, ask: *"give me only the 'above' alerts with target ≤ 190"*.
- Redis jumps straight to that spot and returns only the ones that fired (usually 0–2).
  The other 99,998 alerts are never touched.

> Finding a name in a phone book: you don't read every page, you jump to the right letter.

### Problem 3: The same message arrives twice (T3)

**Why it happens:** To never lose a message, our system may sometimes deliver the same one
**twice** (this is normal in distributed systems, called "at least once").
**Naive way:** every copy sends a notification → the user gets the same alert 2, 3, 10 times.

**Our fix: "only if still active"**
```sql
UPDATE alerts SET status = 'triggered' WHERE id = 42 AND status = 'active'
```
- The first copy finds the alert *active*, changes it to *triggered* → **send**.
- Every later copy finds it *already triggered* → nothing changes → **ignore**.

> Like a door that can only be opened once: the first person goes through, everyone after finds
> it already open and does nothing.

---

## Technologies (one line each)

| Technology | Why we use it |
|---|---|
| **.NET 10 / C#** | All our services are written in it. |
| **SQL Server** | Safe, permanent storage (the source of truth). |
| **Redis** | Very fast memory: holds alerts, carries the price stream, sends messages. |
| **Redis Streams** | A queue of messages that remembers which ones were processed. |
| **Redis Sorted Sets** | Sorted list by price, which gives fast matching (Problem 2). |
| **WebSocket** | Keeps a live connection open so the user gets the message instantly. |
| **Docker Compose** | Starts everything with one command. |
| **xUnit** | Automated unit tests. |

---

## How to test it on another machine

### Step 1: Install (once)

| Tool | Needed for | Get it |
|---|---|---|
| **Git** (includes Git Bash on Windows) | Getting the code, running the test scripts | git-scm.com |
| **Docker Desktop** | Running everything | docker.com/products/docker-desktop |
| **.NET 10 SDK** | Running the test tool and unit tests | dotnet.microsoft.com/download |

Make sure Docker Desktop is **running** (whale icon in the taskbar) and has at least **4 GB RAM**
(SQL Server needs about 2 GB).

Check in a terminal:
```bash
git --version
docker --version
docker compose version
dotnet --version      # should start with 10.
```

### Step 2: Get the code

```bash
git clone https://github.com/fatmarabeaa/stock-alert.git
cd stock-alert
git checkout feature/core-implementation
```

### Step 3: Start everything

On Windows, run these in **Git Bash** (not PowerShell or cmd).

```bash
cp .env.example .env
docker compose --profile app up -d --build
```

The first time takes **3–5 minutes** (downloading images and building). Then check:

```bash
docker compose ps
```
All services should say **running**, except `db-init`, which should say **exited (0)**. That's
fine: it only creates the database tables and stops.

```bash
curl http://localhost:8080/health
```
Expected: `{"status":"ok","mode":"outbox","sql":"ok","redis":"ok"}`

### Step 4: Try it by hand

Terminal 1: listen for notifications for user 7:
```bash
npx wscat -c "ws://localhost:8080/ws?user_id=7"
```
(needs Node.js; or skip this and just watch the logs: `docker compose logs -f engine`)

Terminal 2: create an alert that fires almost immediately (AAPL above $1):
```bash
curl -X POST http://localhost:8080/api/alerts \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: my-first-test" \
  -d '{"user_id":7,"symbol":"AAPL","target_price":1,"direction":"above"}'
```

Within a few seconds Terminal 1 shows the notification, and the engine log shows a
`NOTIFY user 7: AAPL above 1 hit at ...` line.

### Step 5: Run the tests

| # | Command | What you should see |
|---|---|---|
| 1 | `dotnet test` | `Passed! ... Total: 19` |
| 2 | `./loadtests/smoke.sh` | `PASS: alert N triggered` |
| 3 | `./loadtests/t1-redis-outage.sh naive` | errors (500) and **3** alerts in SQL: the problem |
| 4 | `./loadtests/t1-redis-outage.sh outbox` | `PASS: one alert, cached after Redis came back` |
| 5 | `./loadtests/t2-hot-symbol.sh hash 60` | `busy_pct` near 100, `lag` growing to seconds: the problem |
| 6 | `./loadtests/t2-hot-symbol.sh zset 60` | `busy_pct` low, `lag` in tens of ms: fixed |
| 7 | `./loadtests/t3-replay.sh false` | `notifications sent: 10`: the problem |
| 8 | `./loadtests/t3-replay.sh true` | `notifications sent: 1 -> PASS (exactly once)` |

Write the numbers from tests 5 and 6 into the **Benchmarks** table in [README.md](README.md).

### Step 6: Stop

```bash
docker compose --profile app down        # stop, keep data
docker compose --profile app down -v     # stop and delete all data (fresh start)
```

### If something goes wrong

| Problem | Fix |
|---|---|
| container stock-alert-sqlserver-1 is unhealthy | Run docker compose logs sqlserver --tail 40. *Login failed for user 'sa'* means an old data volume has a different password: run docker compose --profile app down -v, then up again (this deletes the local database). *password policy* means the password in .env is too weak. *2000 megabytes* means Docker needs at least 4 GB RAM. On an *Apple-chip Mac*, turn on Rosetta in Docker Desktop and add platform: linux/amd64 to sqlserver and db-init. |
| db-init failed | Password too weak or SQL Server not ready. Run docker compose logs sqlserver db-init. |
| `db-init` failed | Password too weak or SQL Server not ready. Run `docker compose logs sqlserver db-init`. |
| Port already in use (1433, 6379, 8080) | Another SQL Server/Redis/app is running locally. Stop it, or change the port in `docker-compose.yml`. |
| `\r: command not found` when running a script | Line-ending issue on Windows. Run `dos2unix loadtests/*.sh`, or re-clone after the branch is pushed (`.gitattributes` fixes it). |
| `./loadtests/...: Permission denied` | Run `chmod +x loadtests/*.sh`, or use `bash loadtests/smoke.sh`. |
| Smoke test never passes | Check that prices are flowing: `docker compose logs simulator` and `docker compose logs engine`. |
