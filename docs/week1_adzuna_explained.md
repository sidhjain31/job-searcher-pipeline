# Week 1 — Adzuna Ingestion Pipeline, Explained End to End

**Running picture — the "job-listings newspaper archive":** Every day you send out reporters
(API calls) to collect job ads from a company (Adzuna), you photocopy each ad exactly as printed
(raw landing), stamp each with the date you collected it, file them in a dated drawer, and make
sure that running the collection twice in one day doesn't leave two copies in the drawer.

Keep that archive image in mind — it's reused throughout.

---

## PART A — The Core Concepts

### 1. Ingestion + raw landing (the whole point)
**What it is:** Go ask a source for data and save exactly what comes back, untouched, on disk. No cleaning yet.
**Real-life example:** A museum receives an ancient scroll. Before anyone studies or "cleans" it, they
photograph it exactly as it arrived and lock the photo in the archive. If a restorer later damages the
scroll, the original photo still exists. Your `raw_payload` is that photo.
**In your code:** `write_partition()` writes each job's original JSON into `data/raw/adzuna/...` before anything touches it.

### 2. Idempotency
**What it is:** Running the job once or five times leaves the same result. Not deduplication — you never scan for duplicates.
**Real-life example:** A light switch labeled "OFF." Flip it to OFF once, or press "OFF" five times — the light is
still off. The end state doesn't care how many times you did it. Compare that to a tally counter (the wrong way):
every press adds one, so pressing 5x gives 5 — that's the "append duplicates" bug.
**In your code:** Opening the file in `"w"` mode wipes and rewrites the day's file. Run `ingest_adzuna()` 5x today
-> still exactly 300 records, never 1500.

### 3. Raw / untouched landing
**What it is:** Save every field the source sent, even ones that look useless. Cleaning happens later, downstream.
**Real-life example:** A detective bags everything at a crime scene — even a gum wrapper that seems irrelevant.
Three weeks later that wrapper's the key clue. If they'd thrown it out "because it looked useless," the case is dead.
You keep Adzuna's `__CLASS__` and `redirect_url` fields for the same reason — you don't yet know what's useless.
**In your code:** `build_record` stores the whole job in `raw_payload` and never reaches in to delete anything.

### 4. The wrapper envelope
**What it is:** Every job gets wrapped in the same 4 outer fields — `{source, source_job_id, fetched_at, raw_payload}` —
no matter which source it came from.
**Real-life example:** A mailroom. Letters arrive from three countries in three languages, on three paper sizes.
The mailroom puts each into an identical company envelope with a standard label: sender, tracking number, date received,
and the original letter sealed inside. Now the sorting machine handles all of them the same way — it reads the label,
not the messy letter. Adzuna, Greenhouse, and Lever return totally different JSON, but your envelope makes them all
look the same on the outside.
**In your code:** `build_record("adzuna", job["id"], job, fetched_at)` -> the messy Adzuna job sits sealed inside
`raw_payload`; the four outer fields are identical for every source.

### 5. Secrets in `.env`
**What it is:** API keys live in a `.env` file (which git ignores), never typed into code.
**Real-life example:** Your house key doesn't get engraved on your front door for everyone to copy. You keep it in
your pocket. Hardcoding `app_key = "abc123"` in `adzuna.py` and pushing to GitHub is exactly like taping your key to
the door — and there are burglars (bots) walking down the street trying every door within minutes.
**In your code:** `load_adzuna_credentials()` reads keys from the environment; `.env` is in `.gitignore`, so the code
is safe to publish but the key never leaves your machine.

### 6. Config-driven sources
**What it is:** What to fetch (country, search terms, limits) lives in `config/sources.yaml`, separate from the code
that does the fetching.
**Real-life example:** A coffee machine (the code) vs the menu (the config). You don't rewire the machine to add a new
drink — you add a line to the menu. Want to search "machine learning engineer" too? You add one line to `sources.yaml`;
you don't touch `adzuna.py`.
**In your code:** `load_sources()["adzuna"]["queries"]` reads the search terms from the file.

### 7. Full load vs incremental
**What it is:** Full load = pull everything every run. Incremental = pull only what's new since last time.
**Real-life example:** Full load is emptying your entire mailbox every day and re-sorting it. Incremental is only
grabbing letters that arrived since yesterday. Incremental is faster but needs bookkeeping ("what did I already have?").
Full load is simpler and, crucially, is why replace-the-day works: since the fresh pull already contains everything,
overwriting is correct.
**In your code:** the loop pulls all queries x all pages every run, then overwrites the partition.

### 8. One UTC timestamp per run
**What it is:** Grab a single timestamp at the start of the run. Use it for two things: stamp every record, and name the folder.
**Real-life example:** A batch of cookies from one oven tray. You label the whole tray "baked 3:00 PM" — not each cookie
with its own microsecond. They came out together, so they share one honest time. If each cookie stamped its own "now,"
you'd get 300 slightly different times (3:00:00.001, 3:00:00.007...) that falsely suggest they were baked separately.
**Why UTC:** UTC is like everyone agreeing to use "airport time." If your reporter is in India and your server is in
New York, a shared world clock means the timestamps never get confused by timezones.
**In your code:** `fetched_at = datetime.now(timezone.utc).isoformat()` once, then `date_str = fetched_at[:10]` names `dt=2026-07-05/`.

### 9. `source_job_id` as a string
**What it is:** Force every source's job id to text, even if it arrives as a number.
**Real-life example:** Phone numbers. You never do math on a phone number, and "007" must keep its leading zero — so you
store it as text, not a number. If one source gives id `5768` as a number and another as text, they won't match when you
compare them. Making them all strings is like agreeing everyone writes phone numbers the same way.
**In your code:** `str(source_job_id)` in `build_record` — but the id inside `raw_payload` stays as the original number (untouched).

### 10. NDJSON (newline-delimited JSON)
**What it is:** One complete JSON object per line, instead of one giant array wrapping everything.
**Real-life example:** A spiral notebook where each job is written on its own line vs a single sentence with no
full-stops running across the whole page. If you spill coffee on one line of the notebook, you lose that one line — the
rest is readable. If the giant run-on sentence has one typo in the middle, the whole thing becomes unparseable.
**In your code:** `f.write(json.dumps(rec) + "\n")` — the `\n` puts each record on its own line.

### 11. Partitioning (`dt=YYYY-MM-DD`)
**What it is:** Organize files into folders by source and date.
**Real-life example:** A filing cabinet with a drawer per day. "Show me everything collected on July 5" = open one drawer,
don't sift the whole cabinet. It also makes replace-the-day trivial: to redo July 5, you only touch July 5's drawer.
**In your code:** `data/raw/adzuna/dt=2026-07-05/jobs.ndjson`.

---

## PART B — The Mechanics (the "how", with examples)

### `safe_load` vs `load`
**Real-life example:** `safe_load` is a vending machine — you press a button, you get a snack, nothing else can happen.
`yaml.load` is like handing a stranger a blank cheque and letting them write instructions on it: a malicious YAML file
could make it run harmful commands. Always use the vending machine.
**In your code:** `yaml.safe_load(f)`.

### Path anchoring with `__file__`
**What it is:** Find files relative to where the code lives, not where you ran the command.
**Real-life example:** A fire extinguisher is bolted to a fixed spot on the wall ("next to the kitchen door"). It works no
matter where in the house you're standing. The broken way — "the extinguisher is 3 steps to my left" — depends on where you
stand and fails the moment you move. `open("config/sources.yaml")` is "3 steps to my left"; `Path(__file__).resolve().parents[2]`
is "bolted to the wall."
**In your code:** `PROJECT_ROOT = Path(__file__).resolve().parents[2]`.

### `with open(...)` — the context manager
**Real-life example:** A self-closing gate on a field. You walk through, and it shuts behind you automatically — even if you
trip and fall (an error). Without `with`, it's a gate you must remember to close by hand; forget once (because an error jumped
you past that line) and it's left hanging open.
**In your code:** `with open(SOURCES_PATH, ...) as f:`.

### Why env vars, not reading `.env` directly
**Real-life example:** A wall power socket. Your laptop charger plugs into "the socket" — it doesn't care whether the electricity
comes from the city grid (your `.env` file) or a backup generator (a server's injected env vars). Same plug, works everywhere.
Your code always "plugs into the environment."
**In your code:** `load_dotenv()` fills the socket locally; `os.environ[...]` plugs in.

### Fail loud (missing key + bad HTTP status)
**Real-life example:** A smoke alarm. You want it to shriek the instant there's a problem, right at the source — not stay silent
and let you discover the fire when the whole house is ablaze. A missing key failing quietly = smoke with no alarm; you find out
later via a confusing "unauthorized" error deep in the run.
**In your code:** `os.environ["ADZUNA_APP_KEY"]` (raises `KeyError`) and `response.raise_for_status()` (raises on 401/429/500).

### `params={}` dict vs gluing the URL by hand
**Real-life example:** Filling out an official form vs writing a letter freehand. The form has labeled boxes and handles the
formatting (a space in "data analyst" becomes `%20`, an `&` gets escaped). Freehand, you have to remember every rule yourself
and one slip corrupts the request.
**In your code:** `requests.get(url, params=params, ...)`.

### The key-in-the-URL trap
**Real-life example:** Your full URL is like an envelope with your house key taped to the outside. Printing/logging the URL is
mailing that envelope through many hands. So you only ever describe the envelope safely — "letter to Adzuna, page 1" — never
show the taped-on key.
**In your code:** `print(f"fetching '{query}', page {page} ...")` — search term + page only, never the URL.

### `"w"` vs `"a"` file mode
**Real-life example:** A whiteboard vs a notebook. `"w"` (whiteboard) — you wipe it clean and write today's fresh numbers.
`"a"` (notebook) — you keep adding new pages below the old ones. For "the drawer should hold exactly today's clean pull," you
want the whiteboard.
**In your code:** `open(out_path, "w", ...)`.

### `mkdir(parents=True, exist_ok=True)`
**Real-life example:** Telling an assistant "file this in the July 5 drawer, and if that drawer doesn't exist, build it — and if
it already exists, don't throw a tantrum, just use it." Without `exist_ok=True`, the assistant panics on the second run because
the drawer's already there.
**In your code:** `partition_dir.mkdir(parents=True, exist_ok=True)`.

### Passing `fetched_at` into `build_record`
**Real-life example:** A teacher stamping a stack of 300 exam papers with one date stamp set once at the start of class — so every
paper reads the same date. If each paper "asked the clock" as it was stamped, you'd get 300 slightly different times. Passing the
time in also makes it testable: you handed it `2099-01-01`, so you can check the output is exactly that. A function that invents
"now" can never be checked.
**In your code:** `build_record("adzuna", job["id"], job, fetched_at)` — `fetched_at` created once in `ingest_adzuna`.

### Generic tool vs source-specific edge
**Real-life example:** A universal phone charger (USB-C) in the middle, and different cables/adapters at the edge for each phone
brand. The charger (`build_record`) is generic — it works for everyone. The adapter that knows "this brand's port is here" lives
at the edge (each source file knows where its id is). If you welded an iPhone plug directly onto the charger, Android phones
couldn't use it.
**In your code:** `build_record` never mentions Adzuna; `adzuna.py` supplies `job["id"]`. Greenhouse will supply its id from
wherever it lives.

### Pacing (`time.sleep`)
**Real-life example:** Knocking politely on a door and waiting, vs machine-gun-hammering it 100 times a second. Hammer too fast
and the owner (Adzuna) slams a "429 Too Many Requests" sign and may ban you from the street. A short pause keeps you welcome.
**In your code:** `time.sleep(PACE_SECONDS)` between calls.

### Resilience — narrow vs broad catch
**Real-life example (narrow):** A raincoat — you expected rain (a network blip on one page), so you protect against that specific
thing and carry on.
**Real-life example (broad):** A hospital's triage wall between rooms — if anything at all goes wrong in Room A (fire, flood, power
cut, anything), you seal that room and keep Rooms B and C running. You can't predict every disaster, so you contain any of them.
That's why `run_ingestion.py` catches broad `Exception`: a whole source can die for reasons you never listed.
**In your code:** `except requests.RequestException` (narrow, per page in `adzuna.py`) vs `except Exception` (broad, per source in `run_ingestion.py`).

### Sources as a list + loop
**Real-life example:** A recipe that says "for each guest, do these steps" — written once — vs copy-pasting the same paragraph for
guest 1, guest 2, guest 3. Add a 4th guest? The loop just handles them; the copy-paste version means writing the paragraph again
(and fixing bugs in 3 places).
**In your code:** `for name, ingest in sources:` with `sources = [("adzuna", ingest_adzuna)]`.

### Entry point + `sys.path` bootstrap
**Real-life example:** Before a librarian can fetch you a book, they first need to know which building the library is in.
`run_ingestion.py` first says "the code library is in `src/`" (adds it to the path), then it can go grab the Adzuna book (import it).
Point out the building before reaching for the book.
**In your code:** `sys.path.insert(0, str(SRC))` runs before `from ingestion.adzuna import ingest_adzuna`.

---

## PART C — Full Walkthrough (a "day in the life")

July 5, told as the archive story, start to finish:

**9:00 AM — you run one command:** `python src/ingestion/run_ingestion.py`.

1. **The building sign goes up.** The file first adds `src/` to Python's path (points out where the code library is), then
   imports the Adzuna reporter.
2. **The conductor starts its rounds.** `run()` loops its source list — today just Adzuna — with a triage wall around each
   (broad `try/except`), so a total collapse of one source can't take down the others.
3. **Adzuna's reporter clocks in and checks the clock once:** `2026-07-05T09:00:00Z`. This one stamp goes on every ad and names
   today's drawer, `dt=2026-07-05/`.
4. **Reads the assignment sheet** (`sources.yaml`): country India, search "data analyst" and "data engineer", 50 per page, 3 pages.
   **Grabs the office keys** from `.env` (and if the keys are missing, the smoke alarm shrieks immediately).
5. **Goes collecting** — for each search, for each of 3 pages, one polite knock (`fetch_page`), waiting a beat between knocks
   (`time.sleep`). Each knock returns ~50 raw ads. If one knock gets no answer (a page errors), the reporter notes it loudly and
   moves to the next — doesn't abandon the whole day.
6. **Photocopies each ad into a standard envelope** (`build_record`): stamps source, the ad's id (as text) on the outside, today's
   time, and seals the original untouched ad inside.
7. **Files all 300 envelopes into today's drawer**, one per line (NDJSON), in `dt=2026-07-05/jobs.ndjson`. The drawer is wiped and
   refilled (`"w"`), so if you ran this again at 2 PM you'd still have exactly 300 — not 600.

**Result on disk:** `data/raw/adzuna/dt=2026-07-05/jobs.ndjson` — 300 real jobs, raw, idempotent, resilient.

---

## PART D — File Roles (a real-life office)

```
config/sources.yaml     -> THE ASSIGNMENT BOARD — what to cover today (shareable, public)
.env                    -> THE KEY SAFE — office keys (private; never leaves the building)
src/common/config.py    -> THE RECEPTIONIST — reads the assignment board & fetches keys from the safe
src/common/io.py        -> THE MAILROOM — standard envelopes (build_record) + the filing cabinet (write_partition)
src/ingestion/adzuna.py -> THE ADZUNA REPORTER — knows only the Adzuna beat: go -> collect -> hand to mailroom
src/ingestion/run_ingestion.py -> THE EDITOR-IN-CHIEF — sends out each reporter, and if one reporter fails
                                 entirely, carries on with the others (never cancels the whole edition)
```

- The **receptionist** (`config.py`) doesn't collect news; it just hands out assignments and keys.
- The **mailroom** (`io.py`) doesn't know or care which reporter dropped off an ad — it wraps and files anything identically.
  That's why it's generic and shared.
- The **reporter** (`adzuna.py`) knows one beat and its quirks (where Adzuna hides the id).
- The **editor** (`run_ingestion.py`) sits on top, runs the whole edition, and protects it from any single reporter's collapse.

Next week you simply **hire two more reporters** (`ingest_greenhouse`, `ingest_lever`), add them to the editor's roster (one line
each in the `sources` list), and put their beats on the assignment board (`sources.yaml`). The mailroom, receptionist, and editor
**don't change at all** — that's the payoff of building it this way.

---

## The 3 vocabulary words interviewers probe (the ones that slipped)

- **Idempotency** — re-running lands in the same state (NOT "deduplication").
- **Raw JSON (from the API) vs NDJSON (how you save it)** — keep them separate.
- **The timestamp is grabbed first** — because the whole run shares it.

## How to actually get this into your head (don't just re-read)

1. **Skim once, then close it.** Sleep on it — memory consolidates overnight.
2. **Teach it back with the doc closed.** Rebuild the "day in the life" (Part C) from memory. Where you get stuck = your weak spot.
   Only then check the doc for that one bit.
3. **Make the examples yours.** Pick any 3 concepts and invent your own real-life example, different from the ones here. If you can
   make your own analogy for a concept, you own it.
