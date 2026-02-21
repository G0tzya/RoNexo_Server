<p align="center">
  <strong>⚙️ RoNexo Companion Server</strong>
</p>

**A high-performance, multi-user Rust backend for real-time Roblox activity tracking, time-series analytics, and persistent data storage.**

RoNexo Companion Server is the local backend that powers the RoNexo Chrome Extension. Built entirely in Rust on top of Actix-Web and SQLite, it manages player tracking lifecycles, collects minute-by-minute presence snapshots, aggregates hourly analytics, and exposes a REST API the extension consumes—all running locally on your machine with zero cloud dependency.

---

## 🚀 Key Features

- **Multi-User Architecture**: Supports multiple RoTracker user profiles simultaneously, each with their own tracked player lists and authentication.
- **Real-Time Presence Polling**: Polls the Roblox Friends & Presence APIs every 60 seconds to capture player status changes (Offline, Online, In-Game, In-Studio).
- **Minute-by-Minute Aggregation**: Continuously accumulates status distribution, cumulative playtime, game visits, and status transitions within each clock hour.
- **Hourly Snapshot Finalization**: At every hour boundary, the current aggregation window is sealed, validated, and persisted to the database as a single analytical record.
- **Self-Tracking Support**: Users can track their own activity via the Roblox Presence API, independent of the friends list.
- **Time-Series Query API**: Retrieve historical snapshots for any tracked player over arbitrary date ranges with a single POST request.
- **Data Integrity Validation**: Every snapshot is validated (timestamp format, percentage bounds, sum-to-100 check) before being committed.
- **Cookie Validation**: Roblox `.ROBLOSECURITY` cookies are validated against the official authenticated-user endpoint before being accepted.
- **WAL-Mode SQLite**: The database runs with Write-Ahead Logging, tuned cache sizes, and foreign key enforcement for concurrent reads and durable writes.
- **Persistent File-Based Profiles**: User credentials and per-player profile JSONs are persisted to disk and automatically restored on server restart.

---

## 🛠️ Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Language** | [Rust](https://www.rust-lang.org/) (2021 Edition) | Memory-safe, zero-cost abstractions |
| **Web Framework** | [Actix-Web 4](https://actix.rs/) | High-throughput async HTTP server |
| **Async Runtime** | [Tokio](https://tokio.rs/) (full features) | Multi-threaded task scheduling |
| **HTTP Client** | [Reqwest](https://docs.rs/reqwest/) | Roblox API communication |
| **Database** | [Rusqlite](https://docs.rs/rusqlite/) (bundled SQLite) | Embedded time-series storage |
| **Serialization** | [Serde](https://serde.rs/) + serde_json | JSON (de)serialization |
| **Date/Time** | [Chrono](https://docs.rs/chrono/) | Timestamp formatting & parsing |
| **CORS** | [actix-cors](https://docs.rs/actix-cors/) | Permissive cross-origin for local extension |
| **Environment** | [dotenvy](https://docs.rs/dotenvy/) | `.env` file loading |
| **File Traversal** | [WalkDir](https://docs.rs/walkdir/) | Recursive snapshot directory scanning |
| **Logging** | [colored](https://docs.rs/colored/) | Colored terminal output |

---

## 📡 API Reference

All endpoints are served on `127.0.0.1:3000` and accept/return JSON via POST.

### `POST /set_user_info`

Register a new user or update an existing user's authentication cookie.

```json
{
  "user_id": "<your_user_id>",
  "user_cookie": "<.ROBLOSECURITY cookie>"
}
```

| Status | Description |
|---|---|
| `200` | User created or cookie updated |
| `401` | Provided cookie failed Roblox validation |
| `409` | Concurrent modification detected — retry |
| `500` | Internal error persisting user data |

---

### `POST /track_player`

Add a player to the authenticated user's tracking list.

```json
{
  "user_ID": "<your_user_id>",
  "player_ID": "<target_player_id>",
  "user_cookie": "<.ROBLOSECURITY cookie>"
}
```

- If `player_ID == user_ID`, the player is registered as **self-tracked** (uses Presence API instead of Friends API).
- Otherwise, friendship status is verified before tracking begins.

| Status | Description |
|---|---|
| `200` | Player added to tracking list |
| `400` | User not found |
| `401` | Cookie mismatch |

---

### `POST /untrack_player`

Remove a player from the authenticated user's tracking list.

```json
{
  "user_ID": "<your_user_id>",
  "player_ID": "<target_player_id>",
  "user_cookie": "<.ROBLOSECURITY cookie>"
}
```

| Status | Description |
|---|---|
| `200` | Player removed |
| `400` | User not found |
| `401` | Cookie mismatch |
| `404` | Player was not being tracked |

---

### `POST /get_tracked_players`

Retrieve the full profile list for an authenticated user.

```json
{
  "user_ID": "<your_user_id>",
  "user_cookie": "<.ROBLOSECURITY cookie>"
}
```

Returns an array of `Profile` objects containing player status, playtime totals, place visit history, and more.

---

### `POST /timeseries/player/{player_id}`

Query time-series snapshot data for a specific tracked player over a date range.

```json
{
  "user_ID": "<your_user_id>",
  "user_cookie": "<.ROBLOSECURITY cookie>",
  "player_ID": "<target_player_id>",
  "start_date": "2026-02-01",
  "end_date": "2026-02-20"
}
```

**Response:**

```json
{
  "player_id": "<target_player_id>",
  "period": "2026-02-01 to 2026-02-20",
  "snapshot_count": 142,
  "snapshots": [
    {
      "timestamp": "2026-02-01T14:00:00Z",
      "hour_utc": 14,
      "status_distribution": {
        "offline_percent": 25.0,
        "online_percent": 10.0,
        "in_game_percent": 60.0,
        "in_studio_percent": 5.0
      },
      "totals": {
        "online_minutes": 6,
        "in_game_minutes": 36,
        "in_studio_minutes": 3
      },
      "games_visited": ["<place_id_1>", "<place_id_2>"],
      "primary_game_id": "<place_id_1>",
      "game_session_count": 2,
      "status_change_count": 5
    }
  ]
}
```

---

## 🏗️ Architecture

```mermaid
graph TD
    EXT["RoNexo Extension"] -->|REST API port 3000| SERVER["Actix-Web Server"]
    SERVER -->|REST API port 3000| EXT
    SERVER --> POLL["Polling Loop 60s"]
    POLL -->|Friends API| ROBLOX["Roblox APIs"]
    POLL -->|Presence API| ROBLOX
    POLL --> AGG["Minute Aggregation Engine"]
    AGG --> HOUR["Hourly Finalizer"]
    HOUR --> DB[("SQLite WAL Mode")]
    AGG --> DB
    SERVER --> DB
    SERVER --> FS["File System users/"]
```

### Core Threads

| Thread | Interval | Responsibility |
|---|---|---|
| **Main Tracking Loop** | 60 s | Polls Roblox APIs, updates profiles, records aggregation, writes minute snapshots to SQLite |
| **Hourly Finalizer** | 60 s (checks hour boundary) | Seals the current hourly window, computes percentages, validates, and persists the finalized snapshot |
| **API Server** | Continuous | Serves the REST API for the extension to interact with |

### Data Flow

1. Every 60 seconds the **Tracking Loop** fetches each user's online friends (or self-presence).
2. For each tracked player, the status is compared to the previous poll, and the **in-memory aggregation** is updated (status seconds, cumulative minutes, game visits, transitions).
3. A running snapshot is upserted into SQLite so the latest data is always queryable.
4. When the clock rolls to a new hour, the **Hourly Finalizer** seals the previous hour's aggregation, validates it, and writes the canonical hourly record.

---

## 📂 Data Storage

```
users/
├── {user_id}/
│   ├── user_info.json            # User ID + encrypted cookie
│   ├── tracked_users/
│   │   ├── {player_id}.json      # Live profile snapshot per tracked player
│   │   └── ...
│   └── timeseries/               # (Legacy) file-based hourly snapshots
│       └── {player_id}/
│           └── YYYY/MM/DD/HH.json
└── timeseries.db                 # SQLite database (primary storage)
```

---

## 📦 Installation & Setup

### Prerequisites

- **Rust** 1.70+ (2021 Edition) — [Install Rust](https://rustup.rs/)
- **C compiler** (for bundled SQLite) — MSVC on Windows, GCC/Clang on Linux/macOS

### Build & Run

```bash
# Clone the repository
git clone <repo-url>
cd backend_rust/Rotracker_Server

# Build in release mode
cargo build --release

# Run the server
cargo run --release
```

The server starts on **`127.0.0.1:3000`** and will:
1. Load all existing user profiles and tracked player lists from the `users/` directory.
2. Initialize the SQLite database (`users/timeseries.db`) with WAL mode.
3. Begin the 60-second polling loop.
4. Begin the hourly snapshot finalizer.
5. Start the Actix-Web API server.

### Environment Variables

Create a `.env` file in the project root for optional configuration (loaded via `dotenvy`).

---

## 🔒 Privacy & Security

- **Localhost Only**: The server binds exclusively to `127.0.0.1`—it is **never** exposed to the network.
- **Cookie Isolation**: `.ROBLOSECURITY` cookies are stored in local JSON files and only transmitted to official `roblox.com` endpoints over HTTPS.
- **No Telemetry**: Zero analytics, crash reports, or outbound connections beyond Roblox's own APIs.
- **Open Source**: Audit the full source at any time.

---

## 🏗️ Project Structure

```
Rotracker_Server/
├── Cargo.toml          # Dependencies & build configuration
├── README.md           # This file
└── src/
    ├── main.rs         # Server entry point, API routes, tracking engine
    └── database.rs     # SQLite schema, queries, and validation
```

---

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📜 License

This project is licensed under the ISC License.
