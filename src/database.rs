use rusqlite::{Connection, Result as SqliteResult, params};
use chrono::Local;
use std::sync::{Arc, Mutex};
use lazy_static::lazy_static;

/// Global database connection pool
lazy_static! {
    pub static ref DB: Arc<Mutex<Option<Connection>>> = Arc::new(Mutex::new(None));
}

/// Initialize the database connection and create schema if needed
pub fn init_database() -> SqliteResult<()> {
    let db = Connection::open("users/timeseries.db")?;

    // Enable WAL mode for concurrent read/write
    db.execute_batch("PRAGMA journal_mode = WAL;")?;
    db.execute_batch("PRAGMA synchronous = NORMAL;")?;
    db.execute_batch("PRAGMA cache_size = -64000;")?;
    db.execute_batch("PRAGMA foreign_keys = ON;")?;

    // Check schema version
    let user_version: i32 = db.query_row("PRAGMA user_version", [], |row| row.get(0))?;

    if user_version < 1 {
        create_schema(&db)?;
        db.execute("PRAGMA user_version = 1", [])?;
    }

    // Store connection in global
    let mut db_guard = DB.lock().unwrap();
    *db_guard = Some(db);

    Ok(())
}

/// Create database schema
fn create_schema(db: &Connection) -> SqliteResult<()> {
    db.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS hourly_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            player_id INTEGER NOT NULL,
            timestamp TEXT NOT NULL,
            hour_utc INTEGER NOT NULL,
            offline_percent REAL NOT NULL,
            online_percent REAL NOT NULL,
            in_game_percent REAL NOT NULL,
            in_studio_percent REAL NOT NULL,
            online_minutes INTEGER NOT NULL,
            in_game_minutes INTEGER NOT NULL,
            in_studio_minutes INTEGER NOT NULL,
            primary_game_id INTEGER,
            game_session_count INTEGER NOT NULL DEFAULT 0,
            status_change_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL,
            UNIQUE(user_id, player_id, timestamp)
        );

        CREATE INDEX IF NOT EXISTS idx_user_player_timestamp
            ON hourly_snapshots(user_id, player_id, timestamp);
        CREATE INDEX IF NOT EXISTS idx_user_player_date
            ON hourly_snapshots(user_id, player_id, timestamp DESC);

        CREATE TABLE IF NOT EXISTS games_visited (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            snapshot_id INTEGER NOT NULL,
            game_id INTEGER NOT NULL,
            FOREIGN KEY(snapshot_id) REFERENCES hourly_snapshots(id) ON DELETE CASCADE,
            UNIQUE(snapshot_id, game_id)
        );

        CREATE INDEX IF NOT EXISTS idx_snapshot_games
            ON games_visited(snapshot_id);
        "#
    )?;

    Ok(())
}

/// Represents a stored snapshot with database metadata
#[derive(Clone, Debug)]
pub struct DbSnapshot {
    pub id: i64,
    pub timestamp: String,
    pub hour_utc: u32,
    pub offline_percent: f32,
    pub online_percent: f32,
    pub in_game_percent: f32,
    pub in_studio_percent: f32,
    pub online_minutes: u32,
    pub in_game_minutes: u32,
    pub in_studio_minutes: u32,
    pub primary_game_id: Option<u64>,
    pub game_session_count: u32,
    pub status_change_count: u32,
    pub games_visited: Vec<u64>,
}

/// Insert a single snapshot into the database
pub fn insert_snapshot(
    user_id: u64,
    player_id: u64,
    timestamp: &str,
    hour_utc: u32,
    offline_percent: f32,
    online_percent: f32,
    in_game_percent: f32,
    in_studio_percent: f32,
    online_minutes: u32,
    in_game_minutes: u32,
    in_studio_minutes: u32,
    primary_game_id: Option<u64>,
    game_session_count: u32,
    status_change_count: u32,
    games_visited: &[u64],
) -> SqliteResult<i64> {
    let db_guard = DB.lock().unwrap();
    let db = db_guard
        .as_ref()
        .ok_or_else(|| rusqlite::Error::ExecuteReturnedResults)?;

    let created_at = Local::now().timestamp();

    let mut stmt = db.prepare(
        "INSERT INTO hourly_snapshots
        (user_id, player_id, timestamp, hour_utc, offline_percent, online_percent,
         in_game_percent, in_studio_percent, online_minutes, in_game_minutes,
         in_studio_minutes, primary_game_id, game_session_count, status_change_count, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(user_id, player_id, timestamp) DO UPDATE SET
            hour_utc = excluded.hour_utc,
            offline_percent = excluded.offline_percent,
            online_percent = excluded.online_percent,
            in_game_percent = excluded.in_game_percent,
            in_studio_percent = excluded.in_studio_percent,
            online_minutes = excluded.online_minutes,
            in_game_minutes = excluded.in_game_minutes,
            in_studio_minutes = excluded.in_studio_minutes,
            primary_game_id = excluded.primary_game_id,
            game_session_count = excluded.game_session_count,
            status_change_count = excluded.status_change_count",
    )?;

    stmt.execute(params![
        user_id,
        player_id,
        timestamp,
        hour_utc,
        offline_percent,
        online_percent,
        in_game_percent,
        in_studio_percent,
        online_minutes,
        in_game_minutes,
        in_studio_minutes,
        primary_game_id,
        game_session_count,
        status_change_count,
        created_at
    ])?;

    // last_insert_rowid() is unreliable after ON CONFLICT DO UPDATE,
    // so always query for the actual row ID.
    let snapshot_id: i64 = db.query_row(
        "SELECT id FROM hourly_snapshots WHERE user_id = ? AND player_id = ? AND timestamp = ?",
        params![user_id, player_id, timestamp],
        |row| row.get(0),
    )?;

    // Insert games_visited entries
    for &game_id in games_visited {
        db.execute(
            "INSERT OR IGNORE INTO games_visited (snapshot_id, game_id) VALUES (?, ?)",
            params![snapshot_id, game_id],
        )?;
    }

    Ok(snapshot_id)
}

/// Retrieve snapshots for a player within a date range
pub fn get_snapshots_for_player(
    user_id: u64,
    player_id: u64,
    start_date: &str,
    end_date: &str,
) -> SqliteResult<Vec<DbSnapshot>> {
    let db_guard = DB.lock().unwrap();
    let db = db_guard
        .as_ref()
        .ok_or_else(|| rusqlite::Error::ExecuteReturnedResults)?;

    let start_timestamp = format!("{}T00:00:00Z", start_date);

    let mut stmt = db.prepare(
        "SELECT id, timestamp, hour_utc, offline_percent, online_percent,
                in_game_percent, in_studio_percent, online_minutes, in_game_minutes,
                in_studio_minutes, primary_game_id, game_session_count, status_change_count
         FROM hourly_snapshots
         WHERE user_id = ? AND player_id = ? AND timestamp >= ? AND timestamp <= ?
         ORDER BY timestamp ASC",
    )?;

    let snapshots = stmt.query_map(
        params![
            user_id,
            player_id,
            start_timestamp,
            format!("{}T23:59:59Z", end_date)
        ],
        |row| {
            let id: i64 = row.get(0)?;
            let timestamp: String = row.get(1)?;
            let hour_utc: u32 = row.get(2)?;

            Ok((
                id,
                DbSnapshot {
                    id,
                    timestamp,
                    hour_utc,
                    offline_percent: row.get(3)?,
                    online_percent: row.get(4)?,
                    in_game_percent: row.get(5)?,
                    in_studio_percent: row.get(6)?,
                    online_minutes: row.get(7)?,
                    in_game_minutes: row.get(8)?,
                    in_studio_minutes: row.get(9)?,
                    primary_game_id: row.get(10)?,
                    game_session_count: row.get(11)?,
                    status_change_count: row.get(12)?,
                    games_visited: Vec::new(), // Will fill in below
                },
            ))
        },
    )?;

    let mut result = Vec::new();

    for row_result in snapshots {
        let (snapshot_id, mut snapshot) = row_result?;

        // println!("{:?}", snapshot);

        // Fetch games_visited for this snapshot using internal helper (no nested lock)
        let games = get_games_for_snapshot_internal(db, snapshot_id)?;
        snapshot.games_visited = games;

        result.push(snapshot);
    }

    Ok(result)
}

/// Internal helper: Retrieve games visited for a specific snapshot (requires connection passed)
/// This avoids nested mutex locks when called from get_snapshots_for_player()
fn get_games_for_snapshot_internal(
    db: &Connection,
    snapshot_id: i64,
) -> SqliteResult<Vec<u64>> {
    // println!("Fetching games for snapshot: {}", snapshot_id);

    let mut stmt = db.prepare("SELECT game_id FROM games_visited WHERE snapshot_id = ?")?;

    let games = stmt.query_map(params![snapshot_id], |row| row.get::<_, u64>(0))?;

    let mut result = Vec::new();
    for game_result in games {
        result.push(game_result?);
    }

    Ok(result)
}

/// Retrieve games visited for a specific snapshot
fn get_games_for_snapshot(
    _user_id: u64,
    _player_id: u64,
    snapshot_id: i64,
) -> SqliteResult<Vec<u64>> {
    // println!("{} {} {}", _user_id, _player_id, snapshot_id );
    let db_guard = DB.lock().unwrap();
    let db = db_guard
        .as_ref()
        .ok_or_else(|| rusqlite::Error::ExecuteReturnedResults)?;

    // Use internal helper to avoid code duplication
    get_games_for_snapshot_internal(db, snapshot_id)
}

/// Validate snapshot data integrity
pub fn validate_snapshot(
    timestamp: &str,
    offline_percent: f32,
    online_percent: f32,
    in_game_percent: f32,
    in_studio_percent: f32,
) -> Result<(), String> {
    // Validate timestamp format
    if timestamp.is_empty() {
        return Err("Empty timestamp".to_string());
    }

    // Validate timestamp is RFC3339 format
    if let Err(_) = chrono::DateTime::parse_from_rfc3339(timestamp) {
        return Err(format!("Invalid timestamp format: {}", timestamp));
    }

    // Validate percentages sum to 100 (with small tolerance for floating point)
    let total = offline_percent + online_percent + in_game_percent + in_studio_percent;
    if (total - 100.0).abs() > 0.1 {
        return Err(format!(
            "Status percentages don't sum to 100%: {}",
            total
        ));
    }

    // Validate each percentage is 0-100
    if !(0.0..=100.0).contains(&offline_percent)
        || !(0.0..=100.0).contains(&online_percent)
        || !(0.0..=100.0).contains(&in_game_percent)
        || !(0.0..=100.0).contains(&in_studio_percent)
    {
        return Err("Percentage values out of range [0, 100]".to_string());
    }

    Ok(())
}

/// Check database health
pub fn check_health() -> Result<bool, String> {
    let db_guard = DB.lock().unwrap();
    let db = match db_guard.as_ref() {
        Some(d) => d,
        None => return Err("Database not initialized".to_string()),
    };

    match db.query_row("PRAGMA integrity_check", [], |row| {
        row.get::<_, String>(0)
    }) {
        Ok(result) => {
            if result == "ok" {
                Ok(true)
            } else {
                Err(format!("Database integrity check failed: {}", result))
            }
        }
        Err(e) => Err(format!("Failed to check database health: {}", e)),
    }
}

/// Get count of snapshots for a player
pub fn count_snapshots(user_id: u64, player_id: u64) -> SqliteResult<u64> {
    let db_guard = DB.lock().unwrap();
    let db = db_guard
        .as_ref()
        .ok_or_else(|| rusqlite::Error::ExecuteReturnedResults)?;

    db.query_row(
        "SELECT COUNT(*) FROM hourly_snapshots WHERE user_id = ? AND player_id = ?",
        params![user_id, player_id],
        |row| row.get::<_, u64>(0),
    )
}
