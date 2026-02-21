#![allow(non_snake_case)]
extern crate chrono;
extern crate tokio;
extern crate lazy_static;
extern crate dotenvy;

use actix_web::{post, web, App, HttpServer, HttpResponse, Responder};
use reqwest::{Client, Error};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, Duration};
use std::path::{PathBuf, Path};
use lazy_static::lazy_static;
use std::sync::{Arc, Mutex};
use std::io::{Write};
use chrono::prelude::*;
use actix_cors::Cors;
use dotenvy::dotenv;
use std::fs::File;
use std::fs;
use walkdir::WalkDir;

mod database;
use database::{init_database, insert_snapshot, get_snapshots_for_player, validate_snapshot};

#[derive(Clone)]
struct RoTrackerUserProfile {
    TRACKED_PLAYER_ARRAY: Arc<Mutex<Vec<Profile>>>,
    TRACKED_USER_ID: Arc<Mutex<u64>>,
    CURRENT_AUTH_COOKIE: Arc<Mutex<String>>,
}

lazy_static! {
    static ref TRACKED_PLAYER_ARRAY: Arc<Mutex<Vec<Profile>>> = Arc::new(Mutex::new(Vec::new()));
    static ref ROTRACKER_USERS_ARRAY: Arc<Mutex<Vec<RoTrackerUserProfile>>> = Arc::new(Mutex::new(Vec::new()));
    // static ref SERVER_IP_ADDRESS: String = "192.168.56.1".to_string();
}

enum ProfileStatus {
    Offline,
    Online,
    InGame,
    InStudio,
    Unknown,
}

impl ToString for ProfileStatus {
    fn to_string(&self) -> String {
        match self {
            ProfileStatus::Offline => "Offline".to_string(),
            ProfileStatus::Online => "Online".to_string(),
            ProfileStatus::InGame => "InGame".to_string(),
            ProfileStatus::InStudio => "InStudio".to_string(),
            ProfileStatus::Unknown => "Unknown".to_string(),
        }
    }
}

impl TryFrom<String> for ProfileStatus {
    type Error = ();

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "Offline" => Ok(ProfileStatus::Offline),
            "Online" => Ok(ProfileStatus::Online),
            "InGame" => Ok(ProfileStatus::InGame),
            "InStudio" => Ok(ProfileStatus::InStudio),
            _ => Ok(ProfileStatus::Unknown),
        }
    }
}

#[derive(Deserialize, Serialize, Clone, Debug)]
struct Profile {
    player_id: u64,
    player_username: String,
    player_display_name: String,
    player_status: String,
    last_player_status: String,
    player_last_online: String,
    minutes_online: u32,
    minutes_in_game: u32,
    minutes_in_studio: u32,
    place_visits: Vec<PlaceVisit>,
    current_game_id: Option<u64>,
    dated_added: String,
    #[serde(default)]
    is_self_tracked: bool,
    #[serde(skip)]
    current_hour_aggregation: Arc<Mutex<Option<HourlyAggregation>>>,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
struct PlaceVisit {
    place_id: u64,
    place_name: String,
    time_played: u32,
    last_played: String,
}

#[derive(Clone, Debug)]
struct StatusDistribution {
    offline_seconds: u32,
    online_seconds: u32,
    in_game_seconds: u32,
    in_studio_seconds: u32,
}

#[derive(Clone, Debug)]
struct CumulativeMinutes {
    online: u32,
    in_game: u32,
    in_studio: u32,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct StatusChange {
    timestamp: String,
    from_status: String,
    to_status: String,
}

#[derive(Clone, Debug)]
struct HourlyAggregation {
    hour_start: String,
    status_distribution: StatusDistribution,
    cumulative_minutes: CumulativeMinutes,
    games_visited: std::collections::HashSet<u64>,
    primary_game: Option<u64>,
    status_transitions: Vec<StatusChange>,
    last_update: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct StatusDistributionSnapshot {
    offline_percent: f32,
    online_percent: f32,
    in_game_percent: f32,
    in_studio_percent: f32,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct TotalsSnapshot {
    online_minutes: u32,
    in_game_minutes: u32,
    in_studio_minutes: u32,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct HourlySnapshot {
    timestamp: String,
    hour_utc: u32,
    status_distribution: StatusDistributionSnapshot,
    totals: TotalsSnapshot,
    games_visited: Vec<u64>,
    primary_game_id: Option<u64>,
    game_session_count: u32,
    status_change_count: u32,
}

fn record_aggregation_update(
    user: &RoTrackerUserProfile,
    profile: &Profile,
    new_status: &str,
    previous_status: &str,
) {
    let mut aggregation_guard = profile.current_hour_aggregation.lock().unwrap();

    let now_local = chrono::Local::now();
    let current_hour_start = format!(
        "{}",
        now_local.format("%Y-%m-%dT%H:00:00Z")
    );

    // Initialize or get existing aggregation for this hour
    let aggregation = match aggregation_guard.take() {
        Some(agg) => {
            // Check if we need to rotate to new hour (shouldn't happen, but be safe)
            if agg.hour_start != current_hour_start {
                // Return the old one, will be finalized in next batch
                *aggregation_guard = Some(agg);
                return;
            }
            agg
        }
        None => {
            // Create new aggregation for this hour
            HourlyAggregation {
                hour_start: current_hour_start.clone(),
                status_distribution: StatusDistribution {
                    offline_seconds: 0,
                    online_seconds: 0,
                    in_game_seconds: 0,
                    in_studio_seconds: 0,
                },
                cumulative_minutes: CumulativeMinutes {
                    online: 0,
                    in_game: 0,
                    in_studio: 0,
                },
                games_visited: std::collections::HashSet::new(),
                primary_game: None,
                status_transitions: Vec::new(),
                last_update: now_local.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            }
        }
    };

    let mut updated_agg = aggregation;

    // Add 60 seconds to the appropriate status bucket (collection runs every 60 seconds)
    // "Online" means non-offline (Online, InGame, InStudio all count as online),
    // matching the profile JSON where minutes_online increments for all non-offline states.
    match new_status {
        "Offline" => updated_agg.status_distribution.offline_seconds += 60,
        "Online" => {
            updated_agg.status_distribution.online_seconds += 60;
        }
        "InGame" => {
            updated_agg.status_distribution.online_seconds += 60;
            updated_agg.status_distribution.in_game_seconds += 60;
            if let Some(game_id) = profile.current_game_id {
                updated_agg.games_visited.insert(game_id);
            }
        }
        "InStudio" => {
            updated_agg.status_distribution.online_seconds += 60;
            updated_agg.status_distribution.in_studio_seconds += 60;
        }
        _ => {}
    }

    // Track status transitions
    if previous_status != new_status && previous_status != "Unknown" && !previous_status.is_empty() {
        updated_agg.status_transitions.push(StatusChange {
            timestamp: now_local.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            from_status: previous_status.to_string(),
            to_status: new_status.to_string(),
        });
    }

    // Update cumulative minutes from their respective second counters
    updated_agg.cumulative_minutes.online = updated_agg.status_distribution.online_seconds / 60;
    updated_agg.cumulative_minutes.in_game = updated_agg.status_distribution.in_game_seconds / 60;
    updated_agg.cumulative_minutes.in_studio = updated_agg.status_distribution.in_studio_seconds / 60;

    updated_agg.last_update = now_local.format("%Y-%m-%dT%H:%M:%SZ").to_string();

    *aggregation_guard = Some(updated_agg);
}

lazy_static! {
    static ref LAST_FINALIZED_HOUR: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
}

async fn finalize_hourly_snapshots() {
    let now_local = chrono::Local::now();
    let current_hour = now_local.format("%Y-%m-%d %H").to_string();

    // Check if we've already finalized this hour
    {
        let mut last_hour = LAST_FINALIZED_HOUR.lock().unwrap();
        if *last_hour == current_hour {
            return; // Already finalized this hour
        }
        // Mark this hour as finalized
        *last_hour = current_hour.clone();
    }

    let users = ROTRACKER_USERS_ARRAY.lock().unwrap().clone();

    for user in users.iter() {
        let user_id = *user.TRACKED_USER_ID.lock().unwrap();
        let tracked_players = user.TRACKED_PLAYER_ARRAY.lock().unwrap();
        for profile in tracked_players.iter() {
            let mut aggregation_guard = profile.current_hour_aggregation.lock().unwrap();
            if let Some(aggregation) = aggregation_guard.take() {
                // online_seconds includes in_game + in_studio time, so total wall-clock
                // is offline + online (which already covers in_game and in_studio).
                let total_seconds: u32 = aggregation.status_distribution.offline_seconds
                    + aggregation.status_distribution.online_seconds;
                if total_seconds == 0 {
                    continue; // No data collected this hour
                }
                // online-only = online minus the in_game and in_studio subsets
                let online_only_seconds = aggregation.status_distribution.online_seconds
                    .saturating_sub(aggregation.status_distribution.in_game_seconds)
                    .saturating_sub(aggregation.status_distribution.in_studio_seconds);
                let offline_percent = (aggregation.status_distribution.offline_seconds as f32 / total_seconds as f32) * 100.0;
                let online_percent = (online_only_seconds as f32 / total_seconds as f32) * 100.0;
                let in_game_percent = (aggregation.status_distribution.in_game_seconds as f32 / total_seconds as f32) * 100.0;
                let in_studio_percent = (aggregation.status_distribution.in_studio_seconds as f32 / total_seconds as f32) * 100.0;
                let games_visited: Vec<u64> = aggregation.games_visited.iter().copied().collect();
                let primary_game = if games_visited.is_empty() {
                    None
                } else {
                    games_visited.get(0).copied()
                };
                let hour_start_parsed = chrono::DateTime::parse_from_rfc3339(&aggregation.hour_start)
                    .unwrap_or_else(|_| {
                        eprintln!("Failed to parse hour_start: {}", aggregation.hour_start);
                        chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap()
                    });
                let hour_local = hour_start_parsed.hour() as u32;
                let snapshot = HourlySnapshot {
                    timestamp: aggregation.hour_start.clone(),
                    hour_utc: hour_local,
                    status_distribution: StatusDistributionSnapshot {
                        offline_percent,
                        online_percent,
                        in_game_percent,
                        in_studio_percent,
                    },
                    totals: TotalsSnapshot {
                        online_minutes: aggregation.cumulative_minutes.online,
                        in_game_minutes: aggregation.cumulative_minutes.in_game,
                        in_studio_minutes: aggregation.cumulative_minutes.in_studio,
                    },
                    games_visited,
                    primary_game_id: primary_game,
                    game_session_count: aggregation.status_transitions.iter()
                        .filter(|t| t.to_status == "InGame")
                        .count() as u32,
                    status_change_count: aggregation.status_transitions.len() as u32,
                };
                if let Err(e) = validate_snapshot(
                    &snapshot.timestamp,
                    snapshot.status_distribution.offline_percent,
                    snapshot.status_distribution.online_percent,
                    snapshot.status_distribution.in_game_percent,
                    snapshot.status_distribution.in_studio_percent,
                ) {
                    eprintln!("Invalid snapshot for user {}: {}", user_id, e);
                    continue;
                }
                match insert_snapshot(
                    user_id,
                    profile.player_id,
                    &snapshot.timestamp,
                    snapshot.hour_utc,
                    snapshot.status_distribution.offline_percent,
                    snapshot.status_distribution.online_percent,
                    snapshot.status_distribution.in_game_percent,
                    snapshot.status_distribution.in_studio_percent,
                    snapshot.totals.online_minutes,
                    snapshot.totals.in_game_minutes,
                    snapshot.totals.in_studio_minutes,
                    snapshot.primary_game_id,
                    snapshot.game_session_count,
                    snapshot.status_change_count,
                    &snapshot.games_visited,
                ) {
                    Ok(_) => {
                        // Successfully written to database
                    }
                    Err(e) => {
                        eprintln!("Failed to write hourly snapshot (SQLite) for user {} player {}: {}", user_id, profile.player_id, e);
                    }
                }
                // println!(
                //     "[{}] Finalized hourly snapshot for user {} player {} - {} status changes, {} games visited",
                //     Local::now().format("%Y-%m-%d %H:%M:%S"),
                //     user_id,
                //     profile.player_id,
                //     snapshot.status_change_count,
                //     snapshot.games_visited.len()
                // );
            }
        }
    }
}

#[tokio::main]
async fn main() {
    dotenv().ok();
    // load_env_variables();
    // load_tracked_players();
    load_rotracker_users();

    // Initialize SQLite database
    if let Err(e) = init_database() {
        eprintln!("Failed to initialize database: {}", e);
        std::process::exit(1);
    }
    // println!("SQLite database initialized!");

    // println!("Starting minute-by-minute aggregation thread...");
    let main_tracking_thread = tokio::spawn(async move {
        loop {
            // Update all user aggregations every minute
            let _ = update_all_users().await;

            // Write a snapshot to the database every minute for each user/player
            let users = ROTRACKER_USERS_ARRAY.lock().unwrap().clone();
            for user in users.iter() {
                let user_id = *user.TRACKED_USER_ID.lock().unwrap();
                let tracked_players = user.TRACKED_PLAYER_ARRAY.lock().unwrap().clone();
                for profile in tracked_players.iter() {
                    let aggregation_guard = profile.current_hour_aggregation.lock().unwrap();
                    if let Some(aggregation) = aggregation_guard.as_ref() {
                        // online_seconds includes in_game + in_studio time
                        let total_seconds: u32 = aggregation.status_distribution.offline_seconds
                            + aggregation.status_distribution.online_seconds;
                        if total_seconds == 0 {
                            continue;
                        }
                        let online_only_seconds = aggregation.status_distribution.online_seconds
                            .saturating_sub(aggregation.status_distribution.in_game_seconds)
                            .saturating_sub(aggregation.status_distribution.in_studio_seconds);
                        let offline_percent = (aggregation.status_distribution.offline_seconds as f32 / total_seconds as f32) * 100.0;
                        let online_percent = (online_only_seconds as f32 / total_seconds as f32) * 100.0;
                        let in_game_percent = (aggregation.status_distribution.in_game_seconds as f32 / total_seconds as f32) * 100.0;
                        let in_studio_percent = (aggregation.status_distribution.in_studio_seconds as f32 / total_seconds as f32) * 100.0;
                        let games_visited: Vec<u64> = aggregation.games_visited.iter().copied().collect();
                        let primary_game = if games_visited.is_empty() { None } else { games_visited.get(0).copied() };
                        let hour_start_parsed = chrono::DateTime::parse_from_rfc3339(&aggregation.hour_start)
                            .unwrap_or_else(|_| chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap());
                        let hour_local = hour_start_parsed.hour() as u32;
                        let hour_timestamp = aggregation.hour_start.clone();
                        let snapshot = HourlySnapshot {
                            timestamp: hour_timestamp,
                            hour_utc: hour_local,
                            status_distribution: StatusDistributionSnapshot {
                                offline_percent,
                                online_percent,
                                in_game_percent,
                                in_studio_percent,
                            },
                            totals: TotalsSnapshot {
                                online_minutes: aggregation.cumulative_minutes.online,
                                in_game_minutes: aggregation.cumulative_minutes.in_game,
                                in_studio_minutes: aggregation.cumulative_minutes.in_studio,
                            },
                            games_visited,
                            primary_game_id: primary_game,
                            game_session_count: aggregation.status_transitions.iter().filter(|t| t.to_status == "InGame").count() as u32,
                            status_change_count: aggregation.status_transitions.len() as u32,
                        };
                        if let Err(e) = validate_snapshot(
                            &snapshot.timestamp,
                            snapshot.status_distribution.offline_percent,
                            snapshot.status_distribution.online_percent,
                            snapshot.status_distribution.in_game_percent,
                            snapshot.status_distribution.in_studio_percent,
                        ) {
                            eprintln!("Invalid minute snapshot for user {}: {}", user_id, e);
                            continue;
                        }
                        match insert_snapshot(
                            user_id,
                            profile.player_id,
                            &snapshot.timestamp,
                            snapshot.hour_utc,
                            snapshot.status_distribution.offline_percent,
                            snapshot.status_distribution.online_percent,
                            snapshot.status_distribution.in_game_percent,
                            snapshot.status_distribution.in_studio_percent,
                            snapshot.totals.online_minutes,
                            snapshot.totals.in_game_minutes,
                            snapshot.totals.in_studio_minutes,
                            snapshot.primary_game_id,
                            snapshot.game_session_count,
                            snapshot.status_change_count,
                            &snapshot.games_visited,
                        ) {
                            Ok(_) => {},
                            Err(e) => {
                                eprintln!("Failed to write minute snapshot (SQLite) for user {} player {}: {}", user_id, profile.player_id, e);
                            }
                        }
                    }
                }
            }
            sleep(Duration::from_secs(60)).await;
        }
    });
    // println!("Minute-by-minute aggregation thread running!");

    // println!("Starting hourly snapshot separation thread...");
    let hourly_snapshot_thread = tokio::spawn(async move {
        loop {
            // Every minute, check if a new hour has started and finalize hourly snapshot
            sleep(Duration::from_secs(60)).await;
            finalize_hourly_snapshots().await;
        }
    });
    // println!("Hourly snapshot separation thread running!");

    // println!("Starting API server running...");
    let main_web_api_thread = tokio::spawn(async move {
        _ = HttpServer::new(|| {
            let cors = Cors::permissive(); // everything does through

            App::new()
            .wrap(cors)
            .service(track_player)
            .service(untrack_player)
            .service(set_user_info)
            .service(get_tracked_players)
            .service(get_timeseries_player)
        })
        .bind(("127.0.0.1", 3000)).unwrap()
        .run()
        .await;
    });
    // println!("API server running!");
    // println!("Running on 127.0.0.1:3000");

    main_tracking_thread.await.unwrap();
    hourly_snapshot_thread.await.unwrap();
    main_web_api_thread.await.unwrap();
}

#[derive(Deserialize)]
struct UserInformationPayload {
	user_cookie: String,
    user_id: u64,
}

#[post("/set_user_info")]
async fn set_user_info(player_data: web::Json<UserInformationPayload>) -> impl Responder {
    // println!("Request received");

    let cookie = player_data.user_cookie.clone();
    let id: u64 = player_data.user_id;
    let short_cookie: String = cookie.chars().take(9).collect();

    {
        let users = ROTRACKER_USERS_ARRAY.lock().unwrap();
        if let Some(user) = users.iter().find(|u| *u.TRACKED_USER_ID.lock().unwrap() == id) {
            let stored_cookie_clone = user.CURRENT_AUTH_COOKIE.lock().unwrap().clone();
            drop(users); // release global lock

            if stored_cookie_clone == cookie {
                // println!("User {} already has this cookie ({}...), skipping update", id, short_cookie);
                return HttpResponse::Ok().body(format!("No update needed for user {}", id));
            }

            // println!("User {} submitted a different cookie ({}...), validating...", id, short_cookie);
            let is_valid = match validate_roblox_cookie(&cookie).await {
                Ok(valid) => valid,
                Err(e) => {
                    eprintln!("Failed to validate cookie for user {}: {}", id, e);
                    return HttpResponse::InternalServerError().body("Failed to validate Roblox cookie");
                }
            };

            if !is_valid {
                // println!("Provided cookie for user {} is invalid", id);
                return HttpResponse::Unauthorized().body("Provided cookie is not valid");
            }

            let mut users = ROTRACKER_USERS_ARRAY.lock().unwrap();
            if let Some(user) = users.iter_mut().find(|u| *u.TRACKED_USER_ID.lock().unwrap() == id) {
                // update cookie
                {
                    let mut stored_cookie = user.CURRENT_AUTH_COOKIE.lock().unwrap();
                    *stored_cookie = cookie.clone();
                }

                if let Err(e) = write_rotracker_user_info(user) {
                    eprintln!("Failed to write updated user info for {}: {}", id, e);
                    return HttpResponse::InternalServerError().body("Updated in-memory but failed to persist user info");
                }

                // println!("Updated cookie for user {} -> {}...", id, short_cookie);
                return HttpResponse::Ok().body(format!("Updated cookie for user {}", id));
            } else {
                eprintln!("User {} disappeared while validating cookie — aborting update", id);
                return HttpResponse::Conflict().body("User entry changed; try again");
            }
        }
    }

    // 2) User not found — create new profile.
    // println!("No existing user for id {} — validating cookie before creating new profile...", id);
    let is_valid = match validate_roblox_cookie(&cookie).await {
        Ok(valid) => valid,
        Err(e) => {
            eprintln!("Failed to validate cookie for new user {}: {}", id, e);
            return HttpResponse::InternalServerError().body("Failed to validate Roblox cookie");
        }
    };

    if !is_valid {
        // println!("Provided cookie for new user {} is invalid", id);
        return HttpResponse::Unauthorized().body("Provided cookie is not valid");
    }

    {
        let mut users = ROTRACKER_USERS_ARRAY.lock().unwrap();
        if users.iter().any(|u| *u.TRACKED_USER_ID.lock().unwrap() == id) {
            // println!("Race: user {} was created while validating; skipping create", id);
            return HttpResponse::Conflict().body("User created concurrently; try again");
        }

        let new_user = RoTrackerUserProfile {
            TRACKED_PLAYER_ARRAY: Arc::new(Mutex::new(Vec::new())),
            TRACKED_USER_ID: Arc::new(Mutex::new(id)),
            CURRENT_AUTH_COOKIE: Arc::new(Mutex::new(cookie.clone())),
        };

        users.push(new_user);
    } // release lock before doing filesystem I/O below (we will re-lock to get a reference)

    {
        let users = ROTRACKER_USERS_ARRAY.lock().unwrap();
        if let Some(last_user) = users.iter().rev().find(|u| *u.TRACKED_USER_ID.lock().unwrap() == id) {
            if let Err(e) = write_rotracker_user_info(last_user) {
                eprintln!("Failed to write new user info for {}: {}", id, e);
                return HttpResponse::InternalServerError().body("Created user in-memory but failed to persist");
            }
        } else {
            // Strange — user not found after pushing
            eprintln!("Unexpected: created user not found in array after push for id {}", id);
            return HttpResponse::InternalServerError().body("Internal error creating user");
        }
    }

    // println!("Added new RoTracker user with ID {} and cookie {}...", id, short_cookie);
    HttpResponse::Ok().body(format!("Created new user profile for ID {}", id))
}

async fn validate_roblox_cookie(cookie: &str) -> Result<bool, reqwest::Error> {
    let client = reqwest::Client::new();
    let res = client
        .get("https://users.roblox.com/v1/users/authenticated")
        .header("Cookie", format!(".ROBLOSECURITY={}", cookie))
        .send()
        .await?;

    Ok(res.status().is_success())
}

#[derive(Deserialize)]
pub struct TrackPlayerPayload {
    pub user_ID: u64,
    pub player_ID: u64,
    pub user_cookie: String,
}
#[post("/track_player")]
async fn track_player(
    player_data: web::Json<TrackPlayerPayload>,
) -> impl Responder {
    let users_guard = ROTRACKER_USERS_ARRAY.lock().unwrap();

    let user_index_opt = users_guard.iter().position(|u| *u.TRACKED_USER_ID.lock().unwrap() == player_data.user_ID);

    if let Some(user_index) = user_index_opt {
        let stored_cookie = users_guard[user_index].CURRENT_AUTH_COOKIE.lock().unwrap().clone();
        if stored_cookie != player_data.user_cookie {
            return HttpResponse::Unauthorized().body("Invalid cookie for this user ID");
        }

        drop(users_guard);

        let user = &ROTRACKER_USERS_ARRAY.lock().unwrap()[user_index];

        // Check if user is trying to track themselves
        if player_data.player_ID == player_data.user_ID {
            add_self_tracked_player(user, player_data.player_ID).await;
        } else {
            add_player_to_tracked_array(user, player_data.player_ID).await;
        }

        return HttpResponse::Ok().body(format!("Added player: {} for user {}", player_data.player_ID, player_data.user_ID));
    }

    HttpResponse::BadRequest().body("User not found")
}

#[post("/untrack_player")]
async fn untrack_player(
    player_data: web::Json<TrackPlayerPayload>,
) -> impl Responder {
    let users_guard = ROTRACKER_USERS_ARRAY.lock().unwrap();

    let user_index_opt = users_guard
        .iter()
        .position(|u| *u.TRACKED_USER_ID.lock().unwrap() == player_data.user_ID);

    if let Some(user_index) = user_index_opt {
        // Clone cookie for validation
        let stored_cookie = users_guard[user_index]
            .CURRENT_AUTH_COOKIE
            .lock()
            .unwrap()
            .clone();

        if stored_cookie != player_data.user_cookie {
            return HttpResponse::Unauthorized().body("Invalid cookie for this user ID");
        }

        drop(users_guard);

        // Lock again but only for this user
        let user = &ROTRACKER_USERS_ARRAY.lock().unwrap()[user_index];
        {
            let mut tracked_players = user.TRACKED_PLAYER_ARRAY.lock().unwrap();
            let before_len = tracked_players.len();

            tracked_players.retain(|p| p.player_id != player_data.player_ID);

            if tracked_players.len() == before_len {
                return HttpResponse::NotFound().body(format!(
                    "Player {} was not tracked for user {}",
                    player_data.player_ID, player_data.user_ID
                ));
            }
        }

        let mut user_folder_path = PathBuf::from("users");
        user_folder_path.push(player_data.user_ID.to_string());
        user_folder_path.push("tracked_users");
        let tracked_file_path =
            user_folder_path.join(format!("{}.json", player_data.player_ID));

        if tracked_file_path.exists() {
            if let Err(e) = fs::remove_file(&tracked_file_path) {
                eprintln!(
                    "Failed to delete tracked player file {}: {}",
                    tracked_file_path.display(),
                    e
                );
            } else {
                // println!(
                //     "Deleted tracked player file {} for user {}",
                //     tracked_file_path.display(),
                //     player_data.user_ID
                // );
            }
        }

        // Persist the updated user_info.json with magic rust file i/o
        if let Err(e) = write_rotracker_user_info(user) {
            eprintln!(
                "Failed to update user_info.json for user {}: {}",
                player_data.user_ID, e
            );
        }

        return HttpResponse::Ok().body(format!(
            "Removed player {} for user {}",
            player_data.player_ID, player_data.user_ID
        ));
    }

    HttpResponse::BadRequest().body("User not found")
}

#[derive(Deserialize)]
struct GetTrackedPlayersPayload {
    user_ID: u64,
    user_cookie: String,
}

#[post("/get_tracked_players")]
async fn get_tracked_players(
    payload: web::Json<GetTrackedPlayersPayload>,
) -> impl Responder {
    let users_guard = ROTRACKER_USERS_ARRAY.lock().unwrap();

    if let Some(user) = users_guard.iter().find(|u| *u.TRACKED_USER_ID.lock().unwrap() == payload.user_ID) {
        let stored_cookie = user.CURRENT_AUTH_COOKIE.lock().unwrap().clone();

        if stored_cookie != payload.user_cookie {
            return HttpResponse::Unauthorized().body("Invalid cookie for this user ID");
        }

        let tracked_profiles = user.TRACKED_PLAYER_ARRAY.lock().unwrap();
        return HttpResponse::Ok().json(&*tracked_profiles);
    }

    HttpResponse::BadRequest().body("User not found")
}

#[derive(Deserialize)]
struct TimeSeriesQueryPayload {
    user_ID: u64,
    user_cookie: String,
    player_ID: u64,
    start_date: String,  // Format: "2026-02-01"
    end_date: String,    // Format: "2026-02-28"
}

#[derive(Serialize)]
struct TimeSeriesResponse {
    player_id: u64,
    period: String,
    snapshot_count: u32,
    snapshots: Vec<HourlySnapshot>,
}

// Helper type for date range validation and filtering
#[derive(Clone, Debug)]
struct DateRange {
    start: String,
    end: String,
}

impl DateRange {
    fn new(start: String, end: String) -> Result<Self, String> {
        validate_date_format(&start)?;
        validate_date_format(&end)?;
        Ok(DateRange { start, end })
    }

    fn contains(&self, date: &str) -> bool {
        date >= self.start.as_str() && date <= self.end.as_str()
    }
}

fn validate_date_format(date: &str) -> Result<(), String> {
    // Validate YYYY-MM-DD format
    let parts: Vec<&str> = date.split('-').collect();
    if parts.len() != 3 {
        return Err(format!("Invalid date format: {}. Expected YYYY-MM-DD", date));
    }

    if parts[0].len() != 4 || !parts[0].chars().all(|c| c.is_numeric()) {
        return Err("Year must be 4-digit number".to_string());
    }

    if parts[1].len() != 2 || !parts[1].chars().all(|c| c.is_numeric()) {
        return Err("Month must be 2-digit number".to_string());
    }

    if parts[2].len() != 2 || !parts[2].chars().all(|c| c.is_numeric()) {
        return Err("Day must be 2-digit number".to_string());
    }

    Ok(())
}

// Extract date component from HourlySnapshot timestamp
fn extract_snapshot_date(snapshot: &HourlySnapshot) -> Option<String> {
    let parts: Vec<&str> = snapshot.timestamp.split('T').collect();
    parts.get(0).map(|d| d.to_string())
}

// Check if path is a valid hourly snapshot file (HH.json)
fn is_json_snapshot_file(path: &Path) -> bool {
    path.is_file() &&
    path.extension().map_or(false, |ext| ext == "json") &&
    path.file_stem().map_or(false, |stem| {
        let name = stem.to_string_lossy();
        name.len() == 2 && name.chars().all(|c| c.is_numeric())
    })
}

// Load and parse a single hourly snapshot file
fn load_hourly_snapshot(file_path: &Path) -> Result<HourlySnapshot, Box<dyn std::error::Error>> {
    let content = std::fs::read_to_string(file_path)?;
    let snapshot = serde_json::from_str::<HourlySnapshot>(&content)?;
    Ok(snapshot)
}

// Recursively collect all JSON snapshot files from the directory tree
fn collect_snapshot_files(base_path: &PathBuf) -> std::io::Result<Vec<PathBuf>> {
    let files = WalkDir::new(base_path)
        .into_iter()
        .filter_map(|entry| entry.ok())
        .filter(|entry| is_json_snapshot_file(entry.path()))
        .map(|entry| entry.path().to_path_buf())
        .collect();
    Ok(files)
}

#[post("/timeseries/player/{player_id}")]
async fn get_timeseries_player(
player_id: web::Path<u64>,
payload: web::Json<TimeSeriesQueryPayload>,
) -> impl Responder {
    let player_id = player_id.into_inner();
    let users_guard = ROTRACKER_USERS_ARRAY.lock().unwrap();

    // Validate user
    let user_found = users_guard.iter().find(|u| *u.TRACKED_USER_ID.lock().unwrap() == payload.user_ID);

    if let Some(user) = user_found {
        let stored_cookie = user.CURRENT_AUTH_COOKIE.lock().unwrap().clone();

        if stored_cookie != payload.user_cookie {
            return HttpResponse::Unauthorized().body("Invalid cookie for this user ID");
        }

        // Check if player is tracked by this user
        {
            let tracked_players = user.TRACKED_PLAYER_ARRAY.lock().unwrap();
            if !tracked_players.iter().any(|p| p.player_id == player_id) {
                return HttpResponse::NotFound().body("Player not tracked by this user");
            }
        } // Release tracked_players lock

        drop(users_guard); // Release global lock before reading files

        // Prepare date range with validation
        let start_date = payload.start_date.clone();
        let end_date = payload.end_date.clone();
        let user_id = payload.user_ID;


        // Validate date format (date range filtering is now done at DB query level)
        let _date_range = match DateRange::new(start_date.clone(), end_date.clone()) {
            Ok(range) => range,
            Err(e) => return HttpResponse::BadRequest().body(format!("Invalid dates: {}", e)),
        };

        // Query snapshots from SQLite database
        let db_snapshots = match get_snapshots_for_player(user_id, player_id, &start_date, &end_date) {
            Ok(snapshots) => snapshots,
            Err(e) => {
                eprintln!("Failed to query snapshots from database: {}", e);
                // Fallback to empty list on database error
                Vec::new()
            }
        };
        
        // Convert from database format to API response format
        let mut snapshots: Vec<HourlySnapshot> = db_snapshots
            .into_iter()
            .map(|db_snap| HourlySnapshot {
                timestamp: db_snap.timestamp,
                hour_utc: db_snap.hour_utc,
                status_distribution: StatusDistributionSnapshot {
                    offline_percent: db_snap.offline_percent,
                    online_percent: db_snap.online_percent,
                    in_game_percent: db_snap.in_game_percent,
                    in_studio_percent: db_snap.in_studio_percent,
                },
                totals: TotalsSnapshot {
                    online_minutes: db_snap.online_minutes,
                    in_game_minutes: db_snap.in_game_minutes,
                    in_studio_minutes: db_snap.in_studio_minutes,
                },
                games_visited: db_snap.games_visited,
                primary_game_id: db_snap.primary_game_id,
                game_session_count: db_snap.game_session_count,
                status_change_count: db_snap.status_change_count,
            })
            .collect();

        // Sort snapshots by timestamp (should already be sorted from query, but ensure it)
        snapshots.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));

        return HttpResponse::Ok().json(TimeSeriesResponse {
            player_id,
            period: format!("{} to {}", start_date, end_date),
            snapshot_count: snapshots.len() as u32,
            snapshots,
        });
    }

    HttpResponse::BadRequest().body("User not found")
}

async fn update_all_users() -> Result<(), Error> {
    let mut users = ROTRACKER_USERS_ARRAY.lock().unwrap().clone(); // clone to avoid long lock

    for user in users.iter_mut() {
        let player_array_arc = user.TRACKED_PLAYER_ARRAY.clone();
        let user_id_arc = user.TRACKED_USER_ID.clone();
        let cookie_arc = user.CURRENT_AUTH_COOKIE.clone();

        let current_player_id: u64 = *user_id_arc.lock().unwrap();
        let current_cookie = cookie_arc.lock().unwrap().clone();

        if current_player_id == 0 || current_cookie.is_empty() {
            let timestamp: DateTime<Local> = Local::now();
            // println!(
            //     "[{}] Skipping user (id={}): missing id or cookie",
            //     timestamp.format("%Y-%m-%d %H:%M:%S"),
            //     current_player_id
            // );
            continue;
        }

        let mut current_profile_array = player_array_arc.lock().unwrap().clone();

        if current_profile_array.is_empty() {
            // println!(
            //     "[{}] User {} has no profiles to track",
            //     Local::now().format("%Y-%m-%d %H:%M:%S"),
            //     current_player_id
            // );
            continue;
        }

        // Fetch online friends for this user
        let online_friends_array = match get_player_friends_online(&current_player_id, &current_cookie).await {
            Ok(res) => res.data,
            Err(err) => {
                eprintln!("Failed to fetch friends for {}: {}", current_player_id, err);
                continue;
            }
        };

        for profile in current_profile_array.iter_mut() {
            if let Err(err) = update_profile(&current_player_id, profile, &online_friends_array, &current_cookie, user).await {
                eprintln!("Error updating profile {}: {}", profile.player_id, err);
            }
        }

        *(player_array_arc.lock().unwrap()) = current_profile_array.clone();

        // println!(
        //     "[{}] Updated {} profiles for user {}",
        //     Local::now().format("%Y-%m-%d %H:%M:%S"),
        //     current_profile_array.len(),
        //     current_player_id
        // );
    }

    Ok(())
}

async fn update_profile(
    user_id: &u64,
    profile: &mut Profile,
    online_friend_array: &Vec<FriendData>,
    user_cookie: &String,
    user: &RoTrackerUserProfile,
) -> Result<(), Error> {
    // Handle self-tracked profiles using the Presence API
    if profile.is_self_tracked {
        return update_self_tracked_profile(user_id, profile, user_cookie, user).await;
    }

    // Handle regular friend-tracked profiles
    let previous_status = profile.player_status.clone();
    profile.player_status = ProfileStatus::Offline.to_string();
    for friend_profile in online_friend_array.iter() {
        profile.last_player_status = profile.player_status.clone();


        if profile.player_id != friend_profile.id {
            continue;
        }

        match friend_profile
            .userPresence
            .UserPresenceType
            .clone()
            .try_into()
            .unwrap()
        {
            ProfileStatus::Online => handle_online_status(profile, friend_profile).await,
            ProfileStatus::InGame => handle_in_game_status(profile, friend_profile).await,
            ProfileStatus::InStudio => handle_in_studio_status(profile, friend_profile).await,
            _ => {}
        }

        let user_data_result = get_player_user_name(&friend_profile.id).await.unwrap();
        profile.player_username = user_data_result.name.clone();
        profile.player_display_name = user_data_result.displayName.clone();

        // _ = write_player_data(profile.player_id.clone(), profile);
        _ = write_tracked_player_data(user_id, profile);

        // Record aggregation
        record_aggregation_update(user, profile, &profile.player_status, &previous_status);

        return Ok(());
    }

    // _ = write_player_data(profile.player_id.clone(), profile);
    _ = write_tracked_player_data(user_id, profile);

    // Record aggregation for offline status
    record_aggregation_update(user, profile, &profile.player_status, &previous_status);

    Ok(())
}

async fn handle_online_status(profile: &mut Profile, _friend_profile: &FriendData) {
    let timestamp: DateTime<Local> = Local::now();
    
    profile.last_player_status = profile.player_status.clone();
    profile.player_status = ProfileStatus::Online.to_string();
    profile.player_last_online = timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    profile.minutes_online += 1;
}

async fn handle_in_game_status(profile: &mut Profile, _friend_profile: &FriendData) {
    let timestamp: DateTime<Local> = Local::now();

    profile.last_player_status = profile.player_status.clone();
    profile.player_status = ProfileStatus::InGame.to_string();
    profile.player_last_online = timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    profile.minutes_online += 1;
    profile.minutes_in_game += 1;

    let if_new_visit = match new_place_visit(&profile.place_visits, _friend_profile.userPresence.placeId.unwrap()) {
        Ok(result) => result,
        Err(e) => {
            eprintln!("Error checking new place visit: {}", e);
            return;
        }
    };
    
    if if_new_visit {
        let new_place: PlaceVisit = PlaceVisit {
            place_id: _friend_profile.userPresence.placeId.clone().unwrap(),
            place_name: _friend_profile.userPresence.lastLocation.clone(),
            time_played: 1,
            last_played: timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        };
        profile.place_visits.push(new_place);
    } else {
        for place_visit in profile.place_visits.iter_mut() {
            if place_visit.place_id != _friend_profile.userPresence.placeId.unwrap_or(0) {
                continue;
            }
            place_visit.time_played += 1;
            place_visit.last_played = timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string();
            profile.current_game_id = Some(_friend_profile.userPresence.placeId.unwrap_or(0));
            break;
        }
    }
}

async fn handle_in_studio_status(profile: &mut Profile, _friend_profile: &FriendData) {
    let timestamp: DateTime<Local> = Local::now();

    profile.last_player_status = profile.player_status.clone();
    profile.player_status = ProfileStatus::InStudio.to_string();
    profile.player_last_online = timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    profile.minutes_online += 1;
    profile.minutes_in_studio += 1;
}

fn load_rotracker_users() {
    let users_base_dir = Path::new("users");
    if !users_base_dir.exists() {
        return; // No users saved yet
    }

    let mut users_array = ROTRACKER_USERS_ARRAY.lock().unwrap();
    users_array.clear(); // Reset on startup

    for entry in fs::read_dir(users_base_dir).unwrap() {
        let entry = entry.unwrap();
        let user_folder_path = entry.path();
        if !user_folder_path.is_dir() {
            continue;
        }

        // Load user_info.json
        let user_info_path = user_folder_path.join("user_info.json");
        if !user_info_path.exists() {
            eprintln!("Skipping folder {:?}: missing user_info.json", user_folder_path);
            continue;
        }

        let user_info_file = File::open(&user_info_path).unwrap();
        let user_info: RoTrackerUserInfo = serde_json::from_reader(user_info_file).unwrap();

        // Create RoTrackerUserProfile
        let ro_user = RoTrackerUserProfile {
            TRACKED_USER_ID: Arc::new(Mutex::new(user_info.user_id)),
            CURRENT_AUTH_COOKIE: Arc::new(Mutex::new(user_info.cookie)),
            TRACKED_PLAYER_ARRAY: Arc::new(Mutex::new(Vec::new())),
        };

        // Load tracked players
        let tracked_folder_path = user_folder_path.join("tracked_users");
        if tracked_folder_path.exists() {
            for tracked_entry in fs::read_dir(tracked_folder_path).unwrap() {
                let tracked_entry = tracked_entry.unwrap();
                let tracked_path = tracked_entry.path();
                if tracked_path.is_file() && tracked_path.extension().map(|e| e == "json").unwrap_or(false) {
                    let file = File::open(&tracked_path).unwrap();
                    let mut profile: Profile = serde_json::from_reader(file).unwrap();
                    profile.current_hour_aggregation = Arc::new(Mutex::new(None));
                    ro_user.TRACKED_PLAYER_ARRAY.lock().unwrap().push(profile);
                }
            }
        }

        users_array.push(ro_user);
    }
}

fn new_place_visit(place_visit_array: &Vec<PlaceVisit>, place_id: u64) -> Result<bool, Error> {
    for visit in place_visit_array.iter() {
        if visit.place_id == place_id {
            return Ok(false);
        }
    }

    Ok(true)
}

async fn add_self_tracked_player(
    user: &RoTrackerUserProfile,
    player_id: u64,
) {
    // println!("{}", player_id);
    let mut locked_player_array = user.TRACKED_PLAYER_ARRAY.lock().unwrap();

    // Check if player is already tracked
    if locked_player_array.iter().any(|p| p.player_id == player_id) {
        // println!("(ERROR) Player ({}) is already tracked!", player_id);
        return;
    }

    let user_id = *user.TRACKED_USER_ID.lock().unwrap();

    // Fetch user data for the self-tracked player
    let user_data_result = get_player_user_name(&player_id).await.unwrap_or(UserData {
        name: "Unknown".to_string(),
        displayName: "Unknown".to_string(),
    });

    let timestamp: DateTime<Local> = Local::now();
    let profile = Profile {
        player_id,
        player_username: user_data_result.name,
        player_display_name: user_data_result.displayName,
        player_status: ProfileStatus::Offline.to_string(),
        last_player_status: ProfileStatus::Offline.to_string(),
        player_last_online: "Unknown".to_string(),
        minutes_online: 0,
        minutes_in_game: 0,
        minutes_in_studio: 0,
        place_visits: Vec::new(),
        current_game_id: None,
        dated_added: timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        is_self_tracked: true,
        current_hour_aggregation: Arc::new(Mutex::new(None)),
    };

    locked_player_array.push(profile.clone());
    _ = write_tracked_player_data(&user_id, &profile);
    // println!("Added self-tracked player: {}", player_id);
}

async fn update_self_tracked_profile(
    user_id: &u64,
    profile: &mut Profile,
    user_cookie: &String,
    user: &RoTrackerUserProfile,
) -> Result<(), Error> {
    // Fetch presence data from the Presence API
    let presence_data = match get_player_presence(&profile.player_id, user_cookie).await {
        Ok(data) => data,
        Err(err) => {
            eprintln!("Failed to fetch presence for self-tracked user {}: {}", profile.player_id, err);
            // Keep current status if API fails
            let previous_status = profile.last_player_status.clone();
            _ = write_tracked_player_data(user_id, profile);
            record_aggregation_update(user, profile, &profile.player_status, &previous_status);
            return Ok(());
        }
    };

    let timestamp: DateTime<Local> = Local::now();
    let previous_status = profile.player_status.clone();

    // Convert integer UserPresenceType to ProfileStatus string
    // 0 = Offline, 1 = Online, 2 = InGame, 3 = InStudio
    let status_str = match presence_data.user_presence_type {
        1 => "Online",
        2 => "InGame",
        3 => "InStudio",
        _ => "Offline",
    };
    profile.player_status = status_str.to_string();
    profile.player_last_online = timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string();

    // Increment minutes based on status
    match profile.player_status.as_str() {
        "Online" => {
            profile.minutes_online += 1;
        }
        "InGame" => {
            profile.minutes_online += 1;
            profile.minutes_in_game += 1;
            if let Some(place_id) = presence_data.place_id {
                profile.current_game_id = Some(place_id);

                // Update place visits
                let is_new = match new_place_visit(&profile.place_visits, place_id) {
                    Ok(result) => result,
                    Err(_) => true,
                };

                if is_new {
                    let new_place = PlaceVisit {
                        place_id,
                        place_name: presence_data.last_location.clone(),
                        time_played: 1,
                        last_played: timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                    };
                    profile.place_visits.push(new_place);
                } else {
                    for place_visit in profile.place_visits.iter_mut() {
                        if place_visit.place_id == place_id {
                            place_visit.time_played += 1;
                            place_visit.last_played = timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string();
                            break;
                        }
                    }
                }
            }
        }
        "InStudio" => {
            profile.minutes_online += 1;
            profile.minutes_in_studio += 1;
        }
        "Offline" => {
            // Don't increment any minutes for offline status
        }
        _ => {}
    }

    _ = write_tracked_player_data(user_id, profile);

    // Record aggregation
    record_aggregation_update(user, profile, &profile.player_status, &previous_status);

    Ok(())
}

async fn add_player_to_tracked_array(
    user: &RoTrackerUserProfile,
    player_id: u64,
) {
    let mut locked_player_array = user.TRACKED_PLAYER_ARRAY.lock().unwrap();

    // Check if player is already tracked
    if locked_player_array.iter().any(|p| p.player_id == player_id) {
        // println!("(ERROR) Player ({}) is already tracked!", player_id);
        return;
    }

    // Clone/copy values first, then await
    let user_id = *user.TRACKED_USER_ID.lock().unwrap();
    let cookie = user.CURRENT_AUTH_COOKIE.lock().unwrap().clone();

    // Now it's safe to await
    if !check_frendship(&user_id, &cookie, &player_id).await.unwrap_or(false) {
        // println!("(ERROR) Player ({}) is not friended!", player_id);
        return;
    }

    // Fetch online friends for this user
    let online_friends_array = get_player_friends_online(&user_id, &cookie).await.unwrap_or(FriendsOnlineResponse { data: Vec::new() }).data;

    for friends_profile in online_friends_array.iter() {
        if friends_profile.id != player_id {
            continue;
        }

        let user_data_result = get_player_user_name(&friends_profile.id).await.unwrap_or(UserData {
            name: "Unknown".to_string(),
            displayName: "Unknown".to_string(),
        });

        let timestamp: DateTime<Local> = Local::now();
        let profile = Profile {
            player_id: friends_profile.id,
            player_username: user_data_result.name,
            player_display_name: user_data_result.displayName,
            player_status: friends_profile.userPresence.UserPresenceType.clone(),
            last_player_status: ProfileStatus::Offline.to_string(),
            player_last_online: "Unknown".to_string(),
            minutes_online: 0,
            minutes_in_game: 0,
            minutes_in_studio: 0,
            place_visits: Vec::new(),
            current_game_id: friends_profile.userPresence.placeId,
            dated_added: timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            is_self_tracked: false,
            current_hour_aggregation: Arc::new(Mutex::new(None)),
        };

        locked_player_array.push(profile.clone());
        // let _ = write_player_data(profile.player_id, &mut profile.clone());
        _ = write_tracked_player_data(&user_id, &profile);
        // println!("Added player: {}", player_id);
        return;
    }

    // If player not online yet, add default profile
    let timestamp: DateTime<Local> = Local::now();
    let profile = Profile {
        player_id,
        player_username: "Not online yet".to_string(),
        player_display_name: "Not online yet".to_string(),
        player_status: ProfileStatus::Offline.to_string(),
        last_player_status: ProfileStatus::Offline.to_string(),
        player_last_online: "Unknown".to_string(),
        minutes_online: 0,
        minutes_in_game: 0,
        minutes_in_studio: 0,
        place_visits: Vec::new(),
        current_game_id: Some(0),
        dated_added: timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        is_self_tracked: false,
        current_hour_aggregation: Arc::new(Mutex::new(None)),
    };

    locked_player_array.push(profile.clone());
    // let _ = write_player_data(profile.player_id, &mut profile.clone());
    _ = write_tracked_player_data(&user_id, &profile);
    // println!("Added player: {}", player_id);
}

async fn get_player_friends_online(user_id: &u64, user_cookie: &String) -> Result<FriendsOnlineResponse, Error> {
    
    let formatted_url = format!(
        "https://friends.roblox.com/v1/users/{}/friends/online",
        user_id
    );

    let client = Client::new();
    let roblox_cookie = format!(".ROBLOSECURITY={}", user_cookie);

    let response = client
        .get(&formatted_url)
        .header("Cookie", roblox_cookie)
        .send()
        .await?
        .text()
        .await?;

    let parsed_json: FriendsOnlineResponse = match serde_json::from_str(&response) {
        Ok(data) => data,
        Err(e) => {
            eprintln!("Failed to parse response: {}", e);
            eprintln!("Raw response: {}", response);
            return Ok(FriendsOnlineResponse { data: Vec::new() });
        }
    };

    Ok(parsed_json)
}


#[derive(Deserialize, Debug)]
struct UserData {
    name: String,
    displayName: String,
}

async fn get_player_user_name(user_id: &u64) -> Result<UserData, Error> {
    let url = format!("https://users.roblox.com/v1/users/{}", user_id);

    let client = Client::new();
    let response = client.get(&url).send().await?.text().await?;

    // deserialize safely, propagate serde_json errors
    let user_data: UserData = serde_json::from_str(&response).unwrap();
    Ok(user_data)
}



#[allow(dead_code)]
#[derive(Deserialize)]
struct FriendsOnlineResponse {
    #[serde(default)]
    data: Vec<FriendData>,
}


#[allow(dead_code)]
#[derive(Deserialize, Debug)]
struct FriendData {
    userPresence: UserPresence,
    id: u64,
}


#[allow(dead_code)]
#[derive(Deserialize, Debug)]
struct UserPresence {
    UserPresenceType: String,
    UserLocationType: String,
    lastLocation: String,
    placeId: Option<u64>,
    rootPlaceId: Option<u64>,
    gameInstanceId: Option<String>,
    universeId: Option<u64>,
    lastOnline: String,
    joinability: Option<u32>, // NEW FUCKING AHHHHHHHHHH
}


pub async fn check_frendship(user_id: &u64, user_cookie: &String, player_id: &u64) -> Result<bool, Error> {
    let formatted_url = format!(
        "https://friends.roblox.com/v1/users/{}/friends/statuses?userIds={}",
        user_id, player_id
    );

    let client = Client::new();
    let roblox_cookie = format!(".ROBLOSECURITY={}", user_cookie);

    let response = client
        .get(&formatted_url)
        .header("Cookie", &roblox_cookie)
        .send()
        .await?;

    let body_text = response.text().await?;
    let parsed: Result<FriendshipResponse, serde_json::Error> = serde_json::from_str(&body_text);

    match parsed {
        Ok(json) if !json.data.is_empty() => {
            match json.data[0].status.as_str() {
                "Friends" => Ok(true),
                _ => Ok(false),
            }
        }
        Ok(_) => {
            eprintln!("Friendship response empty for user {} and player {}", user_id, player_id);
            Ok(false)
        }
        Err(e) => {
            eprintln!("Failed to parse friendship response: {}", e);
            eprintln!("Raw body: {}", body_text);
            Ok(false)
        }
    }
}

pub async fn get_player_presence(player_id: &u64, user_cookie: &String) -> Result<UserPresenceData, Error> {
    let url = "https://presence.roblox.com/v1/presence/users";

    let client = Client::new();
    let roblox_cookie = format!(".ROBLOSECURITY={}", user_cookie);

    // Request body with userIds array
    let request_body = serde_json::json!({
        "userIds": [player_id]
    });

    let response = client
        .post(url)
        .header("Cookie", &roblox_cookie)
        .json(&request_body)
        .send()
        .await?;

    let body_text = response.text().await?;
    let parsed: Result<UserPresenceResponse, serde_json::Error> = serde_json::from_str(&body_text);

    match parsed {
        Ok(json) if !json.user_presences.is_empty() => {
            Ok(json.user_presences[0].clone())
        }
        Ok(_) => {
            eprintln!("Presence response empty for player {}", player_id);
            // Return offline status as fallback
            Ok(UserPresenceData {
                user_presence_type: 0,
                last_location: "Unknown".to_string(),
                place_id: None,
                root_place_id: None,
                game_id: None,
                universe_id: None,
                user_id: *player_id,
            })
        }
        Err(e) => {
            eprintln!("Failed to parse presence response: {}", e);
            eprintln!("Raw body: {}", body_text);
            // Return offline status as fallback
            Ok(UserPresenceData {
                user_presence_type: 0,
                last_location: "Unknown".to_string(),
                place_id: None,
                root_place_id: None,
                game_id: None,
                universe_id: None,
                user_id: *player_id,
            })
        }
    }
}

#[derive(Deserialize)]
struct Friendship {
    status: String,
}

#[derive(Deserialize)]
struct FriendshipResponse {
    data: Vec<Friendship>,
}

#[allow(dead_code)]
#[derive(Deserialize, Debug, Clone)]
struct UserPresenceData {
    #[serde(rename = "userPresenceType")]
    user_presence_type: i32,
    #[serde(rename = "lastLocation")]
    last_location: String,
    #[serde(rename = "placeId")]
    place_id: Option<u64>,
    #[serde(rename = "rootPlaceId")]
    root_place_id: Option<u64>,
    #[serde(rename = "gameId")]
    game_id: Option<String>,
    #[serde(rename = "universeId")]
    universe_id: Option<u64>,
    #[serde(rename = "userId")]
    user_id: u64,
}

#[allow(dead_code)]
#[derive(Deserialize, Debug)]
struct UserPresenceResponse {
    #[serde(rename = "userPresences")]
    user_presences: Vec<UserPresenceData>,
}

fn write_tracked_player_data(user_id: &u64, profile: &Profile) -> Result<(), std::io::Error> {
    // User folder: "users/{user_id}"
    let mut user_folder_path = PathBuf::from("users");
    user_folder_path.push(user_id.to_string());

    let user_info_file = user_folder_path.join("user_info.json");

    // Check if the user profile exists
    if !user_info_file.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("RoTracker user {} does not exist", user_id),
        ));
    }

    // Path to tracked_users folder
    let mut tracked_folder_path = user_folder_path.clone();
    tracked_folder_path.push("tracked_users");

    // Ensure the tracked_users folder exists
    std::fs::create_dir_all(&tracked_folder_path)?;

    // File path for the tracked player's profile
    let file_path = tracked_folder_path.join(format!("{}.json", profile.player_id));

    // Write/update the player's profile
    let mut file = File::create(&file_path)?;
    let json_data = serde_json::to_string_pretty(&profile)?;
    write!(file, "{}", json_data)?;

    Ok(())
}
#[derive(Serialize, Deserialize, Clone, Debug)]
struct RoTrackerUserInfo {
    user_id: u64,
    cookie: String,
}

fn write_rotracker_user_info(user: &RoTrackerUserProfile) -> std::io::Result<()> {
    let user_id = *user.TRACKED_USER_ID.lock().unwrap();
    let cookie = user.CURRENT_AUTH_COOKIE.lock().unwrap().clone();

    let info = RoTrackerUserInfo { user_id, cookie };

    let mut folder_path = PathBuf::from("users");
    folder_path.push(user_id.to_string());

    std::fs::create_dir_all(&folder_path)?;

    let mut file_path = folder_path;
    file_path.push("user_info.json");

    let mut file = File::create(&file_path)?;
    let json_data = serde_json::to_string_pretty(&info)?;
    write!(file, "{}", json_data)?;

    Ok(())
}

fn write_hourly_snapshot(user_id: u64, player_id: u64, snapshot: &HourlySnapshot) -> std::io::Result<()> {
    // Parse timestamp to extract date components
    // Format: "2026-02-14T14:00:00Z"
    let parts: Vec<&str> = snapshot.timestamp.split('T').collect();
    if parts.len() < 1 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Invalid timestamp format",
        ));
    }

    let date_parts: Vec<&str> = parts[0].split('-').collect();
    if date_parts.len() < 3 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Invalid date format",
        ));
    }

    let year = date_parts[0];
    let month = date_parts[1];
    let day = date_parts[2];

    // Build directory path: users/{user_id}/timeseries/{player_id}/YYYY/MM/DD/
    let mut dir_path = PathBuf::from("users");
    dir_path.push(user_id.to_string());
    dir_path.push("timeseries");
    dir_path.push(player_id.to_string());
    dir_path.push(year);
    dir_path.push(month);
    dir_path.push(day);

    std::fs::create_dir_all(&dir_path)?;

    // File name: HH.json (e.g., "14.json" for 2:00 PM UTC)
    let file_name = format!("{:02}.json", snapshot.hour_utc);
    let file_path = dir_path.join(file_name);

    let mut file = File::create(&file_path)?;
    let json_data = serde_json::to_string_pretty(&snapshot)?;
    write!(file, "{}", json_data)?;

    Ok(())
}

fn parse_roblox_cookie(cookie: String) -> Result<String, &'static str> {
    // Define the prefix to look for
    let prefix = "items.|_";
    
    // Find the position of the prefix in the cookie
    if let Some(start_pos) = cookie.find(prefix) {
        // Calculate the start position of the key
        let key_start_pos = start_pos + prefix.len();
        
        // Extract the key from the cookie string
        let key = &cookie[key_start_pos..];
        
        // Return the key as a String
        Ok(key.to_string())
    } else {
       Err("error parseing roblox cookie") 
    }
}
