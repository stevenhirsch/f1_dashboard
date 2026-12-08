-- F1 Dashboard — Supabase Schema
-- Run this in the Supabase SQL editor to set up all tables and RLS.
-- All upserts are keyed on natural identifiers so running the pipeline twice is safe.
--
-- Migration notes for existing deployments:
--   race_control PK was (session_key, date) — changed to (session_key, date, category, message).
--   Run the following on your live Supabase instance if upgrading from the original schema:
--
--     ALTER TABLE race_control DROP CONSTRAINT race_control_pkey;
--     ALTER TABLE race_control ADD PRIMARY KEY (session_key, date, category, message);
--     ALTER TABLE races ADD COLUMN IF NOT EXISTS circuit_type text;
--     ALTER TABLE starting_grid ADD COLUMN IF NOT EXISTS lap_duration numeric;
--
--   The championship_drivers and championship_teams tables are new — just run their CREATE
--   statements below (they include IF NOT EXISTS so the full file is safe to re-run).
--
--   gmt_offset added to races (2026-03-20):
--     ALTER TABLE races ADD COLUMN IF NOT EXISTS gmt_offset text;
--
--   qualifying_results phase columns added (2026-03-21):
--     ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q1_compound text;
--     ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q2_compound text;
--     ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q3_compound text;
--     ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q1_laps integer;
--     ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q2_laps integer;
--     ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q3_laps integer;
--
--   position and team_radio tables added (Phase 3) — just run their CREATE statements below.
--
--   Phase 5 lap_metrics columns + session_sector_bests table + race_results/qualifying_results/weather
--   additions (2026-03-30) — run the ALTER TABLE block at the bottom of this file.

-- ---------------------------------------------------------------------------
-- races  (meeting metadata)
-- ---------------------------------------------------------------------------
create table if not exists races (
    meeting_key             integer primary key,
    meeting_name            text,
    meeting_official_name   text,
    circuit_short_name      text,
    circuit_key             integer,
    country_name            text,
    country_code            text,
    location                text,
    year                    integer,
    date_start              timestamptz,
    circuit_type            text,       -- "Permanent", "Temporary - Street", or "Temporary - Road"
    gmt_offset              text        -- e.g. "+08:00", "-05:00" — from OpenF1 meetings endpoint
);

alter table races enable row level security;
create policy "anon read" on races for select to anon using (true);


-- ---------------------------------------------------------------------------
-- sessions
-- ---------------------------------------------------------------------------
create table if not exists sessions (
    session_key         integer primary key,
    meeting_key         integer references races(meeting_key),
    session_name        text,
    session_type        text,
    date_start          timestamptz,
    date_end            timestamptz,
    year                integer,
    circuit_key         integer,
    circuit_short_name  text,
    country_name        text,
    location            text
);

alter table sessions enable row level security;
create policy "anon read" on sessions for select to anon using (true);


-- ---------------------------------------------------------------------------
-- drivers  (per session — a driver's team/number can change between seasons)
-- ---------------------------------------------------------------------------
create table if not exists drivers (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    name_acronym    text,
    full_name       text,
    broadcast_name  text,
    team_name       text,
    team_colour     text,
    country_code    text,
    headshot_url    text,
    primary key (session_key, driver_number)
);

alter table drivers enable row level security;
create policy "anon read" on drivers for select to anon using (true);


-- ---------------------------------------------------------------------------
-- laps
-- ---------------------------------------------------------------------------
create table if not exists laps (
    session_key         integer references sessions(session_key),
    driver_number       integer,
    lap_number          integer,
    lap_duration        numeric,
    duration_sector_1   numeric,
    duration_sector_2   numeric,
    duration_sector_3   numeric,
    i1_speed            integer,
    i2_speed            integer,
    st_speed            integer,
    is_pit_out_lap      boolean,
    date_start          timestamptz,
    primary key (session_key, driver_number, lap_number)
);

alter table laps enable row level security;
create policy "anon read" on laps for select to anon using (true);


-- ---------------------------------------------------------------------------
-- lap_metrics  (derived values — populated by Phase 5)
-- ---------------------------------------------------------------------------
create table if not exists lap_metrics (
    session_key                 integer references sessions(session_key),
    driver_number               integer,
    lap_number                  integer,
    -- G-force proxies
    p90_accel_g                 numeric,
    p90_decel_g                 numeric,
    p90_lateral_g               numeric,
    -- Driving inputs
    coasting_ratio              numeric,
    throttle_brake_overlap      numeric,
    smoothness_index            numeric,
    full_throttle_pct           numeric,
    -- Pace
    pace_degradation_rate       numeric,
    clean_air_pace              numeric,
    stint_phase_early_pace      numeric,
    stint_phase_late_pace       numeric,
    -- Braking
    braking_consistency_index   numeric,
    -- Load indices
    high_lateral_load_index     numeric,
    longitudinal_load_index     numeric,
    -- Metadata
    computed_at                 timestamptz default now(),
    primary key (session_key, driver_number, lap_number)
);

alter table lap_metrics enable row level security;
create policy "anon read" on lap_metrics for select to anon using (true);


-- ---------------------------------------------------------------------------
-- stints
-- ---------------------------------------------------------------------------
create table if not exists stints (
    session_key         integer references sessions(session_key),
    driver_number       integer,
    stint_number        integer,
    lap_start           integer,
    lap_end             integer,
    compound            text,
    tyre_age_at_start   integer,
    primary key (session_key, driver_number, stint_number)
);

alter table stints enable row level security;
create policy "anon read" on stints for select to anon using (true);


-- ---------------------------------------------------------------------------
-- pit_stops
-- ---------------------------------------------------------------------------
create table if not exists pit_stops (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    lap_number      integer,
    pit_duration    numeric,
    lane_duration   numeric,    -- time spent in pit lane (entry to exit)
    stop_duration   numeric,    -- stationary time only, available from 2024 US GP onwards
    date            timestamptz,
    primary key (session_key, driver_number, lap_number)
);

alter table pit_stops enable row level security;
create policy "anon read" on pit_stops for select to anon using (true);


-- ---------------------------------------------------------------------------
-- stint_metrics
-- ---------------------------------------------------------------------------
create table if not exists stint_metrics (
    session_key           integer not null references sessions(session_key),
    driver_number         integer not null,
    stint_number          integer not null,
    clean_air_pace_s      numeric,
    dirty_air_pace_s      numeric,
    first_half_pace_s     numeric,
    second_half_pace_s    numeric,
    representative_pace_s numeric,
    racing_lap_count      integer,
    primary key (session_key, driver_number, stint_number)
);

alter table stint_metrics enable row level security;
create policy "anon read" on stint_metrics for select to anon using (true);


-- ---------------------------------------------------------------------------
-- weather
-- ---------------------------------------------------------------------------
create table if not exists weather (
    session_key         integer references sessions(session_key),
    date                timestamptz,
    track_temperature   numeric,
    air_temperature     numeric,
    humidity            numeric,
    pressure            numeric,
    rainfall            numeric,
    wind_direction      integer,
    wind_speed          numeric,
    primary key (session_key, date)
);

alter table weather enable row level security;
create policy "anon read" on weather for select to anon using (true);


-- ---------------------------------------------------------------------------
-- race_control
-- ---------------------------------------------------------------------------
create table if not exists race_control (
    session_key         integer references sessions(session_key),
    date                timestamptz,
    lap_number          integer,
    category            text not null,
    flag                text,
    message             text not null,
    driver_number       integer,
    scope               text,
    sector              integer,
    qualifying_phase    text,   -- e.g. "Q1", "Q2", "Q3" — populated during qualifying sessions
    primary key (session_key, date, category, message)
);

alter table race_control enable row level security;
create policy "anon read" on race_control for select to anon using (true);


-- ---------------------------------------------------------------------------
-- race_results
-- ---------------------------------------------------------------------------
create table if not exists race_results (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    position        integer,
    points          numeric,
    gap_to_leader   text,       -- can be "+N LAP" strings
    duration        numeric,    -- total race seconds for race winner
    number_of_laps  integer,
    dnf             boolean default false,
    dns             boolean default false,
    dsq             boolean default false,
    pit_count       integer,
    fastest_lap_flag boolean,
    status_detail   text,       -- DNF/DSQ reason — populated in Phase 1
    primary key (session_key, driver_number)
);

alter table race_results enable row level security;
create policy "anon read" on race_results for select to anon using (true);


-- ---------------------------------------------------------------------------
-- qualifying_results
-- ---------------------------------------------------------------------------
create table if not exists qualifying_results (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    best_lap_time   numeric,
    best_lap_number integer,
    -- Q1/Q2/Q3 splits — populated in Phase 2
    q1_time         numeric,
    q2_time         numeric,
    q3_time         numeric,
    q1_compound     text,
    q2_compound     text,
    q3_compound     text,
    q1_laps         integer,
    q2_laps         integer,
    q3_laps         integer,
    -- Official qualifying classification from OpenF1 session_result
    -- (not starting_grid, which includes grid penalties)
    position        integer,
    dsq             boolean default false,
    primary key (session_key, driver_number)
);
alter table qualifying_results add column if not exists position integer;
alter table qualifying_results add column if not exists dsq boolean default false;

alter table qualifying_results enable row level security;
create policy "anon read" on qualifying_results for select to anon using (true);


-- ---------------------------------------------------------------------------
-- overtakes
-- ---------------------------------------------------------------------------
create table if not exists overtakes (
    session_key                 integer references sessions(session_key),
    driver_number_overtaking    integer,
    driver_number_overtaken     integer,
    position                    integer,
    date                        timestamptz,
    primary key (session_key, date, driver_number_overtaking, driver_number_overtaken)
);

alter table overtakes enable row level security;
create policy "anon read" on overtakes for select to anon using (true);


-- ---------------------------------------------------------------------------
-- intervals  (gap to leader per driver per timestamp — race/sprint only)
-- ---------------------------------------------------------------------------
create table if not exists intervals (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    date            timestamptz,
    gap_to_leader   numeric,    -- null when driver IS the leader or is lapped
    interval        numeric,    -- gap to the car directly ahead, null when leading or lapped
    laps_down       integer,    -- number of laps behind leader (1 for "+1 LAP", etc.), null when on lead lap
    primary key (session_key, driver_number, date)
);

alter table intervals enable row level security;
create policy "anon read" on intervals for select to anon using (true);


-- ---------------------------------------------------------------------------
-- starting_grid
-- ---------------------------------------------------------------------------
create table if not exists starting_grid (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    position        integer,
    lap_duration    numeric,    -- qualifying lap time that set the grid position
    primary key (session_key, driver_number)
);

alter table starting_grid enable row level security;
create policy "anon read" on starting_grid for select to anon using (true);


-- ---------------------------------------------------------------------------
-- championship_drivers  (Beta endpoint — race sessions only)
-- ---------------------------------------------------------------------------
create table if not exists championship_drivers (
    session_key         integer references sessions(session_key),
    driver_number       integer,
    points_start        numeric,    -- points before race
    points_current      numeric,    -- points during/after race
    position_start      integer,    -- championship position before race
    position_current    integer,    -- championship position during/after race
    primary key (session_key, driver_number)
);

alter table championship_drivers enable row level security;
create policy "anon read" on championship_drivers for select to anon using (true);


-- ---------------------------------------------------------------------------
-- position  (race position over time — race/sprint only; Added in Phase 3)
-- ---------------------------------------------------------------------------
create table if not exists position (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    date            timestamptz,
    position        integer,
    primary key (session_key, driver_number, date)
);

alter table position enable row level security;
create policy "anon read" on position for select to anon using (true);


-- ---------------------------------------------------------------------------
-- team_radio  (radio recording URLs — Added in Phase 3)
-- ---------------------------------------------------------------------------
create table if not exists team_radio (
    session_key     integer references sessions(session_key),
    driver_number   integer,
    date            timestamptz,
    recording_url   text,
    primary key (session_key, driver_number, date)
);

alter table team_radio enable row level security;
create policy "anon read" on team_radio for select to anon using (true);


-- ---------------------------------------------------------------------------
-- championship_teams  (Beta endpoint — race sessions only)
-- ---------------------------------------------------------------------------
create table if not exists championship_teams (
    session_key         integer references sessions(session_key),
    team_name           text,
    points_start        numeric,
    points_current      numeric,
    position_start      integer,
    position_current    integer,
    primary key (session_key, team_name)
);

alter table championship_teams enable row level security;
create policy "anon read" on championship_teams for select to anon using (true);


-- ===========================================================================
-- Phase 5 migrations (2026-03-30)
-- Run these ALTER TABLE statements on your live Supabase instance.
-- All use ADD COLUMN IF NOT EXISTS — safe to re-run.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- lap_metrics — Phase 5 car-data derived columns
-- ---------------------------------------------------------------------------
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS peak_accel_g                              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS peak_decel_g_abs                         numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_acceleration_g_lap             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_acceleration_g_s1              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_acceleration_g_s2              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_acceleration_g_s3              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_deceleration_g_lap             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_deceleration_g_s1              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_deceleration_g_s2              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_linear_deceleration_g_s3              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_speed_kph_lap                         numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_speed_kph_s1                          numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_speed_kph_s2                          numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS max_speed_kph_s3                          numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_ratio_lap                        numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_ratio_s1                         numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_ratio_s2                         numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_ratio_s3                         numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_distance_m_lap                   numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_distance_m_s1                    numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_distance_m_s2                    numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS coasting_distance_m_s3                    numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS estimated_superclipping_distance_m_lap    numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS estimated_superclipping_distance_m_s1     numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS estimated_superclipping_distance_m_s2     numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS estimated_superclipping_distance_m_s3     numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS full_throttle_pct_lap                     numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS full_throttle_pct_s1                      numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS full_throttle_pct_s2                      numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS full_throttle_pct_s3                      numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_brake_overlap_ratio_lap          numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_brake_overlap_ratio_s1           numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_brake_overlap_ratio_s2           numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_brake_overlap_ratio_s3           numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_input_variance_lap               numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_input_variance_s1                numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_input_variance_s2                numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS throttle_input_variance_s3                numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS drs_activation_count                      integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS drs_distance_m                            numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_zone_count_lap                      integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_zone_count_s1                       integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_zone_count_s2                       integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_zone_count_s3                       integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS mean_peak_decel_g_lap                     numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS mean_peak_decel_g_s1                      numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS mean_peak_decel_g_s2                      numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS mean_peak_decel_g_s3                      numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS speed_at_brake_start_kph_lap              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS speed_at_brake_start_kph_s1               numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS speed_at_brake_start_kph_s2               numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS speed_at_brake_start_kph_s3               numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_pct_rank_lap            numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_pct_rank_s1             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_pct_rank_s2             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_pct_rank_s3             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_z_score_lap             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_z_score_s1              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_z_score_s2              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_z_score_s3              numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_category_lap            text;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_category_s1             text;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_category_s2             text;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS brake_entry_speed_category_s3             text;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS is_neutralized                            boolean;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS tyre_age_at_lap                           integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS delta_to_session_best_s1                  numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS delta_to_session_best_s2                  numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS delta_to_session_best_s3                  numeric;

-- ---------------------------------------------------------------------------
-- lap_metrics — Phase 5 battle states + lap context (ingest_battle_states)
-- ---------------------------------------------------------------------------
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS gap_ahead_s1                             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS gap_ahead_s2                             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS gap_ahead_s3                             numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS gap_behind_s1                            numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS gap_behind_s2                            numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS gap_behind_s3                            numeric;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS battle_ahead_s1_driver                  integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS battle_ahead_s2_driver                  integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS battle_ahead_s3_driver                  integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS battle_behind_s1_driver                 integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS battle_behind_s2_driver                 integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS battle_behind_s3_driver                 integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS is_estimated_clean_air                  boolean;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS overtakes_s1                            integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS overtakes_s2                            integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS overtakes_s3                            integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS overtaken_s1                            integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS overtaken_s2                            integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS overtaken_s3                            integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS lap_overtakes                           integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS lap_overtaken                           integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS i1_speed                                integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS i2_speed                                integer;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS sector_context_s1                       jsonb;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS sector_context_s2                       jsonb;
ALTER TABLE lap_metrics ADD COLUMN IF NOT EXISTS sector_context_s3                       jsonb;

-- ---------------------------------------------------------------------------
-- session_sector_bests  (new table — Phase 5)
-- ---------------------------------------------------------------------------
create table if not exists session_sector_bests (
    session_key         integer primary key references sessions(session_key),
    best_s1             numeric,
    best_s2             numeric,
    best_s3             numeric,
    best_s1_driver      integer,
    best_s2_driver      integer,
    best_s3_driver      integer,
    theoretical_best_lap numeric
);

alter table session_sector_bests enable row level security;
create policy "anon read" on session_sector_bests for select to anon using (true);

-- ---------------------------------------------------------------------------
-- race_results — Phase 5 additions
-- ---------------------------------------------------------------------------
ALTER TABLE race_results ADD COLUMN IF NOT EXISTS mean_peak_accel_g              numeric;
ALTER TABLE race_results ADD COLUMN IF NOT EXISTS mean_peak_accel_g_clean        numeric;
ALTER TABLE race_results ADD COLUMN IF NOT EXISTS mean_peak_decel_g_abs          numeric;
ALTER TABLE race_results ADD COLUMN IF NOT EXISTS mean_peak_decel_g_abs_clean    numeric;
ALTER TABLE race_results ADD COLUMN IF NOT EXISTS fastest_lap_flag               boolean;

-- ---------------------------------------------------------------------------
-- qualifying_results — Phase 5 additions
-- ---------------------------------------------------------------------------
ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q1_peak_accel_g     numeric;
ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q1_peak_decel_g_abs  numeric;
ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q2_peak_accel_g     numeric;
ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q2_peak_decel_g_abs  numeric;
ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q3_peak_accel_g     numeric;
ALTER TABLE qualifying_results ADD COLUMN IF NOT EXISTS q3_peak_decel_g_abs  numeric;

-- ---------------------------------------------------------------------------
-- weather — Phase 5 additions
-- ---------------------------------------------------------------------------
ALTER TABLE weather ADD COLUMN IF NOT EXISTS wind_speed       numeric;    -- m/s
ALTER TABLE weather ADD COLUMN IF NOT EXISTS wind_direction   integer;    -- degrees 0–359
ALTER TABLE weather ADD COLUMN IF NOT EXISTS pressure         numeric;    -- mbar

-- ---------------------------------------------------------------------------
-- championship gap fields (Phase 5 season stats, 2026-03-31)
-- ---------------------------------------------------------------------------
ALTER TABLE championship_drivers ADD COLUMN IF NOT EXISTS points_gap_to_leader numeric;
ALTER TABLE championship_drivers ADD COLUMN IF NOT EXISTS points_gap_to_p2     numeric;
ALTER TABLE championship_teams   ADD COLUMN IF NOT EXISTS points_gap_to_leader numeric;
ALTER TABLE championship_teams   ADD COLUMN IF NOT EXISTS points_gap_to_p2     numeric;

-- ---------------------------------------------------------------------------
-- season_driver_stats  (cumulative per-driver stats per round — Phase 5)
-- ---------------------------------------------------------------------------
create table if not exists season_driver_stats (
    year                        integer not null,
    round_number                integer not null,
    driver_number               integer not null,
    -- Participation
    races_entered               integer,
    race_entries                integer,
    sprint_entries              integer,
    races_classified            integer,
    -- DNF/DNS/DSQ (combined + split)
    dnf_count                   integer,
    dns_count                   integer,
    dsq_count                   integer,
    race_dnf_count              integer,
    race_dns_count              integer,
    race_dsq_count              integer,
    sprint_dnf_count            integer,
    sprint_dns_count            integer,
    sprint_dsq_count            integer,
    laps_completed              integer,
    -- Achievements (combined + split)
    wins                        integer,
    race_wins                   integer,
    sprint_wins                 integer,
    podiums                     integer,
    race_podiums                integer,
    sprint_podiums              integer,
    poles                       integer,
    race_poles                  integer,
    sprint_poles                integer,
    fastest_laps                integer,
    -- Points
    points_scored               numeric,    -- cumulative championship points (from API)
    race_points                 numeric,    -- points scored in race sessions only (ingested rounds)
    sprint_points               numeric,    -- points scored in sprint sessions only (ingested rounds)
    -- Teammate comparisons
    wins_over_teammate          integer,
    qualifying_supertime_gap_s  numeric,    -- running mean of driver - teammate best Q time (s)
    percent_of_team_points      numeric,    -- driver pts / team total pts × 100
    -- Action
    total_overtakes_made        integer,
    total_overtakes_suffered    integer,
    total_pit_stops             integer,
    primary key (year, round_number, driver_number)
);

alter table season_driver_stats enable row level security;
create policy "anon read" on season_driver_stats for select to anon using (true);


-- ---------------------------------------------------------------------------
-- season_constructor_stats  (cumulative per-constructor stats per round — Phase 5)
-- ---------------------------------------------------------------------------
create table if not exists season_constructor_stats (
    year            integer not null,
    round_number    integer not null,
    team_name       text    not null,
    -- Points
    points_scored   numeric,    -- cumulative championship points (from API)
    race_points     numeric,
    sprint_points   numeric,
    total_points    numeric,    -- race_points + sprint_points
    -- Achievements (combined + split)
    wins            integer,
    race_wins       integer,
    sprint_wins     integer,
    podiums         integer,
    race_podiums    integer,
    sprint_podiums  integer,
    poles           integer,
    race_poles      integer,
    sprint_poles    integer,
    fastest_laps    integer,
    -- Participation
    races_entered   integer,
    race_entries    integer,
    sprint_entries  integer,
    dnf_count       integer,
    race_dnf_count  integer,
    sprint_dnf_count integer,
    dns_count       integer,
    race_dns_count  integer,
    sprint_dns_count integer,
    dsq_count       integer,
    race_dsq_count  integer,
    sprint_dsq_count integer,
    laps_completed  integer,
    total_pit_stops integer,
    primary key (year, round_number, team_name)
);

alter table season_constructor_stats enable row level security;
create policy "anon read" on season_constructor_stats for select to anon using (true);

-- ---------------------------------------------------------------------------
-- teammate_comparisons  (one row per teammate pair per session)
-- Raw, car-controlled head-to-head data for a future driver-rating model.
-- Teammates are resolved per session from `drivers`, so mid-season swaps and
-- stand-ins pair correctly. Each pair is stored once with driver_a < driver_b;
-- signed gaps are a − b (negative = driver_a faster). Rebuilt per year by
-- ingest_teammate_comparisons (runs with --season-stats and --meeting).
--
-- Status values: classified | dnf | dns | dsq | nc (not classified)
-- Quali columns are filled for Qualifying / Sprint Qualifying sessions,
-- race columns for Race / Sprint sessions; the others are null.
-- ---------------------------------------------------------------------------
create table if not exists teammate_comparisons (
    session_key        integer not null references sessions(session_key),
    driver_a           integer not null,
    driver_b           integer not null check (driver_a < driver_b),
    year               integer not null,
    meeting_key        integer not null,
    session_name       text    not null,   -- Race | Sprint | Qualifying | Sprint Qualifying
    session_date       timestamptz,
    team_name          text    not null,
    -- Classification (all sessions)
    a_status           text,
    b_status           text,
    a_position         integer,
    b_position         integer,
    ahead_driver       integer,            -- null unless both classified
    -- Race / Sprint
    a_grid             integer,
    b_grid             integer,
    a_laps             integer,
    b_laps             integer,
    pace_laps          integer,            -- green-flag laps both completed (excl. lap 1, in/out laps, >107% of median)
    a_pace_median_s    numeric,
    b_pace_median_s    numeric,
    pace_gap_median_s  numeric,            -- median of per-lap (a − b) over those paired laps
    -- Qualifying / Sprint Qualifying
    quali_phase        integer,            -- latest phase (1–3) where both set a time
    a_quali_time_s     numeric,
    b_quali_time_s     numeric,
    quali_gap_s        numeric,            -- a − b in quali_phase
    quali_gap_pct      numeric,            -- (a − b) / b × 100
    primary key (session_key, driver_a, driver_b)
);

create index if not exists teammate_comparisons_year_idx on teammate_comparisons (year);

alter table teammate_comparisons enable row level security;
create policy "anon read" on teammate_comparisons for select to anon using (true);

-- Directional view: one row per (driver, teammate), gaps signed driver − teammate.
-- Handy for "all of driver X's comparisons" without OR-ing on driver_a/driver_b.
create or replace view teammate_comparisons_by_driver with (security_invoker = true) as
select session_key, year, meeting_key, session_name, session_date, team_name,
       driver_a as driver_number, driver_b as teammate_number,
       a_status as status, b_status as teammate_status,
       a_position as position, b_position as teammate_position,
       case when ahead_driver is null then null else ahead_driver = driver_a end as finished_ahead,
       a_grid as grid, b_grid as teammate_grid,
       pace_laps, pace_gap_median_s,
       quali_phase, quali_gap_s, quali_gap_pct
from teammate_comparisons
union all
select session_key, year, meeting_key, session_name, session_date, team_name,
       driver_b, driver_a,
       b_status, a_status,
       b_position, a_position,
       case when ahead_driver is null then null else ahead_driver = driver_b end,
       b_grid, a_grid,
       pace_laps, -pace_gap_median_s,
       quali_phase, -quali_gap_s,
       round(-quali_gap_s / nullif(a_quali_time_s, 0) * 100, 4)  -- relative to the teammate's time
from teammate_comparisons;
