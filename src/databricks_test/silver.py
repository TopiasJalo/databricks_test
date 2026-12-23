"""Build the silver layer from the bronze basketball tables.

Per table the silver layer applies:
- typing: try_cast to INT / DOUBLE / DATE / BOOLEAN; unparseable values (blank,
  'TIE', 'None') become NULL instead of failing the build
- deduplication: one row per natural key, latest _ingested_at wins (bronze tables
  contain duplicate keys from the chunked SQLite loads)
- naming: clean snake_case plus a few derived columns (season_start, height_inches)
"""
import argparse

from databricks.sdk.runtime import spark

# (silver table, bronze source, select statement). {src} is the fully qualified bronze table.
# bronze_team_info_common is empty in the source dataset; it is still built as a typed shell.
TABLES = [
    (
        "silver_team",
        "bronze_team",
        """
SELECT
  try_cast(id AS INT) AS team_id,
  full_name,
  abbreviation,
  nickname,
  city,
  state,
  try_cast(year_founded AS INT) AS year_founded,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_team_details",
        "bronze_team_details",
        """
SELECT
  try_cast(team_id AS INT) AS team_id,
  abbreviation,
  nickname,
  try_cast(yearfounded AS INT) AS year_founded,
  city,
  arena,
  try_cast(arenacapacity AS INT) AS arena_capacity,
  owner,
  generalmanager AS general_manager,
  headcoach AS head_coach,
  dleagueaffiliation AS dleague_affiliation,
  facebook,
  instagram,
  twitter,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY team_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_team_history",
        "bronze_team_history",
        """
SELECT
  try_cast(team_id AS INT) AS team_id,
  city,
  nickname,
  try_cast(year_founded AS INT) AS year_founded,
  try_cast(year_active_till AS INT) AS year_active_till,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY team_id, city, year_founded ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_team_info_common",
        "bronze_team_info_common",
        """
SELECT
  try_cast(team_id AS INT) AS team_id,
  season_year,
  team_city,
  team_name,
  team_abbreviation,
  team_conference,
  team_division,
  team_code,
  team_slug,
  try_cast(`w` AS INT) AS wins,
  try_cast(`l` AS INT) AS losses,
  try_cast(pct AS DOUBLE) AS win_pct,
  try_cast(conf_rank AS INT) AS conf_rank,
  try_cast(div_rank AS INT) AS div_rank,
  try_cast(min_year AS INT) AS min_year,
  try_cast(max_year AS INT) AS max_year,
  try_cast(league_id AS INT) AS league_id,
  try_cast(season_id AS INT) AS season_id,
  try_cast(pts_rank AS INT) AS pts_rank,
  try_cast(pts_pg AS DOUBLE) AS pts_per_game,
  try_cast(reb_rank AS INT) AS reb_rank,
  try_cast(reb_pg AS DOUBLE) AS reb_per_game,
  try_cast(ast_rank AS INT) AS ast_rank,
  try_cast(ast_pg AS DOUBLE) AS ast_per_game,
  try_cast(opp_pts_rank AS INT) AS opp_pts_rank,
  try_cast(opp_pts_pg AS DOUBLE) AS opp_pts_per_game,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY team_id, season_year ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_player",
        "bronze_player",
        """
SELECT
  try_cast(id AS INT) AS player_id,
  full_name,
  first_name,
  last_name,
  try_cast(is_active AS BOOLEAN) AS is_active,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_common_player_info",
        "bronze_common_player_info",
        """
SELECT
  try_cast(person_id AS INT) AS person_id,
  first_name,
  last_name,
  display_first_last,
  display_last_comma_first,
  display_fi_last,
  player_slug,
  try_cast(birthdate AS DATE) AS birthdate,
  school,
  country,
  last_affiliation,
  height,
  try_cast(split(height, '-')[0] AS INT) * 12
    + try_cast(get(split(height, '-'), 1) AS INT) AS height_inches,
  try_cast(weight AS INT) AS weight_lbs,
  try_cast(season_exp AS INT) AS seasons_experience,
  try_cast(jersey AS INT) AS jersey,
  position,
  rosterstatus AS roster_status,
  games_played_current_season_flag,
  try_cast(team_id AS INT) AS team_id,
  team_name,
  team_abbreviation,
  team_code,
  team_city,
  playercode AS player_code,
  try_cast(from_year AS INT) AS from_year,
  try_cast(to_year AS INT) AS to_year,
  dleague_flag,
  nba_flag,
  games_played_flag,
  draft_year,
  draft_round,
  draft_number,
  greatest_75_flag,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY person_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_draft_history",
        "bronze_draft_history",
        """
SELECT
  try_cast(person_id AS INT) AS person_id,
  player_name,
  try_cast(season AS INT) AS draft_season,
  try_cast(round_number AS INT) AS round_number,
  try_cast(round_pick AS INT) AS round_pick,
  try_cast(overall_pick AS INT) AS overall_pick,
  draft_type,
  try_cast(team_id AS INT) AS team_id,
  team_city,
  team_name,
  team_abbreviation,
  organization,
  organization_type,
  try_cast(player_profile_flag AS BOOLEAN) AS player_profile_flag,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY person_id, season ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_draft_combine_stats",
        "bronze_draft_combine_stats",
        """
SELECT
  try_cast(season AS INT) AS season,
  try_cast(player_id AS INT) AS player_id,
  first_name,
  last_name,
  player_name,
  position,
  try_cast(height_wo_shoes AS DOUBLE) AS height_wo_shoes,
  height_wo_shoes_ft_in,
  try_cast(height_w_shoes AS DOUBLE) AS height_w_shoes,
  height_w_shoes_ft_in,
  try_cast(try_cast(weight AS DOUBLE) AS INT) AS weight_lbs,
  try_cast(wingspan AS DOUBLE) AS wingspan,
  wingspan_ft_in,
  try_cast(standing_reach AS DOUBLE) AS standing_reach,
  standing_reach_ft_in,
  try_cast(body_fat_pct AS DOUBLE) AS body_fat_pct,
  try_cast(hand_length AS DOUBLE) AS hand_length,
  try_cast(hand_width AS DOUBLE) AS hand_width,
  try_cast(standing_vertical_leap AS DOUBLE) AS standing_vertical_leap,
  try_cast(max_vertical_leap AS DOUBLE) AS max_vertical_leap,
  try_cast(lane_agility_time AS DOUBLE) AS lane_agility_time,
  try_cast(modified_lane_agility_time AS DOUBLE) AS modified_lane_agility_time,
  try_cast(three_quarter_sprint AS DOUBLE) AS three_quarter_sprint,
  try_cast(bench_press AS INT) AS bench_press_reps,
  try_cast(spot_fifteen_corner_left AS DOUBLE) AS spot_fifteen_corner_left,
  try_cast(spot_fifteen_break_left AS DOUBLE) AS spot_fifteen_break_left,
  try_cast(spot_fifteen_top_key AS DOUBLE) AS spot_fifteen_top_key,
  try_cast(spot_fifteen_break_right AS DOUBLE) AS spot_fifteen_break_right,
  try_cast(spot_fifteen_corner_right AS DOUBLE) AS spot_fifteen_corner_right,
  try_cast(spot_college_corner_left AS DOUBLE) AS spot_college_corner_left,
  try_cast(spot_college_break_left AS DOUBLE) AS spot_college_break_left,
  try_cast(spot_college_top_key AS DOUBLE) AS spot_college_top_key,
  try_cast(spot_college_break_right AS DOUBLE) AS spot_college_break_right,
  try_cast(spot_college_corner_right AS DOUBLE) AS spot_college_corner_right,
  try_cast(spot_nba_corner_left AS DOUBLE) AS spot_nba_corner_left,
  try_cast(spot_nba_break_left AS DOUBLE) AS spot_nba_break_left,
  try_cast(spot_nba_top_key AS DOUBLE) AS spot_nba_top_key,
  try_cast(spot_nba_break_right AS DOUBLE) AS spot_nba_break_right,
  try_cast(spot_nba_corner_right AS DOUBLE) AS spot_nba_corner_right,
  try_cast(off_drib_fifteen_break_left AS DOUBLE) AS off_drib_fifteen_break_left,
  try_cast(off_drib_fifteen_top_key AS DOUBLE) AS off_drib_fifteen_top_key,
  try_cast(off_drib_fifteen_break_right AS DOUBLE) AS off_drib_fifteen_break_right,
  try_cast(off_drib_college_break_left AS DOUBLE) AS off_drib_college_break_left,
  try_cast(off_drib_college_top_key AS DOUBLE) AS off_drib_college_top_key,
  try_cast(off_drib_college_break_right AS DOUBLE) AS off_drib_college_break_right,
  try_cast(on_move_fifteen AS DOUBLE) AS on_move_fifteen,
  try_cast(on_move_college AS DOUBLE) AS on_move_college,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY player_id, season ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_game",
        "bronze_game",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(season_id AS INT) AS season_id,
  try_cast(season_id AS INT) % 10000 AS season_start,
  season_type,
  try_cast(game_date AS DATE) AS game_date,
  try_cast(team_id_home AS INT) AS team_id_home,
  team_abbreviation_home,
  team_name_home,
  matchup_home,
  wl_home,
  try_cast(`min` AS INT) AS game_minutes,
  try_cast(fgm_home AS INT) AS fgm_home,
  try_cast(fga_home AS INT) AS fga_home,
  try_cast(fg_pct_home AS DOUBLE) AS fg_pct_home,
  try_cast(fg3m_home AS INT) AS fg3m_home,
  try_cast(fg3a_home AS INT) AS fg3a_home,
  try_cast(fg3_pct_home AS DOUBLE) AS fg3_pct_home,
  try_cast(ftm_home AS INT) AS ftm_home,
  try_cast(fta_home AS INT) AS fta_home,
  try_cast(ft_pct_home AS DOUBLE) AS ft_pct_home,
  try_cast(oreb_home AS INT) AS oreb_home,
  try_cast(dreb_home AS INT) AS dreb_home,
  try_cast(reb_home AS INT) AS reb_home,
  try_cast(ast_home AS INT) AS ast_home,
  try_cast(stl_home AS INT) AS stl_home,
  try_cast(blk_home AS INT) AS blk_home,
  try_cast(tov_home AS INT) AS tov_home,
  try_cast(pf_home AS INT) AS pf_home,
  try_cast(pts_home AS INT) AS pts_home,
  try_cast(plus_minus_home AS INT) AS plus_minus_home,
  try_cast(video_available_home AS BOOLEAN) AS video_available_home,
  try_cast(team_id_away AS INT) AS team_id_away,
  team_abbreviation_away,
  team_name_away,
  matchup_away,
  wl_away,
  try_cast(fgm_away AS INT) AS fgm_away,
  try_cast(fga_away AS INT) AS fga_away,
  try_cast(fg_pct_away AS DOUBLE) AS fg_pct_away,
  try_cast(fg3m_away AS INT) AS fg3m_away,
  try_cast(fg3a_away AS INT) AS fg3a_away,
  try_cast(fg3_pct_away AS DOUBLE) AS fg3_pct_away,
  try_cast(ftm_away AS INT) AS ftm_away,
  try_cast(fta_away AS INT) AS fta_away,
  try_cast(ft_pct_away AS DOUBLE) AS ft_pct_away,
  try_cast(oreb_away AS INT) AS oreb_away,
  try_cast(dreb_away AS INT) AS dreb_away,
  try_cast(reb_away AS INT) AS reb_away,
  try_cast(ast_away AS INT) AS ast_away,
  try_cast(stl_away AS INT) AS stl_away,
  try_cast(blk_away AS INT) AS blk_away,
  try_cast(tov_away AS INT) AS tov_away,
  try_cast(pf_away AS INT) AS pf_away,
  try_cast(pts_away AS INT) AS pts_away,
  try_cast(plus_minus_away AS INT) AS plus_minus_away,
  try_cast(video_available_away AS BOOLEAN) AS video_available_away,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_game_info",
        "bronze_game_info",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(game_date AS DATE) AS game_date,
  try_cast(attendance AS INT) AS attendance,
  game_time,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_game_summary",
        "bronze_game_summary",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(game_date_est AS DATE) AS game_date_est,
  try_cast(game_sequence AS INT) AS game_sequence,
  try_cast(game_status_id AS INT) AS game_status_id,
  game_status_text,
  gamecode AS game_code,
  try_cast(home_team_id AS INT) AS home_team_id,
  try_cast(visitor_team_id AS INT) AS visitor_team_id,
  try_cast(season AS INT) AS season,
  try_cast(live_period AS INT) AS live_period,
  live_pc_time,
  natl_tv_broadcaster_abbreviation,
  live_period_time_bcast,
  try_cast(wh_status AS INT) AS wh_status,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_line_score",
        "bronze_line_score",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(game_date_est AS DATE) AS game_date_est,
  try_cast(game_sequence AS INT) AS game_sequence,
  try_cast(team_id_home AS INT) AS team_id_home,
  team_abbreviation_home,
  team_city_name_home,
  team_nickname_home,
  team_wins_losses_home,
  try_cast(pts_qtr1_home AS INT) AS pts_qtr1_home,
  try_cast(pts_qtr2_home AS INT) AS pts_qtr2_home,
  try_cast(pts_qtr3_home AS INT) AS pts_qtr3_home,
  try_cast(pts_qtr4_home AS INT) AS pts_qtr4_home,
  try_cast(pts_ot1_home AS INT) AS pts_ot1_home,
  try_cast(pts_ot2_home AS INT) AS pts_ot2_home,
  try_cast(pts_ot3_home AS INT) AS pts_ot3_home,
  try_cast(pts_ot4_home AS INT) AS pts_ot4_home,
  try_cast(pts_ot5_home AS INT) AS pts_ot5_home,
  try_cast(pts_ot6_home AS INT) AS pts_ot6_home,
  try_cast(pts_ot7_home AS INT) AS pts_ot7_home,
  try_cast(pts_ot8_home AS INT) AS pts_ot8_home,
  try_cast(pts_ot9_home AS INT) AS pts_ot9_home,
  try_cast(pts_ot10_home AS INT) AS pts_ot10_home,
  try_cast(pts_home AS INT) AS pts_home,
  try_cast(team_id_away AS INT) AS team_id_away,
  team_abbreviation_away,
  team_city_name_away,
  team_nickname_away,
  team_wins_losses_away,
  try_cast(pts_qtr1_away AS INT) AS pts_qtr1_away,
  try_cast(pts_qtr2_away AS INT) AS pts_qtr2_away,
  try_cast(pts_qtr3_away AS INT) AS pts_qtr3_away,
  try_cast(pts_qtr4_away AS INT) AS pts_qtr4_away,
  try_cast(pts_ot1_away AS INT) AS pts_ot1_away,
  try_cast(pts_ot2_away AS INT) AS pts_ot2_away,
  try_cast(pts_ot3_away AS INT) AS pts_ot3_away,
  try_cast(pts_ot4_away AS INT) AS pts_ot4_away,
  try_cast(pts_ot5_away AS INT) AS pts_ot5_away,
  try_cast(pts_ot6_away AS INT) AS pts_ot6_away,
  try_cast(pts_ot7_away AS INT) AS pts_ot7_away,
  try_cast(pts_ot8_away AS INT) AS pts_ot8_away,
  try_cast(pts_ot9_away AS INT) AS pts_ot9_away,
  try_cast(pts_ot10_away AS INT) AS pts_ot10_away,
  try_cast(pts_away AS INT) AS pts_away,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_officials",
        "bronze_officials",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(official_id AS INT) AS official_id,
  first_name,
  last_name,
  try_cast(jersey_num AS INT) AS jersey_num,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id, official_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_inactive_players",
        "bronze_inactive_players",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(player_id AS INT) AS player_id,
  first_name,
  last_name,
  try_cast(jersey_num AS INT) AS jersey_num,
  try_cast(team_id AS INT) AS team_id,
  team_city,
  team_name,
  team_abbreviation,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id, player_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_other_stats",
        "bronze_other_stats",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(league_id AS INT) AS league_id,
  try_cast(team_id_home AS INT) AS team_id_home,
  team_abbreviation_home,
  team_city_home,
  try_cast(pts_paint_home AS INT) AS pts_paint_home,
  try_cast(pts_2nd_chance_home AS INT) AS pts_2nd_chance_home,
  try_cast(pts_fb_home AS INT) AS pts_fast_break_home,
  try_cast(largest_lead_home AS INT) AS largest_lead_home,
  try_cast(lead_changes AS INT) AS lead_changes,
  try_cast(times_tied AS INT) AS times_tied,
  try_cast(team_turnovers_home AS INT) AS team_turnovers_home,
  try_cast(total_turnovers_home AS INT) AS total_turnovers_home,
  try_cast(team_rebounds_home AS INT) AS team_rebounds_home,
  try_cast(pts_off_to_home AS INT) AS pts_off_turnovers_home,
  try_cast(team_id_away AS INT) AS team_id_away,
  team_abbreviation_away,
  team_city_away,
  try_cast(pts_paint_away AS INT) AS pts_paint_away,
  try_cast(pts_2nd_chance_away AS INT) AS pts_2nd_chance_away,
  try_cast(pts_fb_away AS INT) AS pts_fast_break_away,
  try_cast(largest_lead_away AS INT) AS largest_lead_away,
  try_cast(team_turnovers_away AS INT) AS team_turnovers_away,
  try_cast(total_turnovers_away AS INT) AS total_turnovers_away,
  try_cast(team_rebounds_away AS INT) AS team_rebounds_away,
  try_cast(pts_off_to_away AS INT) AS pts_off_turnovers_away,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY _ingested_at DESC) = 1
""",
    ),
    (
        "silver_play_by_play",
        "bronze_play_by_play",
        """
SELECT
  try_cast(game_id AS INT) AS game_id,
  try_cast(eventnum AS INT) AS event_number,
  try_cast(eventmsgtype AS INT) AS event_msg_type,
  try_cast(eventmsgactiontype AS INT) AS event_msg_action_type,
  try_cast(period AS INT) AS period,
  wctimestring AS wc_time,
  pctimestring AS pc_time,
  homedescription AS home_description,
  neutraldescription AS neutral_description,
  visitordescription AS visitor_description,
  score,
  try_cast(scoremargin AS INT) AS score_margin,
  try_cast(person1type AS INT) AS person1_type,
  try_cast(player1_id AS INT) AS player1_id,
  player1_name,
  try_cast(player1_team_id AS INT) AS player1_team_id,
  player1_team_city,
  player1_team_nickname,
  player1_team_abbreviation,
  try_cast(person2type AS INT) AS person2_type,
  try_cast(player2_id AS INT) AS player2_id,
  player2_name,
  try_cast(player2_team_id AS INT) AS player2_team_id,
  player2_team_city,
  player2_team_nickname,
  player2_team_abbreviation,
  try_cast(person3type AS INT) AS person3_type,
  try_cast(player3_id AS INT) AS player3_id,
  player3_name,
  try_cast(player3_team_id AS INT) AS player3_team_id,
  player3_team_city,
  player3_team_nickname,
  player3_team_abbreviation,
  try_cast(video_available_flag AS BOOLEAN) AS video_available_flag,
  _ingested_at
FROM {src}
QUALIFY row_number() OVER (PARTITION BY game_id, eventnum ORDER BY _ingested_at DESC) = 1
""",
    ),
]


def build(catalog: str, schema: str, only: set[str]) -> None:
    """Rebuild every silver table (or just those in `only`) from its bronze source."""
    for silver, bronze, select in TABLES:
        if only and silver not in only:
            continue
        src = f"`{catalog}`.`{schema}`.`{bronze}`"
        target = f"`{catalog}`.`{schema}`.`{silver}`"
        spark.sql(f"CREATE OR REPLACE TABLE {target} AS {select.format(src=src)}")
        print(f"{bronze} -> {silver}: {spark.table(target).count()} rows")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--only", default="", help="comma-separated silver tables to rebuild (default: all)")
    args = p.parse_args()
    only = {t.strip() for t in args.only.split(",") if t.strip()}
    build(args.catalog, args.schema, only)


if __name__ == "__main__":
    main()
