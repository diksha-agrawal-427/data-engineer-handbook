-----Implementing SCD type 2---------

--1. Dropping the players table and adding more columns
--drop table players;

/*
create table players (
	player_name text,
	height text,
	college text,
	country text,
	draft_year text,
	draft_round text,
	draft_number text,
	season_stats season_stats[],
	scoring_class scoring_class,
	years_since_last_season integer,
	current_season integer,
	is_active boolean,
	primary key(player_name, current_season)
	);
*/

--2. Inserting the records with new CTE
INSERT INTO players
WITH years AS (
    SELECT *
    FROM GENERATE_SERIES(1996, 2022) AS season
), p AS (
    SELECT
        player_name,
        MIN(season) AS first_season
    FROM player_seasons
    GROUP BY player_name
), players_and_seasons AS (
    SELECT *
    FROM p
    JOIN years y
        ON p.first_season <= y.season
), windowed AS (
    SELECT
        pas.player_name,
        pas.season,
        ARRAY_REMOVE(
            ARRAY_AGG(
                CASE
                    WHEN ps.season IS NOT NULL
                        THEN ROW(
                            ps.season,
                            ps.gp,
                            ps.pts,
                            ps.reb,
                            ps.ast
                        )::season_stats
                END)
            OVER (PARTITION BY pas.player_name ORDER BY COALESCE(pas.season, ps.season)),
            NULL
        ) AS seasons
    FROM players_and_seasons pas
    LEFT JOIN player_seasons ps
        ON pas.player_name = ps.player_name
        AND pas.season = ps.season
    ORDER BY pas.player_name, pas.season
), static AS (
    SELECT
        player_name,
        MAX(height) AS height,
        MAX(college) AS college,
        MAX(country) AS country,
        MAX(draft_year) AS draft_year,
        MAX(draft_round) AS draft_round,
        MAX(draft_number) AS draft_number
    FROM player_seasons
    GROUP BY player_name
)
SELECT
    w.player_name,
    s.height,
    s.college,
    s.country,
    s.draft_year,
    s.draft_round,
    s.draft_number,
    seasons AS season_stats,
    CASE
        WHEN (seasons[CARDINALITY(seasons)]::season_stats).pts > 20 THEN 'star'
        WHEN (seasons[CARDINALITY(seasons)]::season_stats).pts > 15 THEN 'good'
        WHEN (seasons[CARDINALITY(seasons)]::season_stats).pts > 10 THEN 'average'
        ELSE 'bad'
    END::scoring_class AS scoring_class,
    w.season - (seasons[CARDINALITY(seasons)]::season_stats).season as years_since_last_active,
    w.season,
    (seasons[CARDINALITY(seasons)]::season_stats).season = season AS is_active
FROM windowed w
JOIN static s
    ON w.player_name = s.player_name;


--3. Creating scd table: Tracking multiple rows at once
drop table players_scd;

create table players_scd(
	player_name text,
	scoring_class scoring_class,
	is_active boolean,
	start_season integer,
	end_season integer,
	current_season integer, --in real world, this could be date partition of the table
	primary key (player_name, start_season)
);


--4. Creating a streak of active players
select player_name,
		current_season,
		scoring_class,
		is_active,
		lag(scoring_class,1) over (partition by player_name order by current_season)as previous_scoring_class,
		lag(is_active,1) over (partition by player_name order by current_season) as previous_is_active
from players


--5. Creating a CTE which is an indicator for change in scoring_class and is_active
with with_previous as (

select player_name,
		current_season,
		scoring_class,
		is_active,
		lag(scoring_class,1) over (partition by player_name order by current_season)as previous_scoring_class,
		lag(is_active,1) over (partition by player_name order by current_season) as previous_is_active
from players
)

select *, 
	case when scoring_class <> previous_scoring_class then 1 else 0 end as scoring_class_change_indicator,
	case when is_active <> previous_is_active then 1 else 0 end as is_active_change_indicator	
from with_previous;


--6. Now we want to merge both the indicators into one. So we use the above CTE and modify
with with_previous as (

select player_name,
		current_season,
		scoring_class,
		is_active,
		lag(scoring_class,1) over (partition by player_name order by current_season)as previous_scoring_class,
		lag(is_active,1) over (partition by player_name order by current_season) as previous_is_active
from players
),

with_indicators as(
select *, 
	case 
			when scoring_class <> previous_scoring_class then 1 
			when is_active <> previous_is_active then 1 
			else 0 
	end as change_indicator	--either of then is true, indicator will be true Merging both the indicators
from with_previous
)

select *,
		--you are getting the sum of chnages for a player
		SUM(change_indicator) 	
			over (partition by player_name order by current_season) as streak_identifier
from with_indicators;


--7. Now we can aggregate on streak_identifier by adding with clause, take min and max of season and basically collapse all these rows
with with_previous as (

select player_name,
		current_season,
		scoring_class,
		is_active,
		lag(scoring_class,1) over (partition by player_name order by current_season)as previous_scoring_class,
		lag(is_active,1) over (partition by player_name order by current_season) as previous_is_active
from players
),

with_indicators as(
select *, 
	case 
			when scoring_class <> previous_scoring_class then 1 
			when is_active <> previous_is_active then 1 
			else 0 
	end as change_indicator	--either of then is true, indicator will be true
from with_previous
),

with_streaks as(
select *,
		--you are getting the sum of changes for a player
		SUM(change_indicator) 	
			over (partition by player_name order by current_season) as streak_identifier
from with_indicators
)

select player_name,
		is_active,
		scoring_class,
		streak_identifier,
		min(current_season) as start_season, --the min and max will collapse the aggregated change indicator
		max(current_season) as end_season
from with_streaks
group by player_name,
		streak_identifier,
		is_active,
		scoring_class
order by player_name, streak_identifier --eplains history of people. remove this and you get one row per player
;


--8. Adding current_season parameter to insert the values in table. Considering this was scheduled in Airflow through a parameter

insert into players_scd
with with_previous as (

select player_name,
		current_season,
		scoring_class,
		is_active,
		lag(scoring_class,1) over (partition by player_name order by current_season)as previous_scoring_class,
		lag(is_active,1) over (partition by player_name order by current_season) as previous_is_active
from players
where current_season <= 2021 --parameter would be here
),

with_indicators as(
select *, 
	case 
			when scoring_class <> previous_scoring_class then 1 
			when is_active <> previous_is_active then 1 
			else 0 
	end as change_indicator	--either of then is true, indicator will be true
from with_previous
),

with_streaks as(
select *,
		--you are getting the sum of changes for a player
		SUM(change_indicator) 	
			over (partition by player_name order by current_season) as streak_identifier
from with_indicators
)

select player_name,
		scoring_class,
		is_active,
		min(current_season) as start_season,
		max(current_season) as end_season,
		2021 as current_season --parameter would be here
from with_streaks
group by player_name,
		is_active,
		streak_identifier,
		scoring_class
order by player_name, streak_identifier
;

--9. queries on players_scd table
select * from players_scd;

--10. Drawbacks of this queries
/*
 * Windows function will slice a lot of data
 * Don't have to think about incremental and scan history everytime you run it
 * Prone to skew, out of memory exceptions
 * This query will be slow for large scale data
 */





