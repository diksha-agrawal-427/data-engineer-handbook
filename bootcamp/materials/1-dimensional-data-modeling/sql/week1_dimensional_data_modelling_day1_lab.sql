--1. Creating STRUCT array
/*create type season_stats as (
	season integer,
	gp integer,
	pts real,
	reb real,
	ast real
	); 
*/



--2. Creating PLAYERS table using above array and CURRENT_SEASON
/*create table players (
	player_name text,
	height text,
	college text,
	country text,
	draft_year text,
	draft_round text,
	draft_number text,
	season_stats season_stats[],
	current_season integer,
	primary key(player_name, current_season)
	);
*/


--3. Creating yesterday and today for cummulative table: 
--FULL OUTER JOIN and COALASCE. 
--Turn into pipeline.
--Identify GAPS in the seasons like micheal jordan
--keep historical data if the player is retired
insert into players 
with yesterday as(
	select * from players 
	where current_season = 2000
	),
	
	today as (
	select * from player_seasons
	where season = 2001
	)
	
select 
	coalesce(t.player_name, y.player_name) as player_name,
	coalesce(t.height, y.height) as height,
	coalesce(t.college, y.college) as college,
	coalesce(t.country, y.country) as country,
	coalesce(t.draft_year, y.draft_year) as draft_year,
	coalesce(t.draft_round, y.draft_round) as draft_round,
	coalesce(t.draft_number, y.draft_number) as draft_number,
	case when y.season_stats is null
		then array[row(
					t.season,
					t.gp,
					t.pts,
					t.reb,
					t.ast
					)::season_stats]
	when t.season is not null 
		then y.season_stats || array[row(
					t.season,
					t.gp,
					t.pts,
					t.reb,
					t.ast
					)::season_stats]
	else y.season_stats
	end as season_stats,
	coalesce(t.season, y.current_season + 1) as current_season
from today t full outer join yesterday y 
on t.player_name = y.player_name
;


--4. Flatten out the the array and have 3 records for below example
select player_name,
		unnest(season_stats) as season_stats
from players 
where current_season=2001 
and player_name = 'Michael Jordan'
;


--5.Going back to having columns from the array and have 3 records
with unnested as (
select player_name,
		unnest(season_stats) as season_stats
from players 
where current_season=2001 
and player_name = 'Michael Jordan'
)

select player_name, (season_stats::season_stats).*
from unnested


--6. adding two more columns in players table by dropping it, creating scoring_class type

--drop table players;
--create type scoring_class as  enum ('star', 'good', 'average', 'bad');

/*create table players (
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
	primary key(player_name, current_season)
	);
*/

insert into players 
with yesterday as(
	select * from players 
	where current_season = 2000
	),
	
	today as (
	select * from player_seasons
	where season = 2001
	)
	
select 
	coalesce(t.player_name, y.player_name) as player_name,
	coalesce(t.height, y.height) as height,
	coalesce(t.college, y.college) as college,
	coalesce(t.country, y.country) as country,
	coalesce(t.draft_year, y.draft_year) as draft_year,
	coalesce(t.draft_round, y.draft_round) as draft_round,
	coalesce(t.draft_number, y.draft_number) as draft_number,
	case when y.season_stats is null
		then array[row(
					t.season,
					t.gp,
					t.pts,
					t.reb,
					t.ast
					)::season_stats]
	when t.season is not null 
		then y.season_stats || array[row(
					t.season,
					t.gp,
					t.pts,
					t.reb,
					t.ast
					)::season_stats]
		else y.season_stats
	end as season_stats,
	
	case when t.season is not null then 
			case when t.pts > 20 then 'star'
				when t.pts > 15 then 'good'
				when t.pts > 10 then 'average'
				else 'bad'
			end::scoring_class ---casting as scoring_class
		else y.scoring_class --if retire, scoring_class will be pulled from most recent season
	end as scoring_class,
	
	case when t.season is not null then 0
		else y.years_since_last_season + 1
	end as years_since_last_season,	
	
	coalesce(t.season, y.current_season + 1) as current_season
from today t full outer join yesterday y 
	on t.player_name = y.player_name
;


--7. Queries on new players table
select * from players where current_season = 2001;


select * from players 
where current_season = 2001
and player_name = 'Michael Jordan';

select * from players where current_season = 2000
and player_name = 'Michael Jordan';

--8. Which player had the biggest improvement from their first season to last season
select  
	player_name,
	(season_stats[cardinality(season_stats)]).pts /
		case when (season_stats[1]::season_stats).pts=0 then 1
				else (season_stats[1]::season_stats).pts 
		end ---added case when to avoind divide by 0 error
from players where current_season = 2001 and scoring_class='star'
;

