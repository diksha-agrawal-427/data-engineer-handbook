--------------------Fact Data Modelling Lab 1 - Week 2----------------------

/*
 * Things wrong with games_detail table
 * Grain of the table is important for fact table
 */

--1. Identifying the grain of the table. Logging can end up getting double data
select
	game_id, team_id, player_id, count(1)
from game_details 
group by 1,2,3
having count(1)>1
;


--2. Creating filter to get rid of duplicates. 
with deduped as(
	select
	*, row_number() over(partition by game_id, team_id, player_id) as row_num
	from game_details 
	)

select * 
from deduped
where row_num = 1
;


--3. There is no when column in this table so getting it from game
with deduped as(
	select
	g.game_date_est,
	gd.*,
	row_number() over(partition by gd.game_id, team_id, player_id order by g.game_date_est) as row_num
	from game_details gd
		 join games g
		on gd.game_id =g.game_id
		 )

select * 
from deduped
where row_num = 1
;

--4. Getting more details fromn table an see if the player plays better in hometeam or foreignteam
with deduped as(
	select
	g.game_date_est,
	g.season,
	g.home_team_id ,
	gd.*,
	row_number() over(partition by gd.game_id, team_id, player_id order by g.game_date_est) as row_num
	from game_details gd
		 join games g
		on gd.game_id =g.game_id
		 )

select 
		--we don't need game_id because other columns are aggregate
		game_date_est,
		season,
		team_id,
			--creating a new boolean column
		team_id = home_team_id as dim_is_playing_at_home,
		player_id,
		player_name,
		start_position,
		comment,
		min,
		fgm,
		fga,
		fg3m,
		fg3a,
		ftm,
		fta,
		oreb,
		dreb,
		reb,
		ast,
		stl,
		blk,
		"TO" as turnovers,
		pf,
		pts,
		plus_minus
		
from deduped
where row_num = 1
;


--5. Working with COMMENT column. How to parse it
with deduped as(
	select
	g.game_date_est,
	g.season,
	g.home_team_id ,
	gd.*,
	row_number() over(partition by gd.game_id, team_id, player_id order by g.game_date_est) as row_num
	from game_details gd
		 join games g
		on gd.game_id =g.game_id
	where g.game_date_est = '2016-10-04'--temperory to run query faster
		 )

select 
		--we don't need game_id because other columns are aggregate
		game_date_est,
		season,
		team_id,
			--creating a new boolean column
		team_id = home_team_id as dim_is_playing_at_home,
		player_id,
		player_name,
		start_position,
			--we are creating a column which is boolean and we don't want null values so coalesce it to be 'FALSE'
		coalesce(position('DNP' in comment),0) > 0 as dim_did_not_play,
		coalesce(position('DND' in comment),0) > 0 as dim_did_not_dress,
		coalesce(position('NWT' in comment),0) > 0 as dim_not_with_team,
		--comment, you can get rid of this column if you want
			--changing min column to fractional because it is string right now. Good example of how analyst want to use this column
		cast(split_part(min, ':', 1) as real)
			+ cast(split_part(min, ':', 2)as real)/60 
			as minutes,
		fgm,
		fga,
		fg3m,
		fg3a,
		ftm,
		fta,
		oreb,
		dreb,
		reb,
		ast,
		stl,
		blk,
		"TO" as turnovers,
		pf,
		pts,
		plus_minus
		
from deduped
where row_num = 1
;

--6. Creating DDL
create table fct_game_details(
		--do we care about column_name. Do we care tghat itb is EST. No it is a date
	dim_game_date DATE,
	dim_season integer,
	dim_team_id integer,
	dim_player_id integer,
	dim_player_name text,
	dim_start_position text,
	dim_is_playing_at_home boolean,
	dim_did_not_play boolean,
	dim_did_not_dress boolean,
	dim_not_with_team boolean,
	m_minutes real, --decimal will also work
	m_fgm integer,
	m_fga integer,
	m_fg3m integer,
	m_fg3a integer,
	m_ftm integer,
	m_fta integer,
	m_oreb integer,
	m_dreb integer,
	m_reb integer,
	m_ast integer,
	m_stl integer,
	m_blk integer,
	m_turnovers integer,
	m_pf integer,
	m_pts integer,
	m_plus_minus integer,
	primary key (dim_game_date, dim_team_id, dim_player_id)
);


--7. Changing the query column names as ddl table
insert into fct_game_details
with deduped as(
	select
	g.game_date_est,
	g.season,
	g.home_team_id ,
	gd.*,
	row_number() over(partition by gd.game_id, team_id, player_id order by g.game_date_est) as row_num
	from game_details gd
		 join games g
		on gd.game_id =g.game_id
		 )

select 
		--we don't need game_id because other columns are aggregate
		game_date_est as dim_game_date,
		season as dim_season,
		team_id as dim_team_id,
		player_id as dim_player_id,
		player_name as dim_player_name,
		start_position as dim_start_position,
			--creating a new boolean column
		team_id = home_team_id as dim_is_playing_at_home,
			--we are creating a column which is boolean and we don't want null values so coalesce it to be 'FALSE'
		coalesce(position('DNP' in comment),0) > 0 as dim_did_not_play,
		coalesce(position('DND' in comment),0) > 0 as dim_did_not_dress,
		coalesce(position('NWT' in comment),0) > 0 as dim_not_with_team,
		--comment, you can get rid of this column if you want
			--changing min column to fractional because it is string right now. Good example of how analyst want to use this column
		cast(split_part(min, ':', 1) as real)
			+ cast(split_part(min, ':', 2)as real)/60 
			as m_minutes,
		fgm as m_fgm,
		fga as m_fga,
		fg3m as m_fg3m,
		fg3a as m_fg3a,
		ftm as m_ftm,
		fta as m_fta,
		oreb as m_oreb,
		dreb as m_dreb,
		reb as m_reb,
		ast as m_ast,
		stl as m_stl,
		blk as m_blk,
		"TO" as m_turnovers,
		pf as m_pf,
		pts as m_pts,
		plus_minus as m_plus_minus
		
from deduped
where row_num = 1
;

--quering
select * from fct_game_details;


select t.*, gd.* from fct_game_details gd join teams t
on t.team_id = gd.dim_team_id;


--findb a player who was bailed out on most games, in how many games and bailed percentage
select dim_player_name,
	count(1) as num_games,
	count(case when dim_not_with_team then 1 end) as bailed_num,
	cast(count(case when dim_not_with_team then 1 end) as real)/count(1) as bail_pct
from fct_game_details
group by 1
order by 4 desc;