---------Implementing Graph data modelling---------------

/*
 * Which NBA players play with each others in games
 * Which NBA players are part of which team at which time
 * 
*/

--1. Create vertex-type and vertex table
create type vertex_type as enum('player', 'team', 'game');


create table vertices(
	identifier text,
	type vertex_type,
	properties json, --using json becasue postgres doesn't have map type
	primary key (identifier, type)
);


--2. Create edge-type and edge table
drop type edge_type cascade;
create type edge_type as 
		enum('plays_against', 'shares_team', 'plays_in', 'plays_on');


create table edges(
	subject_identifier text,
	subject_type vertex_type,
	object_identifier text,
	object_type vertex_type,
	edge_type edge_type,
	properties json, --using json becasue postgres doesn't have map type
	primary key (subject_identifier,
				subject_type,
				object_identifier,
				object_type,
				edge_type)
);


--3. Choose Game from vertex_type and, Create GAME vertices and inserting into VERTICES table
insert into vertices 
select  
		game_id as identifier,
		'game':: vertex_type as type,
		json_build_object(
			'pts_home', pts_home,
			'pts_away', pts_away,
			'winning_team', case when home_team_wins =1 then home_team_id else visitor_team_id end 
			) as properties
from games;


--4. Choose Player from vertex_type and, Create Player vertices and inserting into VERTICES table
insert into vertices 
with players_agg as(
	select 
		player_id as identifier,
		max(player_name) as player_name,
		count(1) as number_of_games,
		sum(pts) as total_points,
		array_agg(distinct team_id) as teams
	from game_details 
	group by player_id
)
--now building the vertices
select identifier,
		'player'::vertex_type as type,
		json_build_object('player_name', player_name,
							'number_of_games', number_of_games,
							'total_points', total_points,
							'teams', teams) as properties
from players_agg 
;

--5. Choose TEAMS from vertex_type and ,Create TEAMS vertices and inserting into VERTICES table
insert into vertices 

    --using with clause to remove the duplicates from teams
with teams_deduped as(
	select *, row_number() over(partition by team_id) as row_num
	from teams
)

select 
	team_id as identifier,
	'team':: vertex_type as type,
	json_build_object(
					'abbreviation', abbreviation ,
					'nickname', nickname,
					'city', city,
					'arena', arena,
					'year_founded', yearfounded)
from teams_deduped
where row_num=1;


--6. Quering
select type, count(1) 
from vertices
group by 1;


--7. Choose one edge and insert into EDGES table

--> A. 'play_ins' edge
insert into edges

    --using with clause for duplicates
with deduped as(
select *, row_number() over(partition by player_id, game_id) as row_num
from game_details)

select 
	player_id as subject_identifier,
	'player'::vertex_type as subject_type,
	game_id as object_identifier,
	'game'::vertex_type as object_type,
	'plays_in'::edge_type as edge_type,
	json_build_object(
				'start_position', start_position,
				'pts', pts,
				'team-id', team_id,
				'team_abbreviation', team_abbreviation
				) as properties	
from deduped
where row_num = 1
;


--quering only by joining gives 9 rows for each becasue it is taking properties as 'string'. We need to cast them as integer
select 
	v.properties->>'player_name',
	max(e.properties->>'pts')	
from vertices v join edges e 
	on e.subject_identifier = v.identifier
	and e.subject_type = v.type
group by 1
order by 2 desc
;


--B. 'player_against' edge. This will have two edges because of self join
insert into edges
with 
	deduped as(
		select *, row_number() over(partition by player_id, game_id) as row_num
		from game_details),
	
	--created filtered CTE to have deduped data
	filtered as(
		select * from deduped
		where row_num=1),
	
	--created edge per game
	aggregated as(
		select 
				f1.player_id as subject_player_id,
				f2.player_id as object_palyer_id,
				 --created two edges
				case when f1.team_abbreviation = f2.team_abbreviation
						then 'shares_team'::edge_type
					else 'plays_against'::edge_type
				end as edge_type, 
				 --someone could have same IDs but changed name at some point in time. So we pick only one name. This was done to remove duplicate key error 
				max(f1.player_name) as subject_player_name,
				max(f2.player_name) as object_player_name,
				 --below part is to have aggregated edges and NOT edge per game 
				count(1) as num_games,
				sum(f1.pts) as subject_points,
				sum(f2.pts) as object_points
			from filtered f1 
				join filtered f2
				on f1.game_id = f2.game_id
				and f1.player_name <> f2.player_name
				--below where clause is to eliminated double edges results like: A<->B and B<->A. It is duplicate technically
			where f1.player_id > f2.player_id
			group by 
				f1.player_id,
				f2.player_id,
				case when f1.team_abbreviation = f2.team_abbreviation
						then 'shares_team'::edge_type
					else 'plays_against'::edge_type
				end
		)
		
select 
	subject_player_id as subject_identifier,
	'player'::vertex_type as subject_type,
	object_palyer_id as object_identifier,
	'player'::vertex_type as object_type,
	edge_type as edge_type,
	json_build_object(
				'num_games', num_games,
				'subject_points', subject_points,
				'object_points', object_points
			) as properties
from aggregated
;


--Quering
select 
		v.properties->>'player_name',
		e.object_identifier,
		cast(v.properties->>'number_of_games' as real)/
		case when cast(v.properties->>'total_points' as real)=0 then 1
		else cast(v.properties->>'total_points' as real)
		end, --added case when to avoid divide by 0 error
		e.properties->>'subject_points',
		e.properties->>'num_games'
from vertices v join edges e
	on v.identifier = e.subject_identifier
	and v.type = e.subject_type
where e.object_type = 'player'::vertex_type
;