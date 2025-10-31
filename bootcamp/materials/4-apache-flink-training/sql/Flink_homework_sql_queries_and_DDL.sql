
--Flink Homework DDL and SQL queries


-- 1. DDL for session_table which will be used in the aggregation job 
CREATE TABLE session_table (
            session_start TIMESTAMP(3),
            session_end TIMESTAMP(3),
            ip VARCHAR,
            host VARCHAR,
            event_count BIGINT )
 
            
 -- 2. Answering below SQL queries
  -- What is the average number of web events of a session from a user on Tech Creator?

		SELECT
            host,
            AVG(event_count) AS avg_session_events
        FROM session_table
        WHERE host LIKE '%techcreator%'
        GROUP BY host;
  



  --Compare results between different hosts (zachwilson.techcreator.io, zachwilson.tech, lulu.techcreator.io)

		SELECT
            host,
            AVG(event_count) AS avg_session_events
        FROM session_table
        WHERE host IN (
            'zachwilson.techcreator.io',
            'zachwilson.tech',
            'lulu.techcreator.io'
        	)
        GROUP BY host;