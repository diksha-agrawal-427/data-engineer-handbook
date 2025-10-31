import os
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.table.expressions import lit, col
from pyflink.table.window import Session



    # Creates a Postgres JDBC sink table to store sessionized event data, with session start/end, ip, host, and event count per session.
def create_sessionized_events_sink_postgres(t_env):

    table_name = "session_table"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            session_start TIMESTAMP(3),
            session_end TIMESTAMP(3),
            ip VARCHAR,
            host VARCHAR,
            event_count BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{os.environ.get("POSTGRES_URL")}',
            'table-name' = '{table_name}',
            'username' = '{os.environ.get("POSTGRES_USER", "postgres")}',
            'password' = '{os.environ.get("POSTGRES_PASSWORD", "postgres")}',
            'driver' = 'org.postgresql.Driver'
        )
    """
    t_env.execute_sql(sink_ddl)
    return table_name


#  Defines the source Kafka table 'process_events_kafka' with proper event time attributes and watermarking for Flink streaming. This is being referenced from start_job.py 
def create_processed_events_source_kafka(t_env):

    kafka_key = os.environ.get("KAFKA_WEB_TRAFFIC_KEY", "")
    kafka_secret = os.environ.get("KAFKA_WEB_TRAFFIC_SECRET", "")
    table_name = "process_events_kafka"
    pattern = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"
    source_ddl = f"""
    CREATE TABLE {table_name} (
        ip VARCHAR,
        event_time VARCHAR,
        referrer VARCHAR,
        host VARCHAR,
        url VARCHAR,
        geodata VARCHAR,
        event_timestamp AS TO_TIMESTAMP(event_time, '{pattern}'),
        WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '15' SECOND
    ) WITH (
        'connector' = 'kafka',
        'properties.bootstrap.servers' = '{os.environ.get('KAFKA_URL')}',
        'topic' = '{os.environ.get('KAFKA_TOPIC')}',
        'properties.group.id' = '{os.environ.get('KAFKA_GROUP')}',
        'properties.security.protocol' = 'SASL_SSL',
        'properties.sasl.mechanism' = 'PLAIN',
        'properties.sasl.jaas.config' = 'org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_key}" password="{kafka_secret}";',
        'scan.startup.mode' = 'latest-offset',
        'properties.auto.offset.reset' = 'latest',
        'format' = 'json'
    )
    """
    t_env.execute_sql(source_ddl)
    return table_name

def log_aggregation():
    # Set up Flink streaming environment with checkpointing and parallelism
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)  # 10 sec checkpoint interval
    env.set_parallelism(3)

    # Set up Flink Table environment for streaming mode
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    try:
        # Create source and sink tables
        source_table = create_processed_events_source_kafka(t_env)
        sink_table = create_sessionized_events_sink_postgres(t_env)

        # Sessionize by ip, host with 5-minute dynamic session windows
        sessionize_sql = f"""
        INSERT INTO {sink_table} 
            SELECT
                SESSION_START(event_timestamp, INTERVAL '5' MINUTE) AS session_start,
                SESSION_END(event_timestamp, INTERVAL '5' MINUTE) AS session_end,
                ip,
                host,
                COUNT(*) AS event_count
            FROM {source_table}
            GROUP BY
                ip, host, SESSION(event_timestamp, INTERVAL '5' MINUTE)
        """

        t_env.execute_sql(sessionize_sql).wait()

        # Calculate average web events per session for Tech Creator hosts
        avg_tech_creator_sql = f"""
        SELECT
            host,
            AVG(event_count) AS avg_session_events
        FROM {sink_table}
        WHERE host LIKE '%techcreator%'
        GROUP BY host
        """

        avg_result = t_env.sql_query(avg_tech_creator_sql).to_pandas()
        print("Average number of web events per session for Tech Creator hosts:")
        print(avg_result)

        # Compare average session events across specified hosts
        comparison_sql = f"""
        SELECT
            host,
            AVG(event_count) AS avg_session_events
        FROM {sink_table}
        WHERE host IN (
            'zachwilson.techcreator.io',
            'zachwilson.tech',
            'lulu.techcreator.io'
        )
        GROUP BY host
        """

        comparison_result = t_env.sql_query(comparison_sql).to_pandas()
        print("Comparison of average session events by host:")
        print(comparison_result)

    except Exception as e:
        print(f"Aggregation job failed: {e}")

if __name__ == "__main__":
    log_aggregation()
