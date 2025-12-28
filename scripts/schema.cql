-- 1. Tạo Keyspace
CREATE KEYSPACE IF NOT EXISTS traffic_keyspace 
WITH REPLICATION = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 };

-- 2. Sử dụng Keyspace
USE traffic_keyspace;

-- 3. Tạo bảng
CREATE TABLE IF NOT EXISTS traffic_data (
    record_id uuid,
    event_time timestamp,
    road_name text,
    latitude double,
    longitude double,
    delay_seconds int,
    length_meters int,
    congestion_level float,
    PRIMARY KEY ((road_name), event_time)
) WITH CLUSTERING ORDER BY (event_time DESC);