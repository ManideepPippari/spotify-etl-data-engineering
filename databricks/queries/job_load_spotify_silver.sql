USE CATALOG spotify_lake;
USE SCHEMA silver;

CREATE TABLE IF NOT EXISTS spotify_tracks_silver AS
SELECT
    artist,
    album_name,
    album_id,
    track_name,
    track_id,
    duration_ms,
    CAST(duration_ms AS DOUBLE) / 60000 AS duration_minutes,
    explicit,
    album_release_date,
    track_popularity,
    length_category,
    album_track_count,
    album_popularity_rank
FROM spotify_lake.bronze.spotify_tracks_bronze
WHERE track_id IS NOT NULL;
