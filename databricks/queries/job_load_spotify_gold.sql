USE CATALOG spotify_lake;
USE SCHEMA gold;

CREATE TABLE IF NOT EXISTS spotify_tracks_gold AS
SELECT
    artist,
    album_name,
    album_id,
    track_name,
    track_id,
    duration_ms,
    duration_minutes,
    explicit,
    album_release_date,
    track_popularity,
    length_category,
    album_track_count,
    album_popularity_rank
FROM spotify_lake.silver.spotify_tracks_silver
WHERE track_id IS NOT NULL;
