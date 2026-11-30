import pandas as pd

REQUIRED_COLUMNS = [
    "artist",
    "album_name",
    "track_name",
    "track_id",
    "duration_ms",
    "explicit",
]

FINAL_COLUMNS = [
    "artist",
    "album_name",
    "track_name",
    "track_id",
    "duration_ms",
    "explicit",
    "album_release_date",
    "track_popularity",
    "album_id",
    "duration_minutes",
    "length_category",
    "album_track_count",
    "album_popularity_rank",
]


def transform(input_path: str = "tracks_raw.csv",
              output_path: str = "tracks_transformed.csv") -> pd.DataFrame:
    """
    Transform raw Spotify track data into the processed CSV schema used by
    Athena, Databricks, and Snowflake.
    """

    df = pd.read_csv(input_path)

    df = df.rename(columns={
        "album": "album_name",
        "track": "track_name",
    })

    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"Input CSV is missing required columns: {missing}")

    for optional in ["album_release_date", "track_popularity", "album_id"]:
        if optional not in df.columns:
            df[optional] = None

    df["duration_ms"] = pd.to_numeric(df["duration_ms"], errors="coerce")
    df = df.dropna(subset=["track_id", "album_name", "duration_ms"])
    df = df.drop_duplicates(subset=["track_id"])

    df["duration_minutes"] = (df["duration_ms"] / 1000 / 60).round(2)

    def categorize_length(minutes):
        if pd.isna(minutes):
            return "Unknown"
        if minutes < 3:
            return "Short (<3 min)"
        if minutes <= 5:
            return "Medium (3-5 min)"
        return "Long (>5 min)"

    df["length_category"] = df["duration_minutes"].apply(categorize_length)

    if df.empty:
        df["album_track_count"] = pd.Series(dtype="int64")
        df["album_popularity_rank"] = pd.Series(dtype="int64")
    else:
        album_track_counts = df.groupby("album_name")["track_id"].nunique()
        df["album_track_count"] = df["album_name"].map(album_track_counts).astype(int)

        album_rank = (
            album_track_counts
            .sort_values(ascending=False)
            .rank(method="dense", ascending=False)
        )
        df["album_popularity_rank"] = df["album_name"].map(album_rank).astype(int)

    df = df[FINAL_COLUMNS]
    df.to_csv(output_path, index=False)
    return df


if __name__ == "__main__":
    transformed_df = transform()
    print("\nTransformed data preview:")
    print(transformed_df.head())
    print("\nSaved to 'tracks_transformed.csv'")
