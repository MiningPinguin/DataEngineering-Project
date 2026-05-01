import logging
import pandas as pd
import numpy as np

log = logging.getLogger("airflow.task")


class TaxiDataProcessor:
    """
    Transforms validated NYC Yellow Taxi data into analytics-ready dataset.
    """

    def __init__(self):
        log.info("[PROCESSOR] TaxiDataProcessor initialized")

    # -------------------------
    # MAIN PIPELINE
    # -------------------------
    def process(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()

        log.info(f"[PROCESSOR] Starting processing | rows={len(df)} cols={len(df.columns)}")

        try:
            df = self._drop_columns(df)
            df = self._add_time_features(df)
            df = self._add_trip_features(df)
            df = self._add_revenue_features(df)
            df = self._add_categories(df)

            log.info(f"[PROCESSOR] Processing completed | final_shape={df.shape}")
            return df

        except Exception as e:
            log.exception("[PROCESSOR] Processing failed")
            raise

    # -------------------------
    # COLUMN CLEANING
    # -------------------------
    def _drop_columns(self, df):
        cols_to_drop = ["VendorID", "store_and_fwd_flag", "RatecodeID"]
        log.info(f"[PROCESSOR] Dropping columns: {cols_to_drop}")
        df = df.drop(columns=cols_to_drop, errors="ignore")
        log.info(f"[PROCESSOR] Columns after drop: {len(df.columns)}")
        return df

    # -------------------------
    # TIME FEATURES
    # -------------------------
    def _add_time_features(self, df):
        log.info("[PROCESSOR] Adding time-based features")

        df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
        df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])

        df["trip_duration_minutes"] = (
            (df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"])
            .dt.total_seconds() / 60
        )

        df["pickup_year"] = df["tpep_pickup_datetime"].dt.year
        df["pickup_month"] = df["tpep_pickup_datetime"].dt.month
        df["trip_time_of_day"] = df["tpep_pickup_datetime"].dt.hour.apply(self._time_of_day)

        log.info("[PROCESSOR] Time features added successfully")
        return df

    # -------------------------
    # TRIP FEATURES
    # -------------------------
    def _add_trip_features(self, df):
        log.info("[PROCESSOR] Calculating trip features (speed, duration stats)")

        df["average_speed_mph"] = np.where(
            df["trip_duration_minutes"] > 0,
            df["trip_distance"] / (df["trip_duration_minutes"] / 60),
            0
        )

        log.info(
            f"[PROCESSOR] Speed stats | min={df['average_speed_mph'].min():.2f} max={df['average_speed_mph'].max():.2f}"
        )
        return df

    # -------------------------
    # REVENUE FEATURES
    # -------------------------
    def _add_revenue_features(self, df):
        log.info("[PROCESSOR] Calculating revenue features")

        df["revenue_per_mile"] = np.where(
            df["trip_distance"] > 0,
            df["total_amount"] / df["trip_distance"],
            0
        )

        log.info(
            f"[PROCESSOR] Revenue per mile stats | min={df['revenue_per_mile'].min():.2f} max={df['revenue_per_mile'].max():.2f}"
        )
        return df

    # -------------------------
    # CATEGORIZATION FEATURES
    # -------------------------
    def _add_categories(self, df):
        log.info("[PROCESSOR] Adding categorical features (distance, fare)")

        df["trip_distance_category"] = df["trip_distance"].apply(self._distance_category)
        df["fare_category"] = df["fare_amount"].apply(self._fare_category)

        log.info("[PROCESSOR] Categorical features added successfully")
        return df

    # -------------------------
    # HELPERS
    # -------------------------
    def _distance_category(self, d):
        if d < 2:
            return "Short"
        elif d <= 10:
            return "Medium"
        return "Long"

    def _fare_category(self, f):
        if f < 20:
            return "Low"
        elif f <= 50:
            return "Medium"
        return "High"

    def _time_of_day(self, hour):
        if 0 <= hour < 6:
            return "Night"
        elif 6 <= hour < 12:
            return "Morning"
        elif 12 <= hour < 18:
            return "Afternoon"
        return "Evening"
