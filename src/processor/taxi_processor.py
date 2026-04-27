import pandas as pd
import numpy as np
from src.utils.logger import get_logger


class TaxiDataProcessor:
    """
    Transforms validated NYC Yellow Taxi data into analytics-ready dataset.
    """

    def __init__(self):
        self.logger, self.log_file = get_logger(self.__class__.__name__)
        self.logger.info("TaxiDataProcessor initialized")

    # -------------------------
    # MAIN PIPELINE
    # -------------------------
    def process(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()

        self.logger.info(f"Starting processing | rows={len(df)} cols={len(df.columns)}")

        try:
            df = self._drop_columns(df)
            df = self._add_time_features(df)
            df = self._add_trip_features(df)
            df = self._add_revenue_features(df)
            df = self._add_categories(df)

            self.logger.info(
                f"Processing completed | final_shape={df.shape}"
            )

            return df

        except Exception as e:
            self.logger.exception("Processing failed")
            raise

    # -------------------------
    # COLUMN CLEANING
    # -------------------------
    def _drop_columns(self, df):
        cols_to_drop = ["VendorID", "store_and_fwd_flag", "RatecodeID"]

        self.logger.info(f"Dropping columns: {cols_to_drop}")

        df = df.drop(columns=cols_to_drop, errors="ignore")

        self.logger.info(f"Columns after drop: {len(df.columns)}")

        return df

    # -------------------------
    # TIME FEATURES
    # -------------------------
    def _add_time_features(self, df):
        self.logger.info("Adding time-based features")

        df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
        df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])

        df["trip_duration_minutes"] = (
            (df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"])
            .dt.total_seconds() / 60
        )

        df["pickup_year"] = df["tpep_pickup_datetime"].dt.year
        df["pickup_month"] = df["tpep_pickup_datetime"].dt.month

        df["trip_time_of_day"] = df["tpep_pickup_datetime"].dt.hour.apply(
            self._time_of_day
        )

        self.logger.info("Time features added successfully")

        return df

    # -------------------------
    # TRIP FEATURES
    # -------------------------
    def _add_trip_features(self, df):
        self.logger.info("Calculating trip features (speed, duration stats)")

        df["average_speed_mph"] = np.where(
            df["trip_duration_minutes"] > 0,
            df["trip_distance"] / (df["trip_duration_minutes"] / 60),
            0
        )

        # Optional sanity log
        self.logger.info(
            f"Speed stats | min={df['average_speed_mph'].min()} max={df['average_speed_mph'].max()}"
        )

        return df

    # -------------------------
    # REVENUE FEATURES
    # -------------------------
    def _add_revenue_features(self, df):
        self.logger.info("Calculating revenue features")

        df["revenue_per_mile"] = np.where(
            df["trip_distance"] > 0,
            df["total_amount"] / df["trip_distance"],
            0
        )

        self.logger.info(
            f"Revenue per mile stats | min={df['revenue_per_mile'].min()} max={df['revenue_per_mile'].max()}"
        )

        return df

    # -------------------------
    # CATEGORIZATION FEATURES
    # -------------------------
    def _add_categories(self, df):
        self.logger.info("Adding categorical features (distance, fare)")

        df["trip_distance_category"] = df["trip_distance"].apply(self._distance_category)
        df["fare_category"] = df["fare_amount"].apply(self._fare_category)

        self.logger.info("Categorical features added successfully")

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