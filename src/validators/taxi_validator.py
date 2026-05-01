import pandas as pd
from src.utils.logger import get_logger


class TaxiDataValidator:
    def __init__(self):
        self.logger, self.log_file = get_logger(self.__class__.__name__)
        self.warnings = []

        self.mandatory_cols = [
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "passenger_count",
            "trip_distance",
            "PULocationID",
            "DOLocationID",
            "payment_type",
            "fare_amount",
            "total_amount"
        ]

        self.optional_cols = [
            "tip_amount",
            "tolls_amount",
            "extra",
            "airport_fee",
            "congestion_surcharge",
            "cbd_congestion_fee",
            "store_and_fwd_flag",
            "RatecodeID"
        ]

        self.valid_payment_types = {1, 2, 3, 4, 5, 6}

    # -------------------------
    # MAIN ENTRY POINT
    # -------------------------
    def validate(self, df: pd.DataFrame) -> pd.DataFrame:
        self.logger.info(f"Starting validation | rows={len(df)} cols={len(df.columns)} | Version 1.4  ")

        self._check_mandatory_columns(df)
        df = self._validate_datetimes(df)
        df = self._validate_numeric_fields(df)
        df = self._validate_categorical_fields(df)
        df = self._validate_optional_fields(df)

        self._log_summary()

        self.logger.info("Validation completed successfully")
        return df

    # -------------------------
    # MANDATORY VALIDATION
    # -------------------------
    def _check_mandatory_columns(self, df):
        missing = [c for c in self.mandatory_cols if c not in df.columns]

        if missing:
            msg = f"Missing mandatory columns: {missing}"
            self.logger.error(msg)
            raise ValueError(msg)

        self.logger.info("Mandatory column check passed")

    # -------------------------
    # DATETIME VALIDATION
    # -------------------------
    def _validate_datetimes(self, df):
        self.logger.info("Validating datetime columns")

        df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
        df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")

        # Drop invalid datetime rows
        invalid = df["tpep_pickup_datetime"].isna() | df["tpep_dropoff_datetime"].isna()
        if invalid.any():
            count = invalid.sum()
            msg = f"Dropping {count} rows with invalid datetime values"
            self.logger.warning(msg)
            self.warnings.append(msg)
            df = df[~invalid].copy()

        # Drop rows where dropoff < pickup
        bad_order = df["tpep_dropoff_datetime"] < df["tpep_pickup_datetime"]
        if bad_order.any():
            count = bad_order.sum()
            msg = f"Dropping {count} rows where dropoff < pickup"
            self.logger.warning(msg)
            self.warnings.append(msg)
            df = df[~bad_order].copy()

        self.logger.info("Datetime validation passed")
        return df

    # -------------------------
    # NUMERIC VALIDATION
    # -------------------------
    def _validate_numeric_fields(self, df):
      self.logger.info("Validating numeric fields")

      # Coerce to numeric
      numeric_cols = ["passenger_count", "trip_distance", "fare_amount", "total_amount"]
      for col in numeric_cols:
          df[col] = pd.to_numeric(df[col], errors="coerce")

      # passenger_count: allow 0–6
      bad = df["passenger_count"].isna() | (df["passenger_count"] < 0) | (df["passenger_count"] > 6)
      if bad.any():
          count = bad.sum()
          msg = f"Dropping {count} rows with invalid passenger_count (NaN or outside 0–6)"
          self.logger.warning(msg)
          self.warnings.append(msg)
          df = df.loc[~bad].copy()

      # trip_distance: 0–200 miles
      bad = df["trip_distance"].isna() | (df["trip_distance"] < 0) | (df["trip_distance"] > 200)
      if bad.any():
          count = bad.sum()
          msg = f"Dropping {count} rows with invalid trip_distance (NaN, <0, or >200)"
          self.logger.warning(msg)
          self.warnings.append(msg)
          df = df.loc[~bad].copy()

      # fare_amount: allow small negatives, cap extreme values
      bad = df["fare_amount"].isna() | (df["fare_amount"] < -10) | (df["fare_amount"] > 1000)
      if bad.any():
          count = bad.sum()
          msg = f"Dropping {count} rows with invalid fare_amount (NaN, < -10, or >1000)"
          self.logger.warning(msg)
          self.warnings.append(msg)
          df = df.loc[~bad].copy()

      # total_amount: same logic
      bad = df["total_amount"].isna() | (df["total_amount"] < -10) | (df["total_amount"] > 1000)
      if bad.any():
          count = bad.sum()
          msg = f"Dropping {count} rows with invalid total_amount (NaN, < -10, or >1000)"
          self.logger.warning(msg)
          self.warnings.append(msg)
          df = df.loc[~bad].copy()

      self.logger.info("Numeric validation passed")
      return df



    # -------------------------
    # CATEGORICAL VALIDATION
    # -------------------------
    def _validate_categorical_fields(self, df):
        self.logger.info("Validating categorical fields")

        bad = ~df["payment_type"].isin(self.valid_payment_types)
        if bad.any():
            count = bad.sum()
            msg = f"Dropping {count} rows with invalid payment_type values"
            self.logger.warning(msg)
            self.warnings.append(msg)
            df = df[~bad].copy()

        self.logger.info("Categorical validation passed")
        return df

    # -------------------------
    # OPTIONAL VALIDATION
    # -------------------------
    def _validate_optional_fields(self, df):
        self.logger.info("Validating optional fields")

        for col in self.optional_cols:
            if col in df.columns and pd.api.types.is_numeric_dtype(df[col]):
                bad = df[col] < 0
                if bad.any():
                    count = bad.sum()
                    msg = f"Negative values found in {col}: {count} rows"
                    self.logger.warning(msg)
                    self.warnings.append(msg)

        return df

    # -------------------------
    # SUMMARY
    # -------------------------
    def _log_summary(self):
        if not self.warnings:
            self.logger.info("No data quality warnings")
            return

        self.logger.warning("Data quality summary:")
        for w in self.warnings:
            self.logger.warning(f" - {w}")
