import pandas as pd
from src.utils.logger import get_logger


class TaxiDataValidator:
    def __init__(self):
        self.logger, self.log_file = get_logger(self.__class__.__name__)

        self.logger.info("Initializing TaxiDataValidator")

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
        self.warnings = []

    # -------------------------
    # MAIN ENTRY POINT
    # -------------------------
    def validate(self, df: pd.DataFrame) -> pd.DataFrame:
        self.logger.info(f"Starting validation | rows={len(df)} cols={len(df.columns)}")

        self._check_mandatory_columns(df)
        self._validate_datetimes(df)
        self._validate_numeric_fields(df)
        self._validate_categorical_fields(df)
        self._validate_optional_fields(df)

        self._log_warnings()

        self.logger.info("Validation completed successfully")

        return df

    # -------------------------
    # MANDATORY VALIDATION
    # -------------------------
    def _check_mandatory_columns(self, df):
        self.logger.info("Checking mandatory columns")

        missing = [c for c in self.mandatory_cols if c not in df.columns]

        if missing:
            self.logger.error(f"Missing mandatory columns: {missing}")
            raise ValueError(f"Missing mandatory columns: {missing}")

        self.logger.info("Mandatory column check passed")

    # -------------------------
    # DATETIME VALIDATION
    # -------------------------
    def _validate_datetimes(self, df):
        self.logger.info("Validating datetime columns")

        df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
        df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")

        if df["tpep_pickup_datetime"].isnull().any():
            self.logger.error("Invalid pickup datetime detected")
            raise ValueError("Invalid pickup datetime values")

        if df["tpep_dropoff_datetime"].isnull().any():
            self.logger.error("Invalid dropoff datetime detected")
            raise ValueError("Invalid dropoff datetime values")

        if (df["tpep_dropoff_datetime"] < df["tpep_pickup_datetime"]).any():
            self.logger.error("Dropoff earlier than pickup detected")
            raise ValueError("Dropoff earlier than pickup detected")

        self.logger.info("Datetime validation passed")

    # -------------------------
    # NUMERIC VALIDATION
    # -------------------------
    def _validate_numeric_fields(self, df):
        self.logger.info("Validating numeric fields")

        rules = {
            "passenger_count": lambda x: x >= 0,
            "trip_distance": lambda x: x >= 0,
            "fare_amount": lambda x: x >= 0,
            "total_amount": lambda x: x >= 0,
        }

        for col, rule in rules.items():
            if not rule(df[col]).all():
                self.logger.error(f"Invalid values detected in {col}")
                raise ValueError(f"Invalid values in {col}")

        self.logger.info("Numeric validation passed")

    # -------------------------
    # CATEGORICAL VALIDATION
    # -------------------------
    def _validate_categorical_fields(self, df):
        self.logger.info("Validating categorical fields")

        if not df["payment_type"].isin(self.valid_payment_types).all():
            self.logger.error("Invalid payment_type values detected")
            raise ValueError("Invalid payment_type values")

        self.logger.info("Categorical validation passed")

    # -------------------------
    # OPTIONAL VALIDATION
    # -------------------------
    def _validate_optional_fields(self, df):
        self.logger.info("Validating optional fields")

        for col in self.optional_cols:
            if col in df.columns and pd.api.types.is_numeric_dtype(df[col]):
                if (df[col] < 0).any():
                    msg = f"Negative values found in {col}"
                    self.warnings.append(msg)
                    self.logger.warning(msg)

    # -------------------------
    # WARNINGS LOGGING
    # -------------------------
    def _log_warnings(self):
        if self.warnings:
            self.logger.warning("Optional data quality issues detected:")
            for w in self.warnings:
                self.logger.warning(f" - {w}")
        else:
            self.logger.info("No optional data issues found")