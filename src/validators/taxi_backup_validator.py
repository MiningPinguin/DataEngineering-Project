import logging
import pandas as pd

log = logging.getLogger("airflow.task")


class TaxiDataBackupValidator:
    """
    Lightweight validator after transformations.
    Ensures processing did not corrupt data.
    """

    def validate(self, df: pd.DataFrame):
        log.info("[BACKUP VALIDATOR] Starting post-processing validation")

        if "trip_duration_minutes" in df.columns:
            if (df["trip_duration_minutes"] < 0).any():
                msg = "[BACKUP VALIDATOR] Negative trip duration detected"
                log.error(msg)
                raise ValueError(msg)

        if "average_speed_mph" in df.columns:
            if (df["average_speed_mph"] < 0).any():
                msg = "[BACKUP VALIDATOR] Negative speed detected"
                log.error(msg)
                raise ValueError(msg)

        null_count = df.isnull().sum().sum()
        if null_count > 0:
            log.warning(f"[BACKUP VALIDATOR] {null_count} null values exist after processing")

        log.info("[BACKUP VALIDATOR] Post-processing validation passed")
        return df
