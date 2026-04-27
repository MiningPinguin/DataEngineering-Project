import pandas as pd

class TaxiDataBackupValidator:
    """
    Lightweight validator after transformations.
    Ensures processing did not corrupt data.
    """

    def validate(self, df: pd.DataFrame):
        if "trip_duration_minutes" in df.columns:
            if (df["trip_duration_minutes"] < 0).any():
                raise ValueError("Negative trip duration detected")

        if "average_speed_mph" in df.columns:
            if (df["average_speed_mph"] < 0).any():
                raise ValueError("Negative speed detected")

        if df.isnull().sum().sum() > 0:
            print("⚠️ Warning: Null values exist after processing")

        return df