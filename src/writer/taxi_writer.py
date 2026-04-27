import os
import pandas as pd
from azure.storage.blob import BlobServiceClient
from src.utils.logger import get_logger


class TaxiDataWriter:
    """
    Writes processed taxi data to:
    1. Local storage
    2. Azure Blob Storage
    """

    def __init__(self, azure_connection_string=None):
        self.azure_connection_string = azure_connection_string
        self.logger, self.log_file = get_logger(self.__class__.__name__)

        self.logger.info("TaxiDataWriter initialized")

    # -------------------------
    # PUBLIC METHOD
    # -------------------------
    def write(
        self,
        df: pd.DataFrame,
        local_path: str,
        blob_container: str = None,
        blob_name: str = None
    ):
        self.logger.info(f"Starting write process | rows={len(df)} cols={len(df.columns)}")

        try:
            self._write_local(df, local_path)

            if blob_container and blob_name and self.azure_connection_string:
                self._write_to_azure(df, blob_container, blob_name)

            self.logger.info("Write process completed successfully")

        except Exception as e:
            self.logger.exception("Write process failed")
            raise

    # -------------------------
    # LOCAL WRITER
    # -------------------------
    def _write_local(self, df: pd.DataFrame, path: str):
        self.logger.info(f"Writing data locally to {path}")

        os.makedirs(os.path.dirname(path), exist_ok=True)

        df.to_parquet(path, index=False)

        self.logger.info(f"Local write successful | path={path}")

    # -------------------------
    # AZURE WRITER
    # -------------------------
    def _write_to_azure(self, df: pd.DataFrame, container: str, blob_name: str):
        self.logger.info(f"Uploading to Azure | container={container} blob={blob_name}")

        temp_path = "/tmp/temp_output.parquet"

        try:
            # -------------------------
            # Step 1: Save temp file
            # -------------------------
            df.to_parquet(temp_path, index=False)
            self.logger.info(f"Temporary file created at {temp_path}")

            # -------------------------
            # Step 2: Connect to Azure
            # -------------------------
            blob_service = BlobServiceClient.from_connection_string(
                self.azure_connection_string
            )

            blob_client = blob_service.get_blob_client(
                container=container,
                blob=blob_name
            )

            # -------------------------
            # Step 3: Upload
            # -------------------------
            with open(temp_path, "rb") as data:
                blob_client.upload_blob(data, overwrite=True)

            self.logger.info(
                f"Azure upload successful | {container}/{blob_name}"
            )

        except Exception as e:
            self.logger.exception("Azure upload failed")
            raise RuntimeError(f"Azure upload failed: {str(e)}")

        finally:
            # -------------------------
            # Cleanup temp file
            # -------------------------
            if os.path.exists(temp_path):
                os.remove(temp_path)
                self.logger.info("Temporary file cleaned up")