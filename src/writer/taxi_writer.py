import logging
import os
import pandas as pd
from azure.storage.blob import BlobServiceClient # type: ignore

log = logging.getLogger("airflow.task")


class TaxiDataWriter:
    """
    Writes processed taxi data to:
    1. Local storage
    2. Azure Blob Storage
    """

    def __init__(self, azure_connection_string=None):
        self.azure_connection_string = azure_connection_string
        log.info("[WRITER] TaxiDataWriter initialized")

    # -------------------------
    # PUBLIC METHOD
    # -------------------------
    def write(
        self,
        df: pd.DataFrame,
        local_path: str,
        blob_container: str,
        blob_name: str
    ):
        log.info(f"[WRITER] Starting write process | rows={len(df)} cols={len(df.columns)}")

        try:
            self._write_local(df, local_path)

            if blob_container and blob_name and self.azure_connection_string:
                self._write_to_azure(df, blob_container, blob_name)

            log.info("[WRITER] Write process completed successfully")

        except Exception as e:
            log.exception("[WRITER] Write process failed")
            raise

    # -------------------------
    # LOCAL WRITER
    # -------------------------
    def _write_local(self, df: pd.DataFrame, path: str):
        log.info(f"[WRITER] Writing data locally to {path}")

        dir_name = os.path.dirname(path)
        if dir_name:
            os.makedirs(dir_name, exist_ok=True)

        df.to_parquet(path, index=False)
        log.info(f"[WRITER] Local write successful | path={path}")

    # -------------------------
    # AZURE WRITER
    # -------------------------
    def _write_to_azure(self, df: pd.DataFrame, container: str, blob_name: str):
        log.info(f"[WRITER] Uploading to Azure | container={container} blob={blob_name}")

        temp_path = "/tmp/temp_output.parquet"

        try:
            df.to_parquet(temp_path, index=False)
            log.info(f"[WRITER] Temporary file created at {temp_path}")

            blob_service = BlobServiceClient.from_connection_string(self.azure_connection_string)
            blob_client = blob_service.get_blob_client(container=container, blob=blob_name)

            with open(temp_path, "rb") as data:
                blob_client.upload_blob(data, overwrite=True)

            log.info(f"[WRITER] Azure upload successful | {container}/{blob_name}")

        except Exception as e:
            log.exception("[WRITER] Azure upload failed")
            raise RuntimeError(f"Azure upload failed: {str(e)}")

        finally:
            if os.path.exists(temp_path):
                os.remove(temp_path)
                log.info("[WRITER] Temporary file cleaned up")
