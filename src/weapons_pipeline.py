import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Tuple

import pandas as pd
from azure.storage.blob import BlobServiceClient
from environs import Env

REQUIRED_COLUMNS = [
    'ID', 'Weapon_Name', 'Country_of_Origin', 'Manufacturer', 'Category', 'Subcategory',
    'Year_Introduced', 'Year_Retired', 'Service_Status', 'Caliber', 'Action_Type',
    'Effective_Range_m', 'Max_Range_m', 'Weight_kg', 'Length_mm', 'Barrel_Length_mm',
    'Muzzle_Velocity_mps', 'Rate_of_Fire_rpm', 'Magazine_Capacity', 'Warhead_Weight_kg',
    'Max_Speed_kmh', 'Crew_Size', 'Unit_Cost_USD', 'Num_Operator_Nations', 'Primary_Users',
    'NATO_Compatible', 'Generation', 'Theater_of_Operation', 'Export_Status', 'Combat_Proven',
    'Propulsion_Type', 'Guidance_System', 'Communication_System', 'Operating_Environment',
    'Protection_Level', 'Notes'
]

ALLOWED_SERVICE_STATUS = {
    'Active', 'Active (Limited)', 'Reserve', 'Testing/Evaluation', 'Retired'
}
ALLOWED_NATO = {'Yes', 'No', 'Partial'}
ALLOWED_COMBAT = {'Yes', 'No'}

NUMERIC_RULES = {
    'Year_Introduced': (1900, datetime.utcnow().year + 1),
    'Year_Retired': (1900, datetime.utcnow().year + 1),
    'Effective_Range_m': (0, 500000),
    'Max_Range_m': (0, 1000000),
    'Weight_kg': (0, 1000000),
    'Length_mm': (0, 100000),
    'Barrel_Length_mm': (0, 10000),
    'Muzzle_Velocity_mps': (0, 10000),
    'Rate_of_Fire_rpm': (0, 100000),
    'Warhead_Weight_kg': (0, 100000),
    'Max_Speed_kmh': (0, 50000),
    'Crew_Size': (0, 1000),
    'Unit_Cost_USD': (0, 100000000000),
    'Num_Operator_Nations': (0, 300),
}

@dataclass
class PipelineConfig:
    input_dir: Path
    output_dir: Path
    quarantine_dir: Path
    processed_dir: Path
    container_name: str


class ValidationError(Exception):
    pass


def _to_numeric_safe(df: pd.DataFrame, column: str) -> pd.Series:
    return pd.to_numeric(df[column], errors='coerce')


def _normalize_enums(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    service_map = {
        'In Development': 'Testing/Evaluation',
        'Development': 'Testing/Evaluation',
        'Under Development': 'Testing/Evaluation',
    }
    combat_map = {
        'Limited': 'No',
        'Unknown': pd.NA,
    }
    nato_map = {
        'Unknown': pd.NA,
        'N/A': pd.NA,
    }
    df['Service_Status'] = df['Service_Status'].replace(service_map)
    df['Combat_Proven'] = df['Combat_Proven'].replace(combat_map)
    df['NATO_Compatible'] = df['NATO_Compatible'].replace(nato_map)
    return df


def read_csv_file(path: Path) -> pd.DataFrame:
    if path.suffix.lower() != '.csv':
        raise ValidationError(f'Unsupported file type: {path.suffix}')
    if path.stat().st_size == 0:
        raise ValidationError('Input file is empty')
    return pd.read_csv(path)


def primary_validate(df: pd.DataFrame) -> Tuple[pd.DataFrame, List[str], List[Dict]]:
    errors: List[str] = []
    reject_reasons: List[Dict] = []

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    extra = [c for c in df.columns if c not in REQUIRED_COLUMNS]
    if missing:
        errors.append(f'Missing required columns: {missing}')
    if extra:
        errors.append(f'Unexpected columns found: {extra}')
    if errors:
        raise ValidationError('; '.join(errors))

    # Trim strings to normalize noisy source data.
    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].astype(str).str.strip()
        df.loc[df[col].isin(['', 'nan', 'None', 'NaN']), col] = pd.NA
    df = _normalize_enums(df)

    # Non-null critical fields.
    critical_non_null = ['ID', 'Weapon_Name', 'Country_of_Origin', 'Category', 'Year_Introduced', 'Service_Status']
    bad_mask = pd.Series(False, index=df.index)
    for col in critical_non_null:
        col_bad = df[col].isna()
        if col_bad.any():
            bad_mask |= col_bad
            reject_reasons.append({'rule': f'{col}_not_null', 'rows': int(col_bad.sum())})

    # Enumerations.
    bad_status = df[~df['Service_Status'].isin(ALLOWED_SERVICE_STATUS) & df['Service_Status'].notna()]
    if not bad_status.empty:
        bad_mask.loc[bad_status.index] = True
        reject_reasons.append({
            'rule': 'service_status_enum',
            'rows': int(len(bad_status)),
            'sample_values': sorted(bad_status['Service_Status'].dropna().unique().tolist())[:5],
        })

    bad_nato = df[~df['NATO_Compatible'].isin(ALLOWED_NATO) & df['NATO_Compatible'].notna()]
    if not bad_nato.empty:
        bad_mask.loc[bad_nato.index] = True
        reject_reasons.append({
            'rule': 'nato_compatible_enum',
            'rows': int(len(bad_nato)),
            'sample_values': sorted(bad_nato['NATO_Compatible'].dropna().unique().tolist())[:5],
        })

    bad_combat = df[~df['Combat_Proven'].isin(ALLOWED_COMBAT) & df['Combat_Proven'].notna()]
    if not bad_combat.empty:
        bad_mask.loc[bad_combat.index] = True
        reject_reasons.append({
            'rule': 'combat_proven_enum',
            'rows': int(len(bad_combat)),
            'sample_values': sorted(bad_combat['Combat_Proven'].dropna().unique().tolist())[:5],
        })

    # Numeric ranges: mark row as reject if present and outside allowed limits.
    for col, (min_v, max_v) in NUMERIC_RULES.items():
        s = _to_numeric_safe(df, col)
        invalid_numeric = s.notna() & ((s < min_v) | (s > max_v))
        if invalid_numeric.any():
            bad_mask |= invalid_numeric
            reject_reasons.append({
                'rule': f'{col}_range',
                'rows': int(invalid_numeric.sum()),
                'range': [min_v, max_v],
            })

    # Keep first duplicate ID and reject the rest.
    dup_mask = df['ID'].duplicated(keep='first')
    if dup_mask.any():
        bad_mask |= dup_mask
        reject_reasons.append({'rule': 'id_unique', 'rows': int(dup_mask.sum())})

    clean_df = df[~bad_mask].copy()
    if clean_df.empty:
        raise ValidationError('All rows were rejected by validation rules')

    return clean_df, errors, reject_reasons


def backup_validate(df: pd.DataFrame) -> Tuple[pd.DataFrame, List[str]]:
    warnings: List[str] = []

    yi = _to_numeric_safe(df, 'Year_Introduced')
    yr = _to_numeric_safe(df, 'Year_Retired')

    bad_order = yr.notna() & yi.notna() & (yr < yi)
    if bad_order.any():
        warnings.append(f'Year_Retired earlier than Year_Introduced in {int(bad_order.sum())} rows')

    max_r = _to_numeric_safe(df, 'Max_Range_m')
    eff_r = _to_numeric_safe(df, 'Effective_Range_m')
    bad_range = max_r.notna() & eff_r.notna() & (max_r < eff_r)
    if bad_range.any():
        warnings.append(f'Max_Range_m lower than Effective_Range_m in {int(bad_range.sum())} rows')

    # Soft quality check: suspicious very short names.
    short_name = df['Weapon_Name'].astype(str).str.len() < 3
    if short_name.any():
        warnings.append(f'Weapon_Name too short in {int(short_name.sum())} rows')

    return df, warnings


def process_data(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    # Remove full-row duplicates first, then semantic duplicates.
    df = df.drop_duplicates()
    df = df.drop_duplicates(subset=['Weapon_Name', 'Country_of_Origin', 'Category', 'Year_Introduced'], keep='first')

    yi = _to_numeric_safe(df, 'Year_Introduced')
    unit_cost = _to_numeric_safe(df, 'Unit_Cost_USD')
    operators = _to_numeric_safe(df, 'Num_Operator_Nations')

    current_year = datetime.utcnow().year
    df['Weapon_Age_Years'] = current_year - yi
    df['Is_Retired'] = df['Service_Status'].eq('Retired')
    df['Cost_Per_Operator_Nation'] = (unit_cost / operators.replace(0, pd.NA)).round(2)
    df['Range_Efficiency_Ratio'] = (
        _to_numeric_safe(df, 'Effective_Range_m') /
        _to_numeric_safe(df, 'Max_Range_m').replace(0, pd.NA)
    ).round(4)

    return df


def _write_json(path: Path, payload: Dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(payload, f, indent=2, ensure_ascii=True)


def upload_to_azure(local_file: Path, blob_name: str, container_name: str) -> None:
    env = Env()
    env.read_env()
    conn_str = env.str('AZURE_STORAGE_CONNECTION_STRING', default='')
    if not conn_str:
        raise RuntimeError('AZURE_STORAGE_CONNECTION_STRING is not set (check your .env file)')

    service = BlobServiceClient.from_connection_string(conn_str)
    container = service.get_container_client(container_name)
    if not container.exists():
        container.create_container()

    blob = container.get_blob_client(blob_name)
    with open(local_file, 'rb') as data:
        blob.upload_blob(data, overwrite=True)


def run_pipeline_for_file(file_path: str, config: PipelineConfig) -> Dict:
    src = Path(file_path)
    config.output_dir.mkdir(parents=True, exist_ok=True)
    config.quarantine_dir.mkdir(parents=True, exist_ok=True)
    config.processed_dir.mkdir(parents=True, exist_ok=True)

    run_id = datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')
    stem = src.stem
    out_file = config.output_dir / f'{stem}_cleaned_{run_id}.csv'
    report_file = config.output_dir / f'{stem}_report_{run_id}.json'

    report: Dict = {
        'run_id': run_id,
        'source_file': str(src),
        'started_at_utc': datetime.utcnow().isoformat() + 'Z',
        'status': 'started',
        'warnings': [],
    }

    try:
        df = read_csv_file(src)
        report['input_rows'] = int(len(df))

        df, _, reject_reasons = primary_validate(df)
        df, warnings = backup_validate(df)
        report['warnings'] = warnings
        report['rejected_rows'] = int(report['input_rows'] - len(df))
        report['reject_reasons'] = reject_reasons

        processed = process_data(df)
        report['output_rows'] = int(len(processed))
        report['duplicates_removed'] = int(report['input_rows'] - report['output_rows'])

        processed.to_csv(out_file, index=False)

        azure_blob_name = f'cleaned/{out_file.name}'
        upload_to_azure(out_file, azure_blob_name, config.container_name)

        processed_input = config.processed_dir / f'{stem}_PROCESSED_{run_id}{src.suffix}'
        src.rename(processed_input)

        report['azure_blob'] = azure_blob_name
        report['processed_input_file'] = str(processed_input)
        report['status'] = 'success'
    except Exception as exc:
        report['status'] = 'failed'
        report['error'] = str(exc)
        quarantine_target = config.quarantine_dir / f'{stem}_FAILED_{run_id}{src.suffix}'
        if src.exists():
            src.rename(quarantine_target)
        report['quarantined_file'] = str(quarantine_target)
    finally:
        report['finished_at_utc'] = datetime.utcnow().isoformat() + 'Z'
        _write_json(report_file, report)

    return report
