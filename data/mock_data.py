# Synthetic ETL records simulating a workforce management pipeline.
# Mirrors the kind of data that flows between Meditech and UKG/WFM.
# No real employee data — all fictional.

PIPELINE_NAME = "meditech_to_ukg_sync"
TABLE_NAME = "wfm_employee_shift_records"

# A healthy batch — all fields present, no anomalies
CLEAN_BATCH = [
    {"employee_id": "EMP001", "shift_date": "2026-05-12", "hours_worked": 8.0, "pay_code": "REG", "department": "ICU"},
    {"employee_id": "EMP002", "shift_date": "2026-05-12", "hours_worked": 12.0, "pay_code": "OT", "department": "ER"},
    {"employee_id": "EMP003", "shift_date": "2026-05-12", "hours_worked": 7.5, "pay_code": "REG", "department": "PEDS"},
    {"employee_id": "EMP004", "shift_date": "2026-05-12", "hours_worked": 8.0, "pay_code": "REG", "department": "ICU"},
]

# A dirty batch — contains multiple anomaly types
DIRTY_BATCH = [
    # Null fields
    {"employee_id": "EMP010", "shift_date": None, "hours_worked": 8.0, "pay_code": "REG", "department": "ICU"},
    # Duplicate record
    {"employee_id": "EMP011", "shift_date": "2026-05-12", "hours_worked": 8.0, "pay_code": "REG", "department": "ER"},
    {"employee_id": "EMP011", "shift_date": "2026-05-12", "hours_worked": 8.0, "pay_code": "REG", "department": "ER"},
    # Statistical outlier — impossible hours
    {"employee_id": "EMP012", "shift_date": "2026-05-12", "hours_worked": 99.0, "pay_code": "OT", "department": "PEDS"},
    # Invalid pay code (referential integrity)
    {"employee_id": "EMP013", "shift_date": "2026-05-12", "hours_worked": 8.0, "pay_code": "INVALID_CODE", "department": "ICU"},
    # Missing required field
    {"employee_id": None, "shift_date": "2026-05-12", "hours_worked": 6.0, "pay_code": "REG", "department": "ER"},
]

# Valid pay codes for referential integrity check
VALID_PAY_CODES = {"REG", "OT", "SICK", "VAC", "STAT", "TOR", "LOA"}

# Required fields for schema validation
REQUIRED_FIELDS = ["employee_id", "shift_date", "hours_worked", "pay_code", "department"]

# Business rules
MAX_HOURS_PER_SHIFT = 24.0
MIN_HOURS_PER_SHIFT = 0.0
