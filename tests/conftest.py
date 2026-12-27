# SPDX-FileCopyrightText: 2026 Karthik P
# SPDX-License-Identifier: MIT

import os
from pathlib import Path

# Set before Airflow is imported, or it writes to the home directory.
os.environ.setdefault(
    "AIRFLOW_HOME", str(Path(__file__).parent.parent / ".airflow-home")
)
