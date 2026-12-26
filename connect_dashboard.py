"""Point the Power BI dashboard at your Databricks SQL warehouse, then open it.

    python connect_dashboard.py https://YOUR-WORKSPACE.cloud.databricks.com

It looks up the warehouse and writes its address into the dashboard project.
No password or token is stored in this project.
"""
import os
import re
import sys
from pathlib import Path

from databricks.sdk import WorkspaceClient

DASHBOARD = Path(__file__).resolve().parent / "dashboard"
PARAMETERS = DASHBOARD / "Olist Sales.SemanticModel" / "definition" / "expressions.tmdl"


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    host = sys.argv[1].split("/?")[0].rstrip("/")

    print("Looking up your SQL warehouse. Your browser may ask you to log in...")
    w = WorkspaceClient(host=host, auth_type="external-browser")
    warehouse = next(iter(w.warehouses.list()), None)
    if warehouse is None:
        sys.exit("No SQL warehouse found. Create one under SQL Warehouses in Databricks.")

    values = {"ServerHostname": host.removeprefix("https://"),
              "HttpPath": f"/sql/1.0/warehouses/{warehouse.id}"}
    text = PARAMETERS.read_text(encoding="utf-8")
    for name, value in values.items():
        text, found = re.subn(rf'(expression {name} = )"[^"]*"',
                              lambda m, v=value: f'{m.group(1)}"{v}"', text)
        if found != 1:
            sys.exit(f"Could not find the {name} parameter in {PARAMETERS}.")
    PARAMETERS.write_text(text, encoding="utf-8")

    print("Warehouse:", warehouse.name)
    print("HTTP path:", values["HttpPath"])
    if sys.platform == "win32":
        print("Opening the dashboard in Power BI Desktop...")
        os.startfile(DASHBOARD / "Olist Sales.pbip")


if __name__ == "__main__":
    main()
