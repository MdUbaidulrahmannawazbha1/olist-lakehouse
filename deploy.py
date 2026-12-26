"""Deploy the project to Databricks and run it.

    pip install --upgrade databricks-sdk
    python deploy.py https://YOUR-WORKSPACE.cloud.databricks.com

Your browser opens so that you can log in. No password or token is stored in this project.
Running it again is safe, but it overwrites the notebooks in the olist-lakehouse
workspace folder, so keep your edits in this project's notebooks/ folder.
"""
import argparse
import base64
import re
import sys
from datetime import timedelta
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import NotebookTask, SubmitTask, Task, TaskDependency
from databricks.sdk.service.workspace import ImportFormat, Language

ROOT = Path(__file__).resolve().parent
JOB_NAME = "olist-lakehouse"
PIPELINE = ["02_bronze", "03_silver", "04_quality_checks", "05_gold", "06_gold_checks"]
WAIT = timedelta(minutes=45)


def setting(name):
    """Read a value from 00_config, so that it is defined in one place only."""
    text = (ROOT / "notebooks" / "00_config.py").read_text(encoding="utf-8")
    return re.search(rf'^{name} = "([^"]+)"', text, re.M).group(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("host", help="your workspace address, https://...")
    parser.add_argument("--data", default=ROOT / "data", type=Path,
                        help="folder that holds the 9 CSV files")
    args = parser.parse_args()

    csv_files = sorted(args.data.glob("*.csv"))
    if len(csv_files) != 9:
        sys.exit(f"Expected 9 CSV files in {args.data}, found {len(csv_files)}.")

    print("Logging in. Check your browser...")
    w = WorkspaceClient(host=args.host.split("/?")[0].rstrip("/"),
                        auth_type="external-browser")
    folder = f"/Users/{w.current_user.me().user_name}/{JOB_NAME}"
    w.workspace.mkdirs(folder)

    for path in sorted((ROOT / "notebooks").glob("*.py")):
        w.workspace.import_(
            path=f"{folder}/{path.stem}", format=ImportFormat.SOURCE,
            language=Language.PYTHON, overwrite=True,
            content=base64.b64encode(path.read_bytes()).decode())
        print("  notebook", path.stem)

    print("Creating the schemas and the landing volume...")
    w.jobs.submit_and_wait(run_name=f"{JOB_NAME} setup", timeout=WAIT, tasks=[
        SubmitTask(task_key="setup", notebook_task=NotebookTask(f"{folder}/01_setup"))])

    landing = f"/Volumes/{setting('CATALOG')}/olist_bronze/landing"
    for path in csv_files:
        print(f"  uploading {path.name} ({path.stat().st_size / 1e6:.1f} MB)")
        with path.open("rb") as f:
            w.files.upload(f"{landing}/{path.name}", f, overwrite=True)

    job = next(iter(w.jobs.list(name=JOB_NAME)), None)
    job_id = job.job_id if job else w.jobs.create(name=JOB_NAME, tasks=[
        Task(task_key=name,
             notebook_task=NotebookTask(f"{folder}/{name}"),
             depends_on=[TaskDependency(PIPELINE[i - 1])] if i else None)
        for i, name in enumerate(PIPELINE)]).job_id

    print("Running the pipeline. This can take several minutes...")
    waiter = w.jobs.run_now(job_id)
    print("  follow it here:", w.jobs.get_run(waiter.run_id).run_page_url)
    waiter.result(timeout=WAIT)
    print("Done. Open Catalog >", setting("CATALOG"), "> olist_gold to see the tables.")


if __name__ == "__main__":
    main()
