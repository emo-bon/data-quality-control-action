import argparse
import logging
import numpy as np
import os
import pandas as pd
from datetime import date
from dotenv import load_dotenv
from github import Github
from pathlib import Path
from py_data_rules.rule_engine import RuleEngine
from py_data_rules.data_type import XSDDate
from .data_model import generate_data_model
from .pipeline import Pipeline
from .rules import generate_rules

parser = argparse.ArgumentParser()
parser.add_argument('--dev', action='store_true')
args = parser.parse_args()

if args.dev:
    assert Path(".env").exists(), ".env file is missing"
    load_dotenv(override=True)

# HI FIX: crate workflows pass ".nan" when an observatory has no logsheet for a habitat; only accept real links, as populate-action does (#41)
def logsheet_url(name: str) -> str:
    """Read a logsheet URL from the environment.

    Args:
        name: name of the environment variable, e.g. "WATER_LOGSHEET_URL".

    Returns:
        The URL if it starts with "http", otherwise an empty string.

    Examples:
        >>> os.environ["SEDIMENT_LOGSHEET_URL"] = ".nan"
        >>> logsheet_url("SEDIMENT_LOGSHEET_URL")
        ''
    """
    url = os.getenv(name, "").strip()
    return url if url.startswith("http") else ""

GITHUB_WORKSPACE = Path(os.getenv("GITHUB_WORKSPACE"))
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
GITHUB_REPOSITORY = os.getenv("GITHUB_REPOSITORY")
WATER_LOGSHEET_URL = logsheet_url("WATER_LOGSHEET_URL")
SEDIMENT_LOGSHEET_URL = logsheet_url("SEDIMENT_LOGSHEET_URL")
HARD_LOGSHEET_URL = logsheet_url("HARD_LOGSHEET_URL")
DATA_QUALITY_CONTROL_THRESHOLD_DATE = os.getenv("DATA_QUALITY_CONTROL_THRESHOLD_DATE")
DATA_QUALITY_CONTROL_ASSIGNEE = os.getenv("DATA_QUALITY_CONTROL_ASSIGNEE")

LOGSHEETS_PATH = GITHUB_WORKSPACE / "logsheets/raw"

LOGSHEETS_FILTERED_PATH = GITHUB_WORKSPACE / "logsheets/filtered"
LOGSHEETS_FILTERED_PATH.mkdir(parents=True, exist_ok=True)

LOGSHEETS_TRANSFORMED_PATH = GITHUB_WORKSPACE / "logsheets/transformed"
LOGSHEETS_TRANSFORMED_PATH.mkdir(parents=True, exist_ok=True)

DQC_PATH = GITHUB_WORKSPACE / "data-quality-control"
DQC_PATH.mkdir(parents=True, exist_ok=True)

msg = f"DATA_QUALITY_CONTROL_THRESHOLD_DATE `{DATA_QUALITY_CONTROL_THRESHOLD_DATE}` is not a valid date (expected format: YYYY-MM-DD)"
assert XSDDate().match(DATA_QUALITY_CONTROL_THRESHOLD_DATE), msg

logging.basicConfig(filename=DQC_PATH / "logfile", filemode="w", level=logging.INFO)


def filter_logsheets(
    habitat,
):  # i.e. discarding samples and measurements taken after the data_quality_control_threshold_date
    df_sampling = pd.read_csv(
        LOGSHEETS_PATH / f"{habitat}_sampling.csv", dtype=object, keep_default_na=False
    )
    df_sampling.loc[pd.to_datetime(df_sampling["collection_date"], errors="coerce") >= DATA_QUALITY_CONTROL_THRESHOLD_DATE] = ""
    df_sampling.to_csv(LOGSHEETS_FILTERED_PATH / f"{habitat}_sampling.csv", index=False)

    df_measured = pd.read_csv(
        LOGSHEETS_PATH / f"{habitat}_measured.csv", dtype=object, keep_default_na=False
    )
    df_measured.loc[
        ~df_measured["source_mat_id"].isin(df_sampling["source_mat_id"])
    ] = ""
    df_measured.to_csv(LOGSHEETS_FILTERED_PATH / f"{habitat}_measured.csv", index=False)

    df_observatory = pd.read_csv(
        LOGSHEETS_PATH / f"{habitat}_observatory.csv",
        dtype=object,
        keep_default_na=False,
    )
    df_observatory.to_csv(
        LOGSHEETS_FILTERED_PATH / f"{habitat}_observatory.csv", index=False
    )


# HI ADDITION: diagnoses reported as warnings; everything else in the report is an error (#32, #16)
WARNING_DIAGNOSES = {"NA in mandatory column", "envo term format"}


def create_report(input_path, output_path):
    df = pd.read_csv(input_path, keep_default_na=False, na_values=[""])  # HI FIX: keep "NA" as text, so the report shows it (#32)
    df_report = pd.DataFrame()
    df_report["Diagnosis"] = df["diagnosis"]
    df_report["LogLevel"] = np.where(df["diagnosis"].isin(WARNING_DIAGNOSES), "warning", "error")  # HI ADDITION: (#32)
    df_report["LogsheetType"] = np.select(
        [df["table"].str[0] == "s", df["table"].str[0] == "w"],
        ["sediment", "water"],
        default="NULL"
    )
    df_report["LogsheetTab"] = np.select(
        [
            df["table"].str[1] == "m",
            df["table"].str[1] == "o",
            df["table"].str[1] == "s",
        ],
        ["measured", "observatory", "sampling"],
        default="NULL"
    )
    df_report["Column"] = df["column"]
    df_report["Row"] = df["row"]
    df_report["Value"] = np.where(df["value"].isna(), "<empty>", df["value"])
    df_report["Repair"] = df["repair"]
    df_report["ExtendedDiagnosis"] = df["extended_diagnosis"]
    df_report["ExtendedDiagnosis"] = np.where(
        df["extended_diagnosis"].isna(), "\\", df["extended_diagnosis"]
    )
    df_report["FilePath"] = df["file_path"]
    df_report["DataType"] = df["data_type"]
    df_report["Requirement"] = np.select(
        [df["nullable"] == True, df["nullable"] == False],
        ["optional", "mandatory"],
        default="NULL"
    )
    df_report = df_report[df_report["Repair"].isna()]
    df_report = df_report.drop(columns=["Repair"])
    df_report.to_csv(output_path, index=False)


def create_issue():
    repo = Github(GITHUB_TOKEN).get_repo(GITHUB_REPOSITORY)
    repo.create_issue(
        title=f"Data Quality Control {date.today()}",
        body=(
            f"A new [logfile](https://github.com/{GITHUB_REPOSITORY}/blob/main/data-quality-control/logfile) and [report](https://github.com/{GITHUB_REPOSITORY}/blob/main/data-quality-control/report.csv) are available. "
            f"Have a look at the logfile first to see if any problems were encountered during the data quality control.\n\n"
            f"Data were controlled up to {DATA_QUALITY_CONTROL_THRESHOLD_DATE}, this date can be changed by modifying the `data_quality_control_threshold_date` in [governance-data/logsheets.csv](https://github.com/emo-bon/governance-data/blob/main/logsheets.csv) (date format is YYYY-MM-DD)."
        ),
        assignee=DATA_QUALITY_CONTROL_ASSIGNEE,
    )

if __name__ == "__main__":
    alias2basename_sediment = {
        "sm": "sediment_measured",
        "so": "sediment_observatory",
        "ss": "sediment_sampling",
    }
    alias2basename_water = {
        "wm": "water_measured",
        "wo": "water_observatory",
        "ws": "water_sampling",
    }

    if SEDIMENT_LOGSHEET_URL and WATER_LOGSHEET_URL:
        habitat = "all"
        alias2basename = {**alias2basename_sediment, **alias2basename_water}
        filter_logsheets("sediment")
        filter_logsheets("water")
    elif SEDIMENT_LOGSHEET_URL:
        habitat = "sediment"
        alias2basename = alias2basename_sediment
        filter_logsheets("sediment")
    elif WATER_LOGSHEET_URL:
        habitat = "water"
        alias2basename = alias2basename_water
        filter_logsheets("water")
    else:
        raise AssertionError("invalid logsheet_url configuration")

    # data quality control
    data_model = generate_data_model(
        logsheets_path=LOGSHEETS_FILTERED_PATH,
        alias2basename=alias2basename,
    )

    rules = generate_rules(habitat=habitat)

    RuleEngine(
        data_model=data_model,
        rules=rules,
    ).execute(report_path=DQC_PATH / "dqc.csv")

    # notify end user of new dqc report
    create_report(
        input_path=DQC_PATH / "dqc.csv",
        output_path=DQC_PATH / "report.csv",
    )

    if not args.dev:
        create_issue()

    # data transformation
    Pipeline(
        input_path=LOGSHEETS_FILTERED_PATH,
        output_path=LOGSHEETS_TRANSFORMED_PATH,
        dqc_path=DQC_PATH / "dqc.csv",
        alias2basename=alias2basename,
    ).run()
