import pandas as pd
from typing import Optional
from py_data_rules.data_model import DataModel
from py_data_rules.data_type import (
    DataType,
    XSDBoolean,
    XSDDate,
    XSDDateTime,
    XSDFloat,
    XSDDouble,
    XSDInteger,
    XSDString,
    XSDAnyURI,
)
from py_data_rules.schema import Schema


class EMOBONRange(DataType):
    @staticmethod
    def match(instance):
        assert instance
        try:
            a, b = map(str.strip, instance.split("-"))
            assert float(a) < float(b)
            return True
        except (ValueError, AssertionError):
            return False


class EMOBONList(DataType):
    # HI ADDITION: keep the BaseURI from the schema, so rules can build URLs from it (#16)
    def __init__(self, base_uri: Optional[str] = None) -> None:
        """Data type for list columns (DataTypeOut "xsd:list" in the schema).

        Args:
            base_uri (Optional[str]): The column's BaseURI from logsheet_schema_extended.csv.
                Rules use it to turn list items into URLs, e.g. for chem_administration
                "http://purl.obolibrary.org/obo/CHEBI_" + "75620". None if the column has no BaseURI.
        """
        self.base_uri = base_uri
    
    @staticmethod
    def match(instance):
        assert instance
        if "," in instance:  # list must not contain commas
            return False
        else:
            return True


# HI ADDITION: split a list cell on ";" into clean items (#6, #17)
def split_list(value):
    return [item.strip() for item in str(value).split(";") if item.strip()]


# HI ADDITION: write list items back as "item;item;" (#6, #17)
def join_list(items):
    return "".join(f"{item};" for item in items)


# HI ADDITION: values that mean NA; the whole cell is compared in lowercase; "να" is the Greek ΝΑ (#26)
NA_VALUES = {"na", "n/a", "να"}

# HI ADDITION: placeholders for values that are not there yet; a cell containing one counts as empty (#22, #31)
PLACEHOLDERS = ["expected", "to be added"]


def read_emobon_csv(path):
    df = (
        pd.read_csv(path, dtype=object, keep_default_na=False, na_values=[""])
        .astype(str)
        .map(lambda _: _.strip())
        .map(lambda _: "" if _ == "nan" else _)
        .map(lambda _: "NA" if _.lower() in NA_VALUES else _)                       # HI FIX: any NA spelling becomes "NA", kept apart from empty cells (#26, #32)
        .map(lambda _: "" if any(p in _.lower() for p in PLACEHOLDERS) else _)      # HI FIX: placeholders like "expected …" or "to be added …" (#22, #31) 
    )
    df = df[~df.isin(["", "NA"]).all(axis=1)]  # HI FIX: drop rows with only empty or NA cells (#32)
    return df


def generate_schema(habitat, sheet, config):
    dtype_lookup = {
        "xsd:string": XSDString(),
        "xsd:float": XSDFloat(),
        "xsd:double": XSDDouble(),
        "xsd:integer": XSDInteger(),
        "xsd:datetime": XSDDateTime(["%Y-%m-%dT%H:%M", "%Y-%m-%dT%H:%M%z"]),
        "xsd:date": XSDDate(),
        "xsd:boolean": XSDBoolean(),
        "range": EMOBONRange(),
        "xsd:list": EMOBONList(),
    }
    schema = Schema()
    for _, row in config.iterrows():
        lty = row["LogsheetType"].lower().strip()
        lta = row["LogsheetTab"].lower().strip()
        lct = row["LogsheetColumnTitle"].strip()
        dty = row["DataTypeOut"].lower().strip()
        req = row["Requirement"].lower().strip()
        base_uri = row["BaseURI"].lower().strip()
        dty = "xsd:float" if dty == "xd:float" else dty
        if dty == "xsd:anyuri":
            data_type = XSDAnyURI(base_uri=base_uri)
        # HI ADDITION: list columns also get their BaseURI, as written in the schema (not lowercased) (#16)
        elif dty == "xsd:list":
            list_base_uri = row["BaseURI"].strip()
            data_type = EMOBONList(base_uri=None if list_base_uri == "nan" else list_base_uri)
        else:
            data_type = dtype_lookup[dty]
        if habitat == "w" and sheet == "measured" and lct == "ph":
            req = "optional"
        if (habitat in lty) and (sheet in lta):
            schema.add_column(
                label=lct,
                data_type=data_type,
                nullable=(req == "optional"),
                trim="both",
            )
    return schema


def generate_data_model(logsheets_path, alias2basename):
    config = pd.read_csv(
        "https://raw.githubusercontent.com/emo-bon/observatory-profile/main/logsheet_schema_extended.csv"
    ).astype(str)
    data_model = {}
    for alias, base_name in alias2basename.items():
        habitat = base_name[0]
        sheet = base_name.split("_")[1]
        logsheet_path = logsheets_path / f"{base_name}.csv"
        schema = generate_schema(habitat, sheet, config)
        data_model.update(
            {
                alias: {
                    "path": logsheet_path,
                    "reader": read_emobon_csv,
                    "schema": schema,
                }
            }
        )
    return DataModel(description=data_model, na_literal="NA")
