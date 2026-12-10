import logging
import math
import re
import requests
import uritemplate
import py_data_rules.rule_factory as rf
from inspect import getmembers, isfunction
from typing import List, Optional, Tuple
from py_data_rules.data_model import DataModel
from py_data_rules.table import Table
from py_data_rules.rule import Rule
from py_data_rules.violation import Violation
from .data_model import EMOBONList, join_list, split_list


logger = logging.getLogger(__name__)

# HI ADDITION: hard-coded values used by the rules, kept together for a better overview (#16)
# NCBI E-utilities API; see https://www.ncbi.nlm.nih.gov/books/NBK25501/
NCBI_ESUMMARY = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi"
# HI ADDITION: default ENVO prefix, used while the schema has no BaseURI for the ENVO columns (#16)
ENVO_PREFIX = "http://purl.obolibrary.org/obo/ENVO_"


# HI ADDITION: convert a cell to float for numeric comparisons
def safe_float(value):
    try:
        number = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


# HI ADDITION: read a depth cell in one of the schema formats (float, float-float, <float, >float)
def parse_depth(value):
    text = str(value).replace(" ", "")
    if text.startswith((">", "<")):
        number = safe_float(text[1:])
        if number is None:
            return "invalid", None
        return text[0], number
    if "-" in text:
        parts = text.split("-")
        if len(parts) != 2:
            return "invalid", None
        low, high = safe_float(parts[0]), safe_float(parts[1])
        if low is None or high is None:
            return "invalid", None
        return "range", max(low, high)
    number = safe_float(text)
    if number is None:
        return "invalid", None
    return "number", number


# HI ADDITION: a helper-get the scientific name of a tax_id from the NCBI E-utilities API (#34)
def ncbi_scientific_name(tax_id):
    """Look up the scientific name of a tax_id in the NCBI Taxonomy.

    Uses the E-utilities API instead of the taxonomy web page, so changes to
    the website don't break the lookup.

    Returns a tuple (name, ok):
    - ("marine sediment metagenome", True): found
    - (None, True): NCBI answered, but the tax_id is unknown
    - (None, False): NCBI could not be reached; the error is written to the logfile
    """
    try:
        r = requests.get(
            NCBI_ESUMMARY,
            params={"db": "taxonomy", "id": tax_id, "retmode": "json", "tool": "emobon-dqc"},
            timeout=30,
        )
        r.raise_for_status()
        record = r.json()["result"].get(str(tax_id), {})
    except (requests.RequestException, ValueError, KeyError) as e:
        # network problems are not data errors, so they are logged, not reported to the observatory
        logger.error(f"NCBI lookup failed for tax_id {tax_id}: {e}")
        return None, False
    # an unknown tax_id has an "error" field instead of "scientificname"
    return record.get("scientificname"), True


# HI ADDITION: read the ENVO code from one term and tell whether it is written as "term [ENVO:code]", as in the schema examples (#16)
def parse_envo_term(term: str, prefix: str) -> Tuple[Optional[str], bool]:
    """Read the ENVO code from one ENVO term.

    Args:
        term (str): One list item from an ENVO column, e.g. "marine biome [ENVO:00000447]".
        prefix (str): The ENVO URL prefix, e.g. "http://purl.obolibrary.org/obo/ENVO_",
            used to recognise terms that are already written as a URL.

    Returns:
        Tuple[Optional[str], bool]: (code, as_agreed).
            code: the ENVO number as text, e.g. "00000447", or None if no code is found.
            as_agreed: True for "[ENVO:code]" or a full URL, False for "[ENVO_code]".

    Examples:
        "marine biome [ENVO:00000447]"                  -> ("00000447", True)
        "lagoon [ENVO_00000038]"                        -> ("00000038", False)
        "http://purl.obolibrary.org/obo/ENVO_00000447" -> ("00000447", True)
    """
    match = re.search(r"\[ENVO:(\d+)\]$", term)
    if match:
        return match.group(1), True
    match = re.search(r"\[ENVO_(\d+)\]$", term)
    if match:
        return match.group(1), False
    if term.startswith(prefix) and term[len(prefix):].isdigit():
        return term[len(prefix):], True
    return None, False


# HI ADDITION: get the BaseURI of a column from the schema, or a default if the schema has none (#16)
def schema_base_uri(table: Table, column: str, default: str) -> str:
    """Get the BaseURI of a column from the schema, or a default if the schema has none.

    Args:
        table (Table): One logsheet table from the data model, e.g. data_model["so"];
            its schema holds the column definitions.
        column (str): The column name, e.g. "env_local".
        default (str): The value to use if the column has no BaseURI in the schema,
            e.g. ENVO_PREFIX.

    Returns:
        str: The BaseURI from the schema, or the default.
    """
    for c in table.schema.columns:
        if c.label == column:
            return getattr(c.data_type, "base_uri", None) or default
    return default


class CommonRuleArray:
    """
    rules in common to all habitats
    """
    def __init__(self, habitat):
        self.aliases_measured = ["sm"] if habitat == "sediment" else ["wm"] if habitat == "water" else ["sm", "wm"]
        self.aliases_observatory = ["so"] if habitat == "sediment" else ["wo"] if habitat == "water" else ["so", "wo"]
        self.aliases_sampling = ["ss"] if habitat == "sediment" else ["ws"] if habitat == "water" else ["ss", "ws"]

        # rule factory
        self.biomass = rf.regex("biomass", r"^(.+\s+\d+\.?\d*E?[-|+]?\d*;?\s*)+$", self.aliases_measured)
        self.chem_administration = rf.regex("chem_administration", r"^(CHEBI:\d{5}\s+\d{4}-\d{2}-\d{2};?\s*)+$", self.aliases_measured)
        self.ship_date_after_samp_store_date = rf.x_after_y("ship_date", "samp_store_date", self.aliases_sampling)
        self.ship_date_seq_after_ship_date = rf.x_after_y("ship_date_seq", "ship_date", self.aliases_sampling)
        self.arr_date_hq_after_ship_date = rf.x_after_y("arr_date_hq", "ship_date", self.aliases_sampling)
        self.arr_date_seq_after_arr_date_hq = rf.x_after_y("arr_date_seq", "arr_date_hq", self.aliases_sampling)
        self.arr_date_seq_after_ship_date_seq = rf.x_after_y("arr_date_seq", "ship_date_seq", self.aliases_sampling)

        # one-offs
        # HI FIX: compare depth as a number, not as text; accept the schema formats (#9, #28)
        def depth(data_model: DataModel) -> List[Violation]:
            violations = []
            for alias_observatory, alias_sampling in zip(self.aliases_observatory, self.aliases_sampling):
                dfo = data_model[alias_observatory]
                dfs = data_model[alias_sampling]
                tot_depth_water_col = dfo.at[0, "tot_depth_water_col"]
                tot_depth = safe_float(tot_depth_water_col)
                for index, row in dfs.iterrows():
                    if data_model.isna(row["depth"]):
                        continue
                    kind, depth_value = parse_depth(row["depth"])
                    if kind == "invalid":
                        violations.append(
                            Violation(
                                diagnosis="depth format error",
                                table=alias_sampling,
                                column="depth",
                                row=index + 1,
                                value=row["depth"],
                                extended_diagnosis="depth must be a number, a range (float-float), <float or >float",
                            ),
                        )
                        continue
                    if tot_depth is None or kind == "<":
                        continue
                    too_deep = depth_value >= tot_depth if kind == ">" else depth_value > tot_depth
                    if too_deep:
                        violations.append(
                            Violation(
                                diagnosis="illegal depth",
                                table=alias_sampling,
                                column="depth",
                                row=index + 1,
                                value=row["depth"],
                                extended_diagnosis=f"depth must be less than or equal to tot_depth_water_col ({tot_depth_water_col})",
                            ),
                        )
            return violations
        
        self.depth = depth
        
        def source_mat_id(data_model: DataModel) -> List[Violation]:
            violations = []
            for alias in self.aliases_sampling:
                df = data_model[alias]
                for index, row in df.iterrows():
                    def add_violation(message: str) -> None:
                        violations.append(
                            Violation(
                                diagnosis="source_mat_id error",
                                table=alias,
                                column="source_mat_id",
                                row=index + 1,
                                value=row["source_mat_id"],
                                extended_diagnosis=message,
                            )
                        )
                        
                    if not data_model.isna(row["source_mat_id"]):
                        collection_date = row["collection_date"][2:10].replace("-", "")
                        if alias.startswith("s"):
                            so_id = data_model["so"].at[0, "so_id"].replace(" ", "_")
                            pattern = f'^EMOBON_{so_id}_{collection_date}_{row["comm_samp"]}_{row["replicate"]}$'
                        else:
                            wa_id = data_model["wo"].at[0, "wa_id"].replace(" ", "_")
                            if str(row["size_frac_up"]).endswith(".0"):
                                size_frac_up = str(row["size_frac_up"])[:-2]
                            else:
                                size_frac_up = row["size_frac_up"]
                            pattern = f'^EMOBON_{wa_id}_{collection_date}_{size_frac_up}um_{row["replicate"]}$'
                        if not re.match(pattern, row["source_mat_id"]):
                            add_violation(f"source_mat_id should match {pattern}")
                    else:   # source_mat_id is missing
                        add_violation("source_mat_id is missing")  

            return violations
        
        self.source_mat_id = source_mat_id
        
        def tax_id_versus_scientific_name(data_model: DataModel) -> List[Violation]:
            tax_id2scientific_name = {}
            violations = []
            for alias in self.aliases_sampling:
                df = data_model[alias]
                for index, row in df.iterrows():
                    if not data_model.isna(row["tax_id"]) and not data_model.isna(row["scientific_name"]):
                        tax_id = row["tax_id"]
                        # HI FIX: ask the NCBI API instead of reading the taxonomy web page; a failed lookup only skips that tax_id (#34)
                        if tax_id not in tax_id2scientific_name:
                            tax_id2scientific_name[tax_id] = ncbi_scientific_name(tax_id)
                        scientific_name, ok = tax_id2scientific_name[tax_id]
                        if not ok:
                            continue  # NCBI could not be reached; already in the logfile
                        if scientific_name is None:
                            violations.append(
                                Violation(
                                    diagnosis="tax_id error",
                                    table=alias,
                                    column="tax_id",
                                    row=index + 1,
                                    value=tax_id,
                                    extended_diagnosis=f"tax_id {tax_id} was not found in the NCBI Taxonomy",
                                )
                            )
                        elif scientific_name != row["scientific_name"]:
                            violations.append(
                                Violation(
                                    diagnosis="scientific name error",
                                    table=alias,
                                    column="scientific_name",
                                    row=index + 1,
                                    value=row["scientific_name"],
                                    extended_diagnosis=f"scientific_name should be {scientific_name}",
                                )
                            )

                    elif data_model.isna(row["tax_id"]) and data_model.isna(row["scientific_name"]):
                        pass
                    else:
                        # HI FIX: only one of tax_id / scientific_name is filled; the empty one is already reported
                        # as missing value (both are mandatory), so skip the row instead of stopping the whole rule (#34)
                        pass
                    
            return violations
        
        self.tax_id_versus_scientific_name = tax_id_versus_scientific_name
        
        def orcid(person_orcid, person_name, aliases):
            def fn(data_model: DataModel):
                orcid2name = {}
                violations = []
                for alias in aliases:
                    df = data_model[alias]
                    for index, row in df.iterrows():
                        if not data_model.isna(row[person_orcid]):
                            if not data_model.isna(row[person_name]):
                                if not row[person_orcid] in orcid2name.keys():
                                    uri = uritemplate.expand(
                                        "https://pub.orcid.org/v3.0/{orcid}",
                                        {"orcid": row[person_orcid]},
                                    )
                                    r = requests.get(uri, headers={"Accept": "application/json"})
                                    if r.status_code == 200:
                                        r = r.json()["person"]["name"]
                                        name = r["given-names"]["value"] + " " + r["family-name"]["value"]
                                        orcid2name.update({row[person_orcid]: name})
                                    else:
                                        logger.error(f"orcid api failure for {row[person_orcid]}")
                                if (row[person_orcid] in orcid2name.keys()) and (orcid2name[row[person_orcid]] != row[person_name]): 
                                    violations.append(
                                        Violation(
                                            diagnosis="orcid error",
                                            table=alias,
                                            column=person_name,
                                            row=index + 1,
                                            value=row[person_name],
                                            extended_diagnosis=f"orcid {row[person_orcid]} corresponds to person name {orcid2name[row[person_orcid]]}",
                                        )
                                    )
                            else:
                                violations.append(
                                    Violation(
                                        diagnosis="orcid error",
                                        table=alias,
                                        column=person_orcid,
                                        row=index + 1,
                                        value=row[person_orcid],
                                        extended_diagnosis=f"no person name was provided for this orcid",
                                    )
                                )
                return violations
            return fn
            
        self.contact_orcid = orcid("contact_orcid", "contact_name", aliases=self.aliases_observatory)
        self.other_person_orcid = orcid("other_person_orcid", "other_person", aliases=self.aliases_sampling)
        self.sampl_person_orcid = orcid("sampl_person_orcid", "sampl_person", aliases=self.aliases_sampling)
        self.store_person_orcid = orcid("store_person_orcid", "store_person", aliases=self.aliases_sampling)

        def organization_edmoid(data_model: DataModel) -> List[Violation]:
            prefix = "https://edmo.seadatanet.org/report/"
            violations = []
            for alias in self.aliases_observatory:
                df = data_model[alias]
                for index, row in df.iterrows():
                    edmo = row["organization_edmoid"]
                    if not data_model.isna(edmo):
                        # TODO handle the case where the input is already repaired (i.e. a list of URIs)
                        try:
                            # HI FIX: use the list helpers, so a trailing ";" doesn't break the rule and the output ends with ";" (#6, #17)
                            repair = join_list([f"{prefix}{int(i.strip())}" for i in split_list(edmo)])  # int conversion to assert the input is a list of integers
                            violations.append(
                                Violation(
                                    diagnosis="organization edmoid error",
                                    table=alias,
                                    column="organization_edmoid",
                                    row=index + 1,
                                    value=edmo,
                                    extended_diagnosis="organization edmoid should be a list of URIs",
                                    repair=repair,
                                )
                            )
                        except ValueError:
                            violations.append(
                                Violation(
                                    diagnosis="organization edmoid error",
                                    table=alias,
                                    column="organization_edmoid",
                                    row=index + 1,
                                    value=edmo,
                                    extended_diagnosis="organization edmoid should be a list of URIs",
                                )
                            )
            return violations
    
        self.organization_edmoid = organization_edmoid


        # HI ADDITION: write every list column as "item;item;"; ENVO and EDMO columns are handled by their own rules (#6, #17)
        def list_format(data_model: DataModel) -> List[Violation]:
            skip = ["env_broad_biome", "env_local", "env_material", "organization_edmoid"]
            violations = []
            for alias in self.aliases_observatory + self.aliases_sampling + self.aliases_measured:
                table = data_model[alias]
                for c in table.schema.columns:
                    if not isinstance(c.data_type, EMOBONList) or c.label in skip or c.label not in table.columns:
                        continue
                    for index, value in table[c.label].items():
                        # HI ADDITION: skip values with a comma; they are already reported as datatype mismatch
                        if data_model.isna(value) or "," in value:
                            continue   
                        repair = join_list(split_list(value))
                        if repair and repair != value:
                            violations.append(
                                Violation(
                                    diagnosis="list format",
                                    table=alias,
                                    column=c.label,
                                    row=index + 1,
                                    value=value,
                                    extended_diagnosis='list items should be separated by ";" and end with ";"',
                                    repair=repair,
                                )
                            )
            return violations

        self.list_format = list_format


        # HI ADDITION: report NA in a mandatory column, so the observatory can check it; empty cells stay "missing value" (#32)
        def na_in_mandatory_column(data_model: DataModel) -> List[Violation]:
            violations = []
            for alias in self.aliases_observatory + self.aliases_sampling + self.aliases_measured:
                table = data_model[alias]
                for c in table.schema.columns:
                    if c.nullable or c.label not in table.columns:
                        continue
                    for index, value in table[c.label].items():
                        if value == data_model.na_literal:
                            violations.append(
                                Violation(
                                    diagnosis="NA in mandatory column",
                                    table=alias,
                                    column=c.label,
                                    row=index + 1,
                                    value=value,
                                    extended_diagnosis=f"{c.label} is mandatory; please check that NA is correct",
                                )
                            )
            return violations

        self.na_in_mandatory_column = na_in_mandatory_column

        
        
        def envo(column, aliases):
            def fn(data_model: DataModel) -> List[Violation]:
                violations = []
                for alias in aliases:
                    df = data_model[alias]
                    prefix = schema_base_uri(df, column, ENVO_PREFIX)  # HI FIX: prefix from the schema's BaseURI, or the default (#16)
                    for index, row in df.iterrows():
                        envo = row[column]
                        if not data_model.isna(envo):
                            
                            try:
                                # HI FIX: read each term with parse_envo_term; it also accepts [ENVO_code] and URLs (#16)
                                parsed = [parse_envo_term(term, prefix) for term in split_list(envo)]
                                accession_numbers = [code for code, _ in parsed]
                                if not accession_numbers or None in accession_numbers:
                                    raise AssertionError
                                # HI FIX: write the URLs as a list ending with ";" (#6, #17)
                                repair = join_list([f"{prefix}{an}" for an in accession_numbers])
                                violations.append(
                                    Violation(
                                        diagnosis="envo term error",
                                        table=alias,
                                        column=column,
                                        row=index + 1,
                                        value=envo,
                                        extended_diagnosis="envo term should be a list of URIs",
                                        repair=repair,
                                    )
                                )
                                # HI ADDITION: [ENVO_code] is repaired, but reported as a warning so the observatory can fix it (#16)
                                if not all(as_agreed for _, as_agreed in parsed):
                                    violations.append(
                                        Violation(
                                            diagnosis="envo term format",
                                            table=alias,
                                            column=column,
                                            row=index + 1,
                                            value=envo,
                                            extended_diagnosis="write ENVO terms as term [ENVO:code], not [ENVO_code]",
                                        )
                                    )
                            except (ValueError, IndexError, AssertionError):
                                violations.append(
                                    Violation(
                                        diagnosis="envo term error",
                                        table=alias,
                                        column=column,
                                        row=index + 1,
                                        value=envo,
                                        extended_diagnosis="envo term should be a list of URIs",
                                    )
                                )
                return violations
            return fn
    
        self.env_broad_biome = envo("env_broad_biome", aliases=self.aliases_observatory)
        self.env_local = envo("env_local", aliases=self.aliases_observatory)
        self.env_material = envo("env_material", aliases=self.aliases_sampling)

        # HI FIX: check both size_frac columns for > and < (#8)
        def size_frac_gt_lt(data_model: DataModel) -> List[Violation]:
            violations = []
            for alias_sampling in self.aliases_sampling:
                df = data_model[alias_sampling]
                for index, row in df.iterrows():
                    for column in ["size_frac_low", "size_frac_up"]:
                        value = row[column]
                        if data_model.isna(value):
                            continue
                        if ">" in value or "<" in value:
                            violations.append(
                                Violation(
                                    diagnosis="illegal character",
                                    table=alias_sampling,
                                    column=column,
                                    row=index + 1,
                                    value=value,
                                    extended_diagnosis=f"{column} must not contain `>` or `<`",
                                ),
                            )
            return violations

        self.size_frac_gt_lt = size_frac_gt_lt

        # HI ADDITION: flag size_frac_low greater than size_frac_up; skip NA and non-numbers (#8)
        def size_frac_low_above_up(data_model: DataModel) -> List[Violation]:
            violations = []
            for alias_sampling in self.aliases_sampling:
                df = data_model[alias_sampling]
                for index, row in df.iterrows():
                    low = safe_float(row["size_frac_low"])
                    up = safe_float(row["size_frac_up"])
                    if low is None or up is None:
                        continue
                    if low > up:
                        violations.append(
                            Violation(
                                diagnosis="illegal size fraction",
                                table=alias_sampling,
                                column="size_frac_low",
                                row=index + 1,
                                value=row["size_frac_low"],
                                extended_diagnosis=f"size_frac_low ({row['size_frac_low']}) must not be greater than size_frac_up ({row['size_frac_up']})",
                            ),
                        )
            return violations

        self.size_frac_low_above_up = size_frac_low_above_up


class SedimentRuleArray:
    """
    rules exclusive to sediment
    """
    def __init__(self):
        self.aliases_measured = ["sm"]
        self.aliases_observatory = ["so"]
        self.aliases_sampling = ["ss"]
        self.comm_samp = rf.membership("comm_samp", ["micro", "meio", "macro", "blank"], self.aliases_sampling)


class WaterRuleArray:
    """
    rules exclusive to water
    """
    def __init__(self):
        self.aliases_measured = ["wm"]
        self.aliases_observatory = ["wo"]
        self.aliases_sampling = ["ws"]
        ...


def generate_rules(habitat):
    assert habitat in ("all", "sediment", "water")
    
    if habitat == "sediment":
        rule_arrays = [CommonRuleArray(habitat), SedimentRuleArray()]
    if habitat == "water":
        rule_arrays = [CommonRuleArray(habitat), WaterRuleArray()]
    if habitat == "all":
        rule_arrays = [CommonRuleArray(habitat), SedimentRuleArray(), WaterRuleArray()]

    rules = []
    for array in rule_arrays:
        for name, value in getmembers(array, isfunction):
            if not name.startswith("__"):
                rules.append(Rule(value, name))

    return rules
