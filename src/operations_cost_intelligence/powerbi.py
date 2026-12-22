"""Power BI semantic model builder: star schema, DAX measures, TMDL and PBIP.

Reads the live pipeline outputs (hourly_cost.csv, generation_mix.csv,
summary.json) and writes a Power BI project under powerbi/:

- data/ star schema CSV files (DimDate, DimTime, DimFuel, FactHourly,
  FactGenerationMix) with validated keys and foreign keys.
- OperationsCostIntelligence.pbip plus Report and SemanticModel folders
  in TMDL format, with DAX measures and single-direction relationships.
- measures.dax as a readable copy of every measure in the model.
- manifest.json with row counts, provenance and mirror metrics computed
  in Python so the DAX logic is verified without Power BI Desktop.

Honest limit: this environment has no Power BI Desktop, so the model is
structure-validated by tests and mirror metrics, not opened in Desktop.
The DataFolder parameter in the model must be set to the local
powerbi/data folder path before refresh in Power BI Desktop.
No fallback data: missing or drifting inputs raise PowerBIError.
"""
import argparse
import csv
import json
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from .errors import PowerBIError

RENEWABLE = {"wind", "solar", "hydro", "biomass"}
FUEL_GROUP = {
    "wind": "Renewable", "solar": "Renewable", "hydro": "Renewable",
    "biomass": "Renewable", "gas": "Fossil", "coal": "Fossil",
    "nuclear": "Nuclear", "imports": "Imports", "other": "Other",
}
DAYPART = [(0, "Night"), (6, "Morning"), (12, "Afternoon"), (18, "Evening")]

MEASURES = [
    ("Avg Actual Intensity", "Intensity",
     "AVERAGE ( FactHourly[ActualIntensity] )", "0.0"),
    ("Avg Forecast Intensity", "Intensity",
     "AVERAGE ( FactHourly[ForecastIntensity] )", "0.0"),
    ("Forecast MAE", "Forecast quality",
     "AVERAGEX ( FactHourly, ABS ( FactHourly[ForecastIntensity] - FactHourly[ActualIntensity] ) )", "0.00"),
    ("Forecast Bias", "Forecast quality",
     "AVERAGE ( FactHourly[ForecastError] )", "0.00"),
    ("Avg Cost Index", "Intensity",
     "AVERAGE ( FactHourly[CostIndex] )", "0.000"),
    ("Hours", "Coverage",
     "COUNTROWS ( FactHourly )", "#,##0"),
    ("High Intensity Hours", "Intensity",
     "CALCULATE ( COUNTROWS ( FactHourly ), FactHourly[ActualIntensity] >= 200 )", "#,##0"),
    ("High Intensity Share", "Intensity",
     "DIVIDE ( [High Intensity Hours], [Hours] )", "0.0%"),
    ("Avg Temperature C", "Weather",
     "AVERAGE ( FactHourly[TemperatureC] )", "0.0"),
    ("Avg Wind Speed kmh", "Weather",
     "AVERAGE ( FactHourly[WindKmh] )", "0.0"),
    ("Renewable Share %", "Generation mix",
     "DIVIDE ( CALCULATE ( SUM ( FactGenerationMix[Percent] ), DimFuel[IsRenewable] = TRUE () ), [Mix Periods] )", "0.0"),
    ("Wind Share %", "Generation mix",
     "DIVIDE ( CALCULATE ( SUM ( FactGenerationMix[Percent] ), DimFuel[Fuel] = \"wind\" ), [Mix Periods] )", "0.0"),
    ("Gas Share %", "Generation mix",
     "DIVIDE ( CALCULATE ( SUM ( FactGenerationMix[Percent] ), DimFuel[Fuel] = \"gas\" ), [Mix Periods] )", "0.0"),
    ("Mix Periods", "Generation mix",
     "DISTINCTCOUNT ( FactGenerationMix[PeriodStart] )", "#,##0"),
]

TABLES = {
    "DimDate": [("DateKey", "int64"), ("Date", "dateTime"), ("Year", "int64"),
                ("Quarter", "int64"), ("Month", "int64"), ("MonthName", "string"),
                ("Day", "int64"), ("DayName", "string"), ("IsWeekend", "boolean")],
    "DimTime": [("HourKey", "int64"), ("Hour", "int64"),
                ("HourLabel", "string"), ("Daypart", "string")],
    "DimFuel": [("FuelKey", "int64"), ("Fuel", "string"),
                ("FuelGroup", "string"), ("IsRenewable", "boolean")],
    "FactHourly": [("DateKey", "int64"), ("HourKey", "int64"),
                   ("HourStart", "dateTime"), ("ActualIntensity", "double"),
                   ("ForecastIntensity", "double"), ("ForecastError", "double"),
                   ("CostIndex", "double"), ("TemperatureC", "double"),
                   ("WindKmh", "double"), ("PrecipitationMm", "double")],
    "FactGenerationMix": [("DateKey", "int64"), ("HourKey", "int64"),
                          ("PeriodStart", "dateTime"), ("FuelKey", "int64"),
                          ("Percent", "double")],
}
CSV_FILE = {"DimDate": "dim_date.csv", "DimTime": "dim_time.csv",
            "DimFuel": "dim_fuel.csv", "FactHourly": "fact_hourly.csv",
            "FactGenerationMix": "fact_generation_mix.csv"}
RELATIONSHIPS = [
    ("FactHourly", "DateKey", "DimDate", "DateKey"),
    ("FactHourly", "HourKey", "DimTime", "HourKey"),
    ("FactGenerationMix", "DateKey", "DimDate", "DateKey"),
    ("FactGenerationMix", "HourKey", "DimTime", "HourKey"),
    ("FactGenerationMix", "FuelKey", "DimFuel", "FuelKey"),
]
M_TYPE = {"int64": "Int64.Type", "double": "type number",
          "string": "type text", "boolean": "type logical",
          "dateTime": "type datetime"}

# Overview page visuals, 1280 by 720. Each entry: name, visual type,
# x, y, width, height, query roles. A projection is ("measure", name),
# ("column", table, column, display name) or
# ("average", table, column, display name). Sort is (role, index,
# direction) or None. Schema version matches reportVersionAtImport.
VISUAL_SCHEMA = ("https://developer.microsoft.com/json-schemas/fabric/item/"
                 "report/definition/visualContainer/2.2.0/schema.json")
VISUALS = [
    ("card_avg_actual_intensity", "card", 24, 24, 296, 110,
     [("Values", [("measure", "Avg Actual Intensity")])], None),
    ("card_forecast_mae", "card", 336, 24, 296, 110,
     [("Values", [("measure", "Forecast MAE")])], None),
    ("card_renewable_share", "card", 648, 24, 296, 110,
     [("Values", [("measure", "Renewable Share %")])], None),
    ("card_high_intensity_share", "card", 960, 24, 296, 110,
     [("Values", [("measure", "High Intensity Share")])], None),
    ("line_intensity_by_date", "lineChart", 24, 150, 808, 270,
     [("Category", [("column", "DimDate", "Date", "Date")]),
      ("Y", [("measure", "Avg Actual Intensity"),
             ("measure", "Avg Forecast Intensity")])],
     ("Category", 0, "Ascending")),
    ("bar_mix_by_fuel", "clusteredBarChart", 848, 150, 408, 270,
     [("Category", [("column", "DimFuel", "Fuel", "Fuel")]),
      ("Y", [("average", "FactGenerationMix", "Percent", "Avg Mix %")])],
     ("Y", 0, "Descending")),
    ("column_intensity_by_hour", "clusteredColumnChart", 24, 436, 520, 260,
     [("Category", [("column", "DimTime", "HourLabel", "Hour")]),
      ("Y", [("measure", "Avg Actual Intensity")])],
     ("Category", 0, "Ascending")),
    ("table_daily_summary", "tableEx", 560, 436, 696, 260,
     [("Values", [("column", "DimDate", "Date", "Date"),
                  ("measure", "Avg Actual Intensity"),
                  ("measure", "Forecast MAE"),
                  ("measure", "Renewable Share %"),
                  ("measure", "High Intensity Share")])],
     ("Values", 0, "Ascending")),
]
VISUAL_ROLES = {
    "card": {"Values"},
    "lineChart": {"Category", "Y", "Series", "Tooltips"},
    "clusteredBarChart": {"Category", "Y", "Series", "Tooltips"},
    "clusteredColumnChart": {"Category", "Y", "Series", "Tooltips"},
    "tableEx": {"Values"},
}


def _projection(spec, role):
    kind = spec[0]
    if kind == "measure":
        field = {"Measure": {"Expression": {"SourceRef": {"Entity": "_Measures"}},
                             "Property": spec[1]}}
        projection = {"field": field, "queryRef": f"_Measures.{spec[1]}",
                      "nativeQueryRef": spec[1], "displayName": spec[1]}
    elif kind in ("column", "average"):
        _, table, column, display = spec
        column_field = {"Column": {
            "Expression": {"SourceRef": {"Entity": table}},
            "Property": column}}
        if kind == "average":
            field = {"Aggregation": {"Expression": column_field, "Function": 1}}
            query_ref = f"Avg({table}.{column})"
        else:
            field, query_ref = column_field, f"{table}.{column}"
        projection = {"field": field, "queryRef": query_ref,
                      "nativeQueryRef": column, "displayName": display}
    else:
        raise PowerBIError(f"unknown projection kind: {kind}")
    if role in ("Category", "Series"):
        projection["active"] = True
    return projection


def _visual_json(spec, tab_order):
    name, visual_type, x, y, width, height, roles, sort = spec
    query_state = {role: {"projections": [_projection(p, role) for p in projs]}
                   for role, projs in roles}
    query = {"queryState": query_state}
    if sort is not None:
        role, index, direction = sort
        query["sortDefinition"] = {
            "sort": [{"field": query_state[role]["projections"][index]["field"],
                      "direction": direction}],
            "isDefaultSort": True,
        }
    return {
        "$schema": VISUAL_SCHEMA,
        "name": name,
        "position": {"x": x, "y": y, "z": tab_order * 1000,
                     "width": width, "height": height, "tabOrder": tab_order},
        "visual": {
            "visualType": visual_type,
            "query": query,
            "objects": {},
            "drillFilterOtherVisuals": True,
        },
    }


def _check_field(field, visual_name):
    measure_names = {name for name, _, _, _ in MEASURES}
    if "Measure" in field:
        entity = field["Measure"]["Expression"]["SourceRef"].get("Entity")
        prop = field["Measure"].get("Property")
        if entity != "_Measures" or prop not in measure_names:
            raise PowerBIError(
                f"visual {visual_name} references unknown measure "
                f"{entity}.{prop}")
    elif "Column" in field:
        entity = field["Column"]["Expression"]["SourceRef"].get("Entity")
        prop = field["Column"].get("Property")
        columns = {name for name, _ in TABLES.get(entity, [])}
        if prop not in columns:
            raise PowerBIError(
                f"visual {visual_name} references unknown column "
                f"{entity}.{prop}")
    elif "Aggregation" in field:
        if field["Aggregation"].get("Function") not in range(9):
            raise PowerBIError(
                f"visual {visual_name} has invalid aggregation function")
        _check_field(field["Aggregation"]["Expression"], visual_name)
    else:
        raise PowerBIError(f"visual {visual_name} has unknown field shape")


def validate_report(report_dir):
    """PBIR structure check: version, page, visuals, layout, field refs.

    Structure validation only. It does not prove Power BI Desktop renders
    the report; that still needs a Desktop open and refresh.
    """
    definition = Path(report_dir) / "definition"
    for required in ("version.json", "report.json",
                     "pages/pages.json", "pages/Overview/page.json"):
        if not (definition / required).exists():
            raise PowerBIError(f"missing report definition file: {required}")
    page = json.loads(
        (definition / "pages" / "Overview" / "page.json").read_text())
    page_width, page_height = page["width"], page["height"]
    visual_files = sorted(
        (definition / "pages" / "Overview" / "visuals").glob("*/visual.json"))
    if not visual_files:
        raise PowerBIError("Overview page has no visuals")
    names, boxes = set(), []
    for path in visual_files:
        visual = json.loads(path.read_text())
        name = visual.get("name")
        if not name or name in names or name != path.parent.name:
            raise PowerBIError(f"visual name mismatch or duplicate: {path}")
        names.add(name)
        pos = visual["position"]
        if (pos["x"] < 0 or pos["y"] < 0 or pos["width"] <= 0
                or pos["height"] <= 0
                or pos["x"] + pos["width"] > page_width
                or pos["y"] + pos["height"] > page_height):
            raise PowerBIError(f"visual {name} sits outside the page")
        for other_name, ox, oy, ow, oh in boxes:
            if (pos["x"] < ox + ow and ox < pos["x"] + pos["width"]
                    and pos["y"] < oy + oh and oy < pos["y"] + pos["height"]):
                raise PowerBIError(f"visuals {name} and {other_name} overlap")
        boxes.append((name, pos["x"], pos["y"], pos["width"], pos["height"]))
        body = visual["visual"]
        allowed = VISUAL_ROLES.get(body["visualType"])
        if allowed is None:
            raise PowerBIError(
                f"visual {name} has unsupported type {body['visualType']}")
        query_state = body["query"]["queryState"]
        if not query_state or not set(query_state) <= allowed:
            raise PowerBIError(
                f"visual {name} has invalid query roles {sorted(query_state)}")
        for role, bucket in query_state.items():
            if not bucket.get("projections"):
                raise PowerBIError(f"visual {name} role {role} is empty")
            for projection in bucket["projections"]:
                _check_field(projection["field"], name)
    return True


def _read_csv(path, required):
    if not path.exists():
        raise PowerBIError(f"missing pipeline output: {path}")
    with open(path, newline="") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        raise PowerBIError(f"empty pipeline output: {path}")
    missing = [c for c in required if c not in rows[0]]
    if missing:
        raise PowerBIError(f"schema drift in {path.name}: missing {missing}")
    return rows


def _parse_dt(value):
    text = value.strip().replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError as exc:
        raise PowerBIError(f"unparseable timestamp: {value!r}") from exc


def _float(value, field, optional=False):
    if value in (None, ""):
        if optional:
            return None
        raise PowerBIError(f"missing {field}")
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise PowerBIError(f"non-numeric {field}: {value!r}") from exc


def build_star(hourly_rows, mix_rows):
    """Build star schema rows with validated keys. Pure function for tests."""
    fact_hourly, dates = [], {}
    for row in hourly_rows:
        start = _parse_dt(row["hour_start"])
        actual = _float(row["actual_intensity"], "actual_intensity", optional=True)
        forecast = _float(row["forecast_intensity"], "forecast_intensity", optional=True)
        date_key = int(start.strftime("%Y%m%d"))
        dates[date_key] = start.date()
        fact_hourly.append({
            "DateKey": date_key, "HourKey": start.hour,
            "HourStart": start.strftime("%Y-%m-%d %H:%M:%S"),
            "ActualIntensity": actual, "ForecastIntensity": forecast,
            "ForecastError": (round(forecast - actual, 4)
                              if actual is not None and forecast is not None else None),
            "CostIndex": _float(row["cost_index"], "cost_index", optional=True),
            "TemperatureC": _float(row["temperature_c"], "temperature_c", optional=True),
            "WindKmh": _float(row["wind_kmh"], "wind_kmh", optional=True),
            "PrecipitationMm": _float(row["precipitation_mm"], "precipitation_mm", optional=True),
        })
    fuels = sorted({row["fuel"] for row in mix_rows})
    fuel_key = {fuel: i + 1 for i, fuel in enumerate(fuels)}
    fact_mix = []
    for row in mix_rows:
        start = _parse_dt(row["period_start"])
        date_key = int(start.strftime("%Y%m%d"))
        dates.setdefault(date_key, start.date())
        fact_mix.append({
            "DateKey": date_key, "HourKey": start.hour,
            "PeriodStart": start.strftime("%Y-%m-%d %H:%M:%S"),
            "FuelKey": fuel_key[row["fuel"]],
            "Percent": _float(row["perc"], "perc"),
        })
    # Contiguous DimDate so time intelligence has no gaps.
    first, last = min(dates.values()), max(dates.values())
    dim_date, day = [], first
    while day <= last:
        dim_date.append({
            "DateKey": int(day.strftime("%Y%m%d")), "Date": day.isoformat(),
            "Year": day.year, "Quarter": (day.month - 1) // 3 + 1,
            "Month": day.month, "MonthName": day.strftime("%B"),
            "Day": day.day, "DayName": day.strftime("%A"),
            "IsWeekend": str(day.weekday() >= 5).lower(),
        })
        day += timedelta(days=1)
    dim_time = [{
        "HourKey": hour, "Hour": hour, "HourLabel": f"{hour:02d}:00",
        "Daypart": [name for start_h, name in DAYPART if hour >= start_h][-1],
    } for hour in range(24)]
    dim_fuel = [{
        "FuelKey": fuel_key[fuel], "Fuel": fuel,
        "FuelGroup": FUEL_GROUP.get(fuel, "Other"),
        "IsRenewable": str(fuel in RENEWABLE).lower(),
    } for fuel in fuels]
    star = {"DimDate": dim_date, "DimTime": dim_time, "DimFuel": dim_fuel,
            "FactHourly": fact_hourly, "FactGenerationMix": fact_mix}
    validate_star(star)
    return star


def validate_star(star):
    """Key uniqueness and foreign key integrity. Raises PowerBIError."""
    for table, key in [("DimDate", "DateKey"), ("DimTime", "HourKey"),
                       ("DimFuel", "FuelKey")]:
        keys = [row[key] for row in star[table]]
        if len(keys) != len(set(keys)):
            raise PowerBIError(f"duplicate {key} in {table}")
    date_keys = {row["DateKey"] for row in star["DimDate"]}
    hour_keys = {row["HourKey"] for row in star["DimTime"]}
    fuel_keys = {row["FuelKey"] for row in star["DimFuel"]}
    for fact in ("FactHourly", "FactGenerationMix"):
        for row in star[fact]:
            if row["DateKey"] not in date_keys or row["HourKey"] not in hour_keys:
                raise PowerBIError(f"orphan date or hour key in {fact}: {row}")
    for row in star["FactGenerationMix"]:
        if row["FuelKey"] not in fuel_keys:
            raise PowerBIError(f"orphan fuel key: {row}")
        if not 0 <= row["Percent"] <= 100:
            raise PowerBIError(f"percent out of range: {row}")
    # Mix percentages must sum to about 100 per period.
    totals = {}
    for row in star["FactGenerationMix"]:
        totals[row["PeriodStart"]] = totals.get(row["PeriodStart"], 0) + row["Percent"]
    bad = {p: round(t, 1) for p, t in totals.items() if not 95 <= t <= 105}
    if bad:
        raise PowerBIError(f"generation mix does not sum to 100: {list(bad.items())[:3]}")
    return True


def mirror_metrics(star):
    """Python mirror of the DAX measures, for verification without Desktop."""
    hourly, mix = star["FactHourly"], star["FactGenerationMix"]
    fuel_name = {row["FuelKey"]: row["Fuel"] for row in star["DimFuel"]}
    renewable = {row["FuelKey"] for row in star["DimFuel"]
                 if row["IsRenewable"] == "true"}

    def avg(values):
        clean = [v for v in values if v is not None]
        return round(sum(clean) / len(clean), 4) if clean else None

    return {
        "avg_actual_intensity": avg([r["ActualIntensity"] for r in hourly]),
        "avg_forecast_intensity": avg([r["ForecastIntensity"] for r in hourly]),
        "forecast_mae": avg([abs(r["ForecastError"]) for r in hourly
                             if r["ForecastError"] is not None]),
        "forecast_bias": avg([r["ForecastError"] for r in hourly]),
        "hours": len(hourly),
        "high_intensity_hours": sum(1 for r in hourly
                                    if (r["ActualIntensity"] or 0) >= 200),
        "hours_with_actual": sum(1 for r in hourly if r["ActualIntensity"] is not None),
        "renewable_share_pct": round(
            sum(r["Percent"] for r in mix if r["FuelKey"] in renewable)
            / max(1, len({r["PeriodStart"] for r in mix})), 4),
        "wind_share_pct": avg([r["Percent"] for r in mix
                               if fuel_name[r["FuelKey"]] == "wind"]),
        "gas_share_pct": avg([r["Percent"] for r in mix
                              if fuel_name[r["FuelKey"]] == "gas"]),
        "mix_periods": len({r["PeriodStart"] for r in mix}),
    }


def _tag(name):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"operations-cost-intelligence/{name}"))


def _table_tmdl(table):
    columns = TABLES[table]
    lines = [f"table {table}", f"\tlineageTag: {_tag(table)}", ""]
    for name, dtype in columns:
        lines += [f"\tcolumn {name}", f"\t\tdataType: {dtype}",
                  "\t\tsummarizeBy: none", f"\t\tsourceColumn: {name}", "",
                  "\t\tannotation SummarizationSetBy = Automatic", ""]
    types = ", ".join(f'{{"{name}", {M_TYPE[dtype]}}}' for name, dtype in columns)
    lines += [f"\tpartition {table} = m", "\t\tmode: import", "\t\tsource =",
              "\t\t\tlet",
              f'\t\t\t\tSource = Csv.Document(File.Contents(DataFolder & "\\{CSV_FILE[table]}"),'
              f'[Delimiter=",", Columns={len(columns)}, Encoding=65001, QuoteStyle=QuoteStyle.None]),',
              '\t\t\t\tPromoted = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),',
              f"\t\t\t\tTyped = Table.TransformColumnTypes(Promoted, {{{types}}})",
              "\t\t\tin", "\t\t\t\tTyped", "",
              "\t\tannotation PBI_ResultType = Table", ""]
    return "\n".join(lines)


def _measures_tmdl():
    lines = ["table _Measures", f"\tlineageTag: {_tag('_Measures')}", ""]
    for name, folder, dax, fmt in MEASURES:
        lines += [f"\tmeasure '{name}' = {dax}",
                  f"\t\tformatString: {fmt}",
                  f"\t\tdisplayFolder: {folder}",
                  f"\t\tlineageTag: {_tag('measure/' + name)}", ""]
    lines += ["\tcolumn Measure", "\t\tdataType: string",
              "\t\tisHidden", "\t\tsummarizeBy: none",
              "\t\tsourceColumn: [Measure]", "",
              "\tpartition _Measures = calculated", "\t\tmode: import",
              '\t\tsource = ROW ( "Measure", "Measures" )', ""]
    return "\n".join(lines)


def write_model(star, out_dir, provenance):
    out = Path(out_dir)
    data_dir = out / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    for table, rows in star.items():
        fields = [name for name, _ in TABLES[table]]
        with open(data_dir / CSV_FILE[table], "w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    model_dir = out / "OperationsCostIntelligence.SemanticModel"
    definition = model_dir / "definition"
    (definition / "tables").mkdir(parents=True, exist_ok=True)
    (model_dir / "definition.pbism").write_text(json.dumps(
        {"version": "4.0", "settings": {}}, indent=2))
    (definition / "database.tmdl").write_text(
        "database OperationsCostIntelligence\n\tcompatibilityLevel: 1600\n")
    refs = "\n".join(f"ref table {t}" for t in [*TABLES, "_Measures"])
    order = json.dumps(["DataFolder", *TABLES])
    (definition / "model.tmdl").write_text(
        "model Model\n\tculture: en-GB\n"
        "\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
        "\tsourceQueryCulture: en-GB\n\n"
        f"{refs}\n\n"
        f"annotation PBI_QueryOrder = {order}\n"
        "annotation __PBI_TimeIntelligenceEnabled = 1\n")
    (definition / "expressions.tmdl").write_text(
        'expression DataFolder = "C:\\\\OperationsCostIntelligence\\\\powerbi\\\\data" '
        "meta [IsParameterQuery=true, Type=\"Text\", IsParameterQueryRequired=true]\n"
        f"\tlineageTag: {_tag('DataFolder')}\n\n"
        "\tannotation PBI_ResultType = Text\n")
    for table in TABLES:
        (definition / "tables" / f"{table}.tmdl").write_text(_table_tmdl(table))
    (definition / "tables" / "_Measures.tmdl").write_text(_measures_tmdl())
    rel_lines = []
    for from_table, from_col, to_table, to_col in RELATIONSHIPS:
        rel_lines += [f"relationship {_tag(f'rel/{from_table}.{from_col}')}",
                      f"\tfromColumn: {from_table}.{from_col}",
                      f"\ttoColumn: {to_table}.{to_col}", ""]
    (definition / "relationships.tmdl").write_text("\n".join(rel_lines))
    report_dir = out / "OperationsCostIntelligence.Report"
    (report_dir / "definition" / "pages" / "Overview").mkdir(
        parents=True, exist_ok=True)
    (report_dir / "definition.pbir").write_text(json.dumps({
        "version": "4.0",
        "datasetReference": {"byPath": {
            "path": "../OperationsCostIntelligence.SemanticModel"}}}, indent=2))
    (report_dir / "definition" / "report.json").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.0.0/schema.json",
        "themeCollection": {"baseTheme": {
            "name": "CY24SU10",
            "reportVersionAtImport": {"visual": "2.2.0", "report": "3.0.0",
                                      "page": "2.3.0"},
            "type": "SharedResources"}},
        "objects": {}, "resourcePackages": [], "settings": {}}, indent=2))
    (report_dir / "definition" / "pages" / "pages.json").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
        "pageOrder": ["Overview"], "activePageName": "Overview"}, indent=2))
    (report_dir / "definition" / "pages" / "Overview" / "page.json").write_text(
        json.dumps({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.3.0/schema.json",
            "name": "Overview", "displayName": "Overview",
            "displayOption": "FitToPage", "height": 720, "width": 1280}, indent=2))
    (report_dir / "definition" / "version.json").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
        "version": "2.0.0"}, indent=2))
    visuals_dir = (report_dir / "definition" / "pages" / "Overview"
                   / "visuals")
    for tab_order, spec in enumerate(VISUALS):
        visual_dir = visuals_dir / spec[0]
        visual_dir.mkdir(parents=True, exist_ok=True)
        (visual_dir / "visual.json").write_text(
            json.dumps(_visual_json(spec, tab_order), indent=2))
    validate_report(report_dir)
    (out / "OperationsCostIntelligence.pbip").write_text(json.dumps({
        "version": "1.0",
        "artifacts": [{"report": {"path": "OperationsCostIntelligence.Report"}}],
        "settings": {"enableAutoRecovery": True}}, indent=2))
    (out / "measures.dax").write_text("\n\n".join(
        f"-- {folder}\n{name} = {dax}" for name, folder, dax, _ in MEASURES) + "\n")
    manifest = {
        "provenance": provenance,
        "row_counts": {table: len(rows) for table, rows in star.items()},
        "relationships": [f"{a}.{b} -> {c}.{d}" for a, b, c, d in RELATIONSHIPS],
        "measures": [name for name, _, _, _ in MEASURES],
        "visuals": [{"name": spec[0], "visual_type": spec[1]}
                    for spec in VISUALS],
        "mirror_metrics": mirror_metrics(star),
        "honest_limit": ("Structure-validated by tests and mirror metrics, "
                         "including Overview visuals, layout bounds and field "
                         "references. Not opened in Power BI Desktop in this "
                         "environment. Set the DataFolder parameter to the "
                         "local powerbi/data path before refresh."),
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def build(outputs_dir="outputs", out_dir="powerbi"):
    outputs = Path(outputs_dir)
    hourly = _read_csv(outputs / "hourly_cost.csv",
                       ["hour_start", "actual_intensity", "forecast_intensity",
                        "cost_index", "temperature_c", "wind_kmh",
                        "precipitation_mm"])
    mix = _read_csv(outputs / "generation_mix.csv",
                    ["period_start", "fuel", "perc"])
    summary_path = outputs / "summary.json"
    if not summary_path.exists():
        raise PowerBIError(f"missing pipeline output: {summary_path}")
    summary = json.loads(summary_path.read_text())
    provenance = {
        "pipeline_retrieved_at_utc": summary.get("retrieved_at_utc"),
        "sources": summary.get("sources"),
        "note": ("Star schema built from live pipeline outputs. Generation mix "
                 "window matches the hourly window; see README for retrieval "
                 "times when they differ."),
    }
    star = build_star(hourly, mix)
    return write_model(star, out_dir, provenance)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="operations-cost-intelligence-powerbi")
    parser.add_argument("--outputs", default="outputs")
    parser.add_argument("--out", default="powerbi")
    args = parser.parse_args(argv)
    try:
        manifest = build(outputs_dir=args.outputs, out_dir=args.out)
    except PowerBIError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
