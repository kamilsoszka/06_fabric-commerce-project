# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import sempy.fabric as fabric

print("=== WORKSPACE ID ===")
print(fabric.get_workspace_id())

print("\n=== MODELE W WORKSPACE ===")
ds = fabric.list_datasets()
for _, r in ds.iterrows():
    print(r.to_dict())

print("\n=== RAPORTY W WORKSPACE ===")
reps = fabric.list_reports()
if reps.empty:
    print("Brak raportów w tym workspace.")
else:
    for _, r in reps.iterrows():
        print(r[["Name", "Format", "Id"]].to_dict())

commerce_ds = ds[ds["Dataset Name"].str.contains("Commerce", case=False, na=False)]
model_name = commerce_ds.iloc[0]["Dataset Name"] if not commerce_ds.empty else ds.iloc[0]["Dataset Name"]

print(f"\n=== DANE W MODELU: {model_name} ===")
print("Lata:", fabric.evaluate_dax(
    model_name,
    'EVALUATE SUMMARIZECOLUMNS(dim_date[year], "Revenue", [Total Revenue], "Orders", [Total Orders]) ORDER BY dim_date[year]'
).to_dict(orient="records"))

print("Przykładowe year_month:", fabric.evaluate_dax(
    model_name,
    "EVALUATE TOPN(5, VALUES(dim_date[year_month]), dim_date[year_month], ASC)"
).to_dict(orient="records"))

print("Order status:", fabric.evaluate_dax(
    model_name,
    'EVALUATE SUMMARIZECOLUMNS(fact_sales[order_status], "Orders", [Total Orders])'
).to_dict(orient="records"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import hashlib
import json
import sempy.fabric as fabric

# ==============================================================================
# KONFIGURACJA
# ==============================================================================
REPORT_NAME = "CommerceSalesReport"
MODEL_NAME = "CommerceSemanticModel"

ws_id = fabric.get_workspace_id()
ws_name = fabric.resolve_workspace_name(ws_id)
client = fabric.FabricRestClient()

ds_df = fabric.list_datasets(workspace=ws_id)
model_id = ds_df.loc[ds_df["Dataset Name"] == MODEL_NAME, "Dataset ID"].iloc[0]

def encode_json(obj: dict) -> str:
    raw = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
    return base64.b64encode(raw).decode("utf-8")

# ==============================================================================
# 1. SCHEMATY PBIR, POŁĄCZENIE DO MODELU I MOTYWY (100% STANDALONE)
# ==============================================================================
SCHEMA_PBIR = "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json"
SCHEMA_VERSION = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json"
SCHEMA_REPORT = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.4.0/schema.json"
SCHEMA_PAGES = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json"
SCHEMA_PAGE = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json"
SCHEMA_VISUAL = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.15.0/schema.json"

definition_pbir = {
    "$schema": SCHEMA_PBIR,
    "version": "4.0",
    "datasetReference": {
        "byConnection": {
            "connectionString": (
                f'Data Source=powerbi://api.powerbi.com/v1.0/myorg/{ws_name};'
                f'initial catalog="{MODEL_NAME}";'
                f'integrated security=ClaimsToken;'
                f'semanticmodelid={model_id}'
            )
        }
    },
}

version_json = {
    "$schema": SCHEMA_VERSION,
    "version": "2.0.0",
}

BASE_THEME_NAME = "CY25SU12"
BASE_THEME_PATH = f"StaticResources/SharedResources/BaseThemes/{BASE_THEME_NAME}.json"
base_theme_json = {
    "name": BASE_THEME_NAME,
    "dataColors": ["#118DFF", "#12239E", "#E66C37", "#6B007B", "#E044A7", "#744EC2", "#D9B300", "#D64550"],
    "background": "#FFFFFF",
    "foreground": "#252423",
    "tableAccent": "#118DFF",
}

CUSTOM_THEME_FILENAME = "CommerceExecutiveDark_v1.json"
custom_theme = {
    "name": "CommerceExecutiveDark_v1",
    "dataColors": [
        "#38BDF8",  # Electric Cyan
        "#818CF8",  # Soft Indigo
        "#34D399",  # Emerald
        "#FBBF24",  # Amber
        "#FB7185",  # Rose
        "#A78BFA",  # Violet
        "#2DD4BF",  # Teal
        "#F472B6",  # Pink
    ],
    "background": "#0B1120",
    "foreground": "#F8FAFC",
    "firstLevelElements": "#F8FAFC",
    "secondLevelElements": "#CBD5E1",
    "thirdLevelElements": "#334155",
    "fourthLevelElements": "#475569",
    "secondaryBackground": "#1E293B",
    "tableAccent": "#38BDF8",
    "good": "#34D399",
    "neutral": "#FBBF24",
    "bad": "#FB7185",
    "textClasses": {
        "callout": {"fontSize": 23, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "header": {"fontSize": 10, "fontFace": "Segoe UI Semibold", "color": "#E2E8F0"},
        "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": "#CBD5E1"},
    },
    "visualStyles": {
        "page": {
            "*": {
                "background": [{"color": {"solid": {"color": "#0B1120"}}, "transparency": 0}],
                "outspace": [{"color": {"solid": {"color": "#070B14"}}, "transparency": 0}],
            }
        },
        "*": {
            "*": {
                "background": [{"color": {"solid": {"color": "#131C31"}}, "transparency": 0}],
                "border": [{"show": True, "color": {"solid": {"color": "#1E293B"}}, "radius": 10}],
                "title": [
                    {
                        "show": True,
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "fontSize": 11,
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
                "subTitle": [{"show": False}],
                "categoryAxis": [
                    {
                        "show": True,
                        "labelColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "gridlineShow": False,
                        "showAxisTitle": False,
                    }
                ],
                "valueAxis": [
                    {
                        "show": True,
                        "labelColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "gridlineShow": True,
                        "gridlineColor": {"solid": {"color": "#1E293B"}},
                        "showAxisTitle": False,
                    }
                ],
                "legend": [
                    {
                        "show": True,
                        "position": "Top",
                        "labelColor": {"solid": {"color": "#E2E8F0"}},
                        "fontSize": 10,
                    }
                ],
                "labels": [
                    {
                        "show": True,
                        "color": {"solid": {"color": "#F1F5F9"}},
                        "fontSize": 9,
                    }
                ],
                "visualHeader": [
                    {
                        "background": {"solid": {"color": "#1E293B"}},
                        "foreground": {"solid": {"color": "#CBD5E1"}},
                        "transparency": 0,
                    }
                ],
            }
        },
        "slicer": {
            "*": {
                "items": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "background": {"solid": {"color": "#1E293B"}},
                        "textSize": 10,
                    }
                ],
                "header": [
                    {
                        "fontColor": {"solid": {"color": "#94A3B8"}},
                        "textSize": 9,
                    }
                ],
            }
        },
        "cardVisual": {
            "*": {
                "background": [{"show": False}],
                "border": [{"show": False}],
                "title": [{"show": False}],
                "subTitle": [{"show": False}],
            }
        },
        "pieChart": {
            "*": {
                "legend": [{"show": True, "position": "RightCenter", "labelColor": {"solid": {"color": "#E2E8F0"}}, "fontSize": 10}],
                "labels": [{"show": True, "labelStyle": "Data value, percent of total", "color": {"solid": {"color": "#F8FAFC"}}, "fontSize": 9}],
            }
        },
        "pivotTable": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#1E293B"}},
                        "outlineColor": {"solid": {"color": "#334155"}},
                        "textSize": 9,
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    }
                ],
                "rowHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#E2E8F0"}},
                        "backColor": {"solid": {"color": "#131C31"}},
                        "fontSize": 9,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#F8FAFC"}},
                        "backColorPrimary": {"solid": {"color": "#131C31"}},
                        "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                        "backColorSecondary": {"solid": {"color": "#0F172A"}},
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
        "tableEx": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#1E293B"}},
                        "outlineColor": {"solid": {"color": "#334155"}},
                        "textSize": 10,
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 10,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#F8FAFC"}},
                        "backColorPrimary": {"solid": {"color": "#131C31"}},
                        "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                        "backColorSecondary": {"solid": {"color": "#0F172A"}},
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
    },
}

report_json = {
    "$schema": SCHEMA_REPORT,
    "themeCollection": {
        "baseTheme": {
            "name": BASE_THEME_NAME,
            "reportVersionAtImport": {"visual": "2.15.0", "report": "3.4.0", "page": "2.3.1"},
            "type": "SharedResources",
        },
        "customTheme": {
            "name": CUSTOM_THEME_FILENAME,
            "reportVersionAtImport": {"visual": "2.15.0", "report": "3.4.0", "page": "2.3.1"},
            "type": "RegisteredResources",
        },
    },
    "objects": {
        "section": [{"properties": {"verticalAlignment": {"expr": {"Literal": {"Value": "'Top'"}}}}}],
        "outspacePane": [{"properties": {"expanded": {"expr": {"Literal": {"Value": "false"}}}}}],
    },
    "resourcePackages": [
        {
            "name": "SharedResources",
            "type": "SharedResources",
            "items": [
                {
                    "name": BASE_THEME_NAME,
                    "path": f"BaseThemes/{BASE_THEME_NAME}.json",
                    "type": "BaseTheme",
                }
            ],
        },
        {
            "name": "RegisteredResources",
            "type": "RegisteredResources",
            "items": [
                {
                    "name": CUSTOM_THEME_FILENAME,
                    "path": CUSTOM_THEME_FILENAME,
                    "type": "CustomTheme",
                }
            ],
        },
    ],
    "settings": {
        "useStylableVisualContainerHeader": True,
        "exportDataMode": "AllowSummarized",
        "defaultDrillFilterOtherVisuals": True,
        "allowChangeFilterTypes": True,
        "useEnhancedTooltips": True,
        "useDefaultAggregateDisplayName": True,
    },
}

# Domyślna selekcja slicera dim_date[year] = 2025
DEFAULT_YEAR_FILTER = {
    "filter": {
        "Version": 2,
        "From": [{"Name": "d", "Entity": "dim_date", "Type": 0}],
        "Where": [
            {
                "Condition": {
                    "In": {
                        "Expressions": [
                            {"Column": {"Expression": {"SourceRef": {"Source": "d"}}, "Property": "year"}}
                        ],
                        "Values": [[{"Literal": {"Value": "2025L"}}]],
                    }
                }
            }
        ],
    }
}

# ==============================================================================
# 2. HELPERY DO BUDOWANIA PBIR
# ==============================================================================
def uid(seed: str) -> str:
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:20]

def lit(val: str) -> dict:
    return {"expr": {"Literal": {"Value": val}}}

def col_proj(entity: str, prop: str, active: bool | None = None) -> dict:
    p = {
        "field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if active is not None:
        p["active"] = active
    return p

def msr_proj(prop: str, entity: str = "_Measures") -> dict:
    return {
        "field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }

def sort_by_msr(prop: str, direction: str = "Descending", entity: str = "_Measures") -> dict:
    return {"sort": [{"field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}, "direction": direction}]}

def sort_by_col(entity: str, prop: str, direction: str = "Ascending") -> dict:
    return {"sort": [{"field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}, "direction": direction}]}

def vco_title(text: str | None = None, show: bool = True) -> dict:
    base = {"subTitle": [{"properties": {"show": lit("false")}}]}
    if not show:
        base["title"] = [{"properties": {"show": lit("false")}}]
    else:
        base["title"] = [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{text}'"),
                    "fontColor": {"solid": {"color": lit("'#F8FAFC'")}},
                    "fontSize": lit("11D"),
                    "fontFamily": lit("'Segoe UI Semibold'"),
                }
            }
        ]
    return base

def make_header_textbox(page_key: str, title: str, subtitle: str) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_header"),
        "position": {"x": 20, "y": 14, "z": 0, "height": 52, "width": 780, "tabOrder": 0},
        "visual": {
            "visualType": "textbox",
            "objects": {
                "general": [
                    {
                        "properties": {
                            "paragraphs": [
                                {
                                    "textRuns": [
                                        {
                                            "value": title,
                                            "textStyle": {"fontFamily": "Segoe UI Semibold", "fontSize": "18px", "color": "#F8FAFC"},
                                        }
                                    ],
                                    "horizontalTextAlignment": "left",
                                },
                                {
                                    "textRuns": [
                                        {
                                            "value": subtitle,
                                            "textStyle": {"fontFamily": "Segoe UI", "fontSize": "11px", "color": "#94A3B8"},
                                        }
                                    ],
                                    "horizontalTextAlignment": "left",
                                },
                            ]
                        }
                    }
                ]
            },
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                "padding": [{"properties": {"top": lit("2D"), "bottom": lit("0D"), "left": lit("2D"), "right": lit("0D")}}],
            },
        },
    }

def make_page_nav(page_key: str) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_pagenav"),
        "position": {"x": 20, "y": 72, "z": 1, "height": 34, "width": 1240, "tabOrder": 1},
        "visual": {
            "visualType": "pageNavigator",
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                **vco_title(show=False),
            },
        },
    }

def make_slicer(page_key: str, idx: int, entity: str, prop: str, x: int, sync_group: str, default_filter: dict | None = None) -> dict:
    objects = {
        "data": [{"properties": {"mode": lit("'Dropdown'")}}],
        "header": [{"properties": {"show": lit("true"), "fontColor": {"solid": {"color": lit("'#94A3B8'")}}, "textSize": lit("9D")}}],
    }
    if default_filter is not None:
        objects["general"] = [{"properties": {"filter": default_filter}}]
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_slicer_{idx}_{entity}_{prop}"),
        "position": {"x": x, "y": 14, "z": 2 + idx, "height": 52, "width": 214, "tabOrder": 2 + idx},
        "visual": {
            "visualType": "slicer",
            "query": {"queryState": {"Values": {"projections": [col_proj(entity, prop, active=True)]}}},
            "syncGroup": {"groupName": sync_group, "fieldChanges": True, "filterChanges": True},
            "objects": objects,
            "visualContainerObjects": {
                **vco_title(show=False),
                "padding": [{"properties": {"top": lit("2D"), "bottom": lit("2D"), "left": lit("10D"), "right": lit("10D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }

def make_kpi_card(page_key: str, idx: int, measure: str, x: int, w: int) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_kpi_{idx}_{measure}"),
        "position": {"x": x, "y": 116, "z": 10 + idx, "height": 94, "width": w, "tabOrder": 10 + idx},
        "visual": {
            "visualType": "cardVisual",
            "query": {"queryState": {"Data": {"projections": [msr_proj(measure)]}}},
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                **vco_title(show=False),
                "padding": [{"properties": {"top": lit("0D"), "bottom": lit("0D"), "left": lit("0D"), "right": lit("0D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }

def kpi_row(page_key: str, measures: list[str]) -> list[dict]:
    n = len(measures)
    gap = 12
    total_w = 1240
    card_w = (total_w - gap * (n - 1)) // n
    return [make_kpi_card(page_key, i, m, 20 + i * (card_w + gap), card_w) for i, m in enumerate(measures)]

def make_chart(
    page_key: str,
    key: str,
    visual_type: str,
    title: str,
    query_state: dict,
    x: int,
    y: int,
    w: int,
    h: int,
    z: int,
    sort_def: dict | None = None,
    hide_labels: bool = False,
) -> dict:
    query_obj = {"queryState": query_state}
    if sort_def:
        query_obj["sortDefinition"] = sort_def
    vis_obj = {
        "visualType": visual_type,
        "query": query_obj,
        "visualContainerObjects": {
            **vco_title(title, show=True),
            "padding": [{"properties": {"top": lit("8D"), "bottom": lit("8D"), "left": lit("10D"), "right": lit("10D")}}],
        },
        "drillFilterOtherVisuals": True,
    }
    if hide_labels:
        vis_obj["objects"] = {"labels": [{"properties": {"show": lit("false")}}]}
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_{key}"),
        "position": {"x": x, "y": y, "z": z, "height": h, "width": w, "tabOrder": z},
        "visual": vis_obj,
    }

# ==============================================================================
# 3. UKŁAD 5 STRON (SIATKA 1280x720, MARGINES 20px)
# ==============================================================================
pages_spec = []

# --- STRONA 1: Overview ---
p1 = "p1_overview"
pages_spec.append((p1, "01 | Overview", [
    make_header_textbox(p1, "Commerce Executive Analytics — Overview", "Revenue, gross margin, order volume & category performance across Direct Lake gold layer"),
    make_slicer(p1, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p1, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p1),
    *kpi_row(p1, ["Total Revenue", "Gross Margin", "Gross Margin %", "Total Orders", "Average Order Value"]),
    make_chart(
        p1, "combo_daily", "lineClusteredColumnComboChart",
        "Daily Revenue vs Running Total",
        {
            "Category": {"projections": [col_proj("dim_date", "full_date", active=True)]},
            "Y": {"projections": [msr_proj("Total Revenue")]},
            "Y2": {"projections": [msr_proj("Revenue Running Total")]},
        },
        20, 224, 738, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
    ),
    make_chart(
        p1, "bar_category", "clusteredBarChart",
        "Revenue by Product Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        774, 224, 486, 232, 21,
        sort_by_msr("Total Revenue", "Descending"),
    ),
    make_chart(
        p1, "bar_company", "clusteredBarChart",
        "Top Companies by Revenue",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        20, 470, 612, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
    make_chart(
        p1, "pie_color", "pieChart",
        "Revenue Share by Product Color",
        {"Category": {"projections": [col_proj("dim_product", "product_color", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        648, 470, 612, 230, 23,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 2: Time & Trends ---
p2 = "p2_time"
pages_spec.append((p2, "02 | Time & Trends", [
    make_header_textbox(p2, "Time & Order Cadence Analytics", "YTD accumulation, weekday demand patterns, weekend split & date hierarchy matrix"),
    make_slicer(p2, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p2, 2, "dim_date", "month_name", 1046, "SyncMonth"),
    make_page_nav(p2),
    *kpi_row(p2, ["Revenue YTD", "Total Quantity", "Total Order Lines", "Avg Lines per Order"]),
    make_chart(
        p2, "area_running", "areaChart",
        "Cumulative Revenue (Running Total)",
        {"Category": {"projections": [col_proj("dim_date", "full_date", active=True)]}, "Y": {"projections": [msr_proj("Revenue Running Total")]}},
        20, 224, 612, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
    ),
    make_chart(
        p2, "col_weekday", "clusteredColumnChart",
        "Revenue by Day of Week",
        {"Category": {"projections": [col_proj("dim_date", "day_of_week_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        648, 224, 612, 232, 21,
        sort_by_col("dim_date", "day_of_week_name", "Ascending"),
    ),
    make_chart(
        p2, "matrix_time", "pivotTable",
        "Monthly & Daily Performance Matrix (click + to expand)",
        {
            "Columns": {"projections": []},
            "Rows": {"projections": [col_proj("dim_date", "year_month", active=True), col_proj("dim_date", "full_date", active=False)]},
            "Values": {"projections": [msr_proj("Total Revenue"), msr_proj("Total Cost"), msr_proj("Gross Margin"), msr_proj("Gross Margin %"), msr_proj("Total Orders")]},
        },
        20, 470, 738, 230, 22,
        sort_by_col("dim_date", "year_month", "Ascending"),
    ),
    make_chart(
        p2, "pie_weekend", "pieChart",
        "Weekday vs Weekend Revenue",
        {"Category": {"projections": [col_proj("dim_date", "is_weekend", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        774, 470, 486, 230, 23,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 3: Products & Margin ---
p3 = "p3_products"
pages_spec.append((p3, "03 | Products & Margin", [
    make_header_textbox(p3, "Product Portfolio & Profitability", "Category margin contribution, cost structure & full SCD Type 2 product ranking"),
    make_slicer(p3, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p3, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p3),
    *kpi_row(p3, ["Gross Margin", "Gross Margin %", "Total Cost", "Active Products"]),
    make_chart(
        p3, "bar_cat_margin", "clusteredBarChart",
        "Gross Margin ($) by Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Gross Margin")]}},
        20, 224, 612, 232, 20,
        sort_by_msr("Gross Margin", "Descending"),
    ),
    make_chart(
        p3, "bar_cat_margin_pct", "clusteredBarChart",
        "Gross Margin % by Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Gross Margin %")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Gross Margin %", "Descending"),
    ),
    make_chart(
        p3, "table_products", "tableEx",
        "Top Products Profitability & Ranking",
        {
            "Values": {
                "projections": [
                    msr_proj("Product Rank"),
                    col_proj("dim_product", "product_name"),
                    col_proj("dim_product", "product_category_name"),
                    col_proj("dim_product", "product_color"),
                    msr_proj("Total Revenue"),
                    msr_proj("Gross Margin"),
                    msr_proj("Gross Margin %"),
                    msr_proj("Total Quantity"),
                ]
            }
        },
        20, 470, 1240, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 4: Customers & Discounts ---
p4 = "p4_customers"
pages_spec.append((p4, "04 | Customers & Discounts", [
    make_header_textbox(p4, "Customers & Discount Governance", "B2B customer lifetime value, gross-to-net discount leakage & customer ranking"),
    make_slicer(p4, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p4, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p4),
    *kpi_row(p4, ["Active Customers", "Revenue per Customer", "Total Discount Amount", "Discount Rate %"]),
    make_chart(
        p4, "bar_gross_vs_net", "clusteredBarChart",
        "Gross Sales Before Discount vs Net Revenue",
        {
            "Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]},
            "Y": {"projections": [msr_proj("Gross Sales Before Discount"), msr_proj("Total Revenue")]},
        },
        20, 224, 612, 232, 20,
        sort_by_msr("Total Revenue", "Descending"),
        hide_labels=True,
    ),
    make_chart(
        p4, "bar_discount_company", "clusteredBarChart",
        "Total Discount Amount by Company",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Total Discount Amount")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Total Discount Amount", "Descending"),
    ),
    make_chart(
        p4, "table_customers", "tableEx",
        "Customer Value & Profitability Ranking",
        {
            "Values": {
                "projections": [
                    msr_proj("Customer Rank"),
                    col_proj("dim_customer", "customer_name"),
                    col_proj("dim_customer", "company_name"),
                    msr_proj("Total Orders"),
                    msr_proj("Total Revenue"),
                    msr_proj("Gross Margin"),
                    msr_proj("Discount Rate %"),
                ]
            }
        },
        20, 470, 1240, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 5: Delivery & Logistics ---
p5 = "p5_delivery"
pages_spec.append((p5, "05 | Delivery & Logistics", [
    make_header_textbox(p5, "Delivery & Fulfillment SLA", "Order vs due vs ship date revenue via role-playing date relationships & on-time SLA"),
    make_slicer(p5, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p5, 2, "fact_sales", "order_status", 1046, "SyncStatus"),
    make_page_nav(p5),
    *kpi_row(p5, ["Shipped Date Revenue", "Due Date Revenue", "On-Time Delivery %", "Late Shipments"]),
    make_chart(
        p5, "col_dates_compare", "clusteredColumnChart",
        "Order vs Due vs Shipped Revenue by Date",
        {
            "Category": {"projections": [col_proj("dim_date", "full_date", active=True)]},
            "Y": {"projections": [msr_proj("Total Revenue"), msr_proj("Due Date Revenue"), msr_proj("Shipped Date Revenue")]},
        },
        20, 224, 612, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
    ),
    make_chart(
        p5, "bar_shipped_company", "clusteredBarChart",
        "Shipped Orders by Company",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Shipped Orders")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Shipped Orders", "Descending"),
    ),
    make_chart(
        p5, "col_otd_cat", "clusteredColumnChart",
        "On-Time Delivery % by Product Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("On-Time Delivery %")]}},
        20, 470, 612, 230, 22,
        sort_by_msr("On-Time Delivery %", "Descending"),
    ),
    make_chart(
        p5, "table_sla", "tableEx",
        "Fulfillment SLA by Company",
        {
            "Values": {
                "projections": [
                    col_proj("dim_customer", "company_name"),
                    msr_proj("Shipped Orders"),
                    msr_proj("On-Time Delivery %"),
                    msr_proj("Late Shipments"),
                ]
            }
        },
        648, 470, 612, 230, 23,
        sort_by_msr("Shipped Orders", "Descending"),
    ),
]))

# ==============================================================================
# 4. ZŁOŻENIE PLIKÓW PBIR I PUBLIKACJA DO FABRIC
# ==============================================================================
parts = [
    {"path": "definition.pbir", "payload": encode_json(definition_pbir), "payloadType": "InlineBase64"},
    {"path": "definition/version.json", "payload": encode_json(version_json), "payloadType": "InlineBase64"},
    {"path": BASE_THEME_PATH, "payload": encode_json(base_theme_json), "payloadType": "InlineBase64"},
    {"path": f"StaticResources/RegisteredResources/{CUSTOM_THEME_FILENAME}", "payload": encode_json(custom_theme), "payloadType": "InlineBase64"},
    {"path": "definition/report.json", "payload": encode_json(report_json), "payloadType": "InlineBase64"},
]

page_order = []
for p_key, p_title, p_visuals in pages_spec:
    p_id = uid(p_key)
    page_order.append(p_id)
    parts.append({
        "path": f"definition/pages/{p_id}/page.json",
        "payload": encode_json({
            "$schema": SCHEMA_PAGE,
            "name": p_id,
            "displayName": p_title,
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
        }),
        "payloadType": "InlineBase64",
    })
    for vis in p_visuals:
        parts.append({
            "path": f"definition/pages/{p_id}/visuals/{vis['name']}/visual.json",
            "payload": encode_json(vis),
            "payloadType": "InlineBase64",
        })

parts.append({
    "path": "definition/pages/pages.json",
    "payload": encode_json({"$schema": SCHEMA_PAGES, "pageOrder": page_order, "activePageName": page_order[0]}),
    "payloadType": "InlineBase64",
})

existing = fabric.list_reports(workspace=ws_id)
existing_match = existing[existing["Name"] == REPORT_NAME]

if existing_match.empty:
    resp = client.post(
        f"/v1/workspaces/{ws_id}/reports",
        json={
            "displayName": REPORT_NAME,
            "description": "5-page Direct Lake PBIR analytics report over CommerceSemanticModel",
            "definition": {"parts": parts},
        },
        lro_wait=True,
    )
    created = resp.json() if resp.text else {}
    new_id = created.get("id") or fabric.list_reports(workspace=ws_id).loc[
        lambda d: d["Name"] == REPORT_NAME, "Id"
    ].iloc[0]
    print(f"✅ Utworzono raport '{REPORT_NAME}' (ID: {new_id})")
else:
    new_id = existing_match["Id"].iloc[0]
    client.post(
        f"/v1/workspaces/{ws_id}/reports/{new_id}/updateDefinition",
        json={"definition": {"parts": parts}},
        lro_wait=True,
    )
    print(f"✅ Zaktualizowano raport '{REPORT_NAME}' (ID: {new_id})")

print(f"\n🔗 Otwórz raport: https://app.fabric.microsoft.com/groups/{ws_id}/reports/{new_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import hashlib
import json
import sempy.fabric as fabric

# ==============================================================================
# KONFIGURACJA
# ==============================================================================
REPORT_NAME = "CommerceSalesReport"
MODEL_NAME = "CommerceSemanticModel"

ws_id = fabric.get_workspace_id()
ws_name = fabric.resolve_workspace_name(ws_id)
client = fabric.FabricRestClient()

ds_df = fabric.list_datasets(workspace=ws_id)
model_id = ds_df.loc[ds_df["Dataset Name"] == MODEL_NAME, "Dataset ID"].iloc[0]

def encode_json(obj: dict) -> str:
    raw = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
    return base64.b64encode(raw).decode("utf-8")

# ==============================================================================
# 1. SCHEMATY PBIR, POŁĄCZENIE DO MODELU I MOTYWY (100% STANDALONE)
# ==============================================================================
SCHEMA_PBIR = "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json"
SCHEMA_VERSION = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json"
SCHEMA_REPORT = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.4.0/schema.json"
SCHEMA_PAGES = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json"
SCHEMA_PAGE = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json"
SCHEMA_VISUAL = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.15.0/schema.json"

definition_pbir = {
    "$schema": SCHEMA_PBIR,
    "version": "4.0",
    "datasetReference": {
        "byConnection": {
            "connectionString": (
                f'Data Source=powerbi://api.powerbi.com/v1.0/myorg/{ws_name};'
                f'initial catalog="{MODEL_NAME}";'
                f'integrated security=ClaimsToken;'
                f'semanticmodelid={model_id}'
            )
        }
    },
}

version_json = {
    "$schema": SCHEMA_VERSION,
    "version": "2.0.0",
}

BASE_THEME_NAME = "CY25SU12"
BASE_THEME_PATH = f"StaticResources/SharedResources/BaseThemes/{BASE_THEME_NAME}.json"
base_theme_json = {
    "name": BASE_THEME_NAME,
    "dataColors": ["#118DFF", "#12239E", "#E66C37", "#6B007B", "#E044A7", "#744EC2", "#D9B300", "#D64550"],
    "background": "#FFFFFF",
    "foreground": "#252423",
    "tableAccent": "#118DFF",
}

CUSTOM_THEME_FILENAME = "CommerceExecutiveDark_v1.json"
custom_theme = {
    "name": "CommerceExecutiveDark_v1",
    "dataColors": [
        "#38BDF8",  # Electric Cyan
        "#818CF8",  # Soft Indigo
        "#34D399",  # Emerald
        "#FBBF24",  # Amber
        "#FB7185",  # Rose
        "#A78BFA",  # Violet
        "#2DD4BF",  # Teal
        "#F472B6",  # Pink
    ],
    "background": "#0B1120",
    "foreground": "#F8FAFC",
    "firstLevelElements": "#F8FAFC",
    "secondLevelElements": "#CBD5E1",
    "thirdLevelElements": "#334155",
    "fourthLevelElements": "#475569",
    "secondaryBackground": "#1E293B",
    "tableAccent": "#38BDF8",
    "good": "#34D399",
    "neutral": "#FBBF24",
    "bad": "#FB7185",
    "textClasses": {
        "callout": {"fontSize": 23, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "header": {"fontSize": 10, "fontFace": "Segoe UI Semibold", "color": "#E2E8F0"},
        "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": "#CBD5E1"},
    },
    "visualStyles": {
        "page": {
            "*": {
                "background": [{"color": {"solid": {"color": "#0B1120"}}, "transparency": 0}],
                "outspace": [{"color": {"solid": {"color": "#070B14"}}, "transparency": 0}],
            }
        },
        "*": {
            "*": {
                "background": [{"color": {"solid": {"color": "#131C31"}}, "transparency": 0}],
                "border": [{"show": True, "color": {"solid": {"color": "#1E293B"}}, "radius": 10}],
                "title": [
                    {
                        "show": True,
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "fontSize": 11,
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
                "subTitle": [{"show": False}],
                "categoryAxis": [
                    {
                        "show": True,
                        "labelColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "gridlineShow": False,
                        "showAxisTitle": False,
                    }
                ],
                "valueAxis": [
                    {
                        "show": True,
                        "labelColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "gridlineShow": True,
                        "gridlineColor": {"solid": {"color": "#293548"}},
                        "showAxisTitle": False,
                    }
                ],
                "legend": [
                    {
                        "show": True,
                        "position": "Top",
                        "labelColor": {"solid": {"color": "#E2E8F0"}},
                        "fontSize": 10,
                    }
                ],
                "labels": [
                    {
                        "show": True,
                        "color": {"solid": {"color": "#F1F5F9"}},
                        "fontSize": 9,
                    }
                ],
                "visualHeader": [
                    {
                        "background": {"solid": {"color": "#1E293B"}},
                        "foreground": {"solid": {"color": "#CBD5E1"}},
                        "transparency": 0,
                    }
                ],
            }
        },
        "pageNavigator": {
            "*": {
                "background": [{"show": False}],
                "border": [{"show": False}],
                "title": [{"show": False}],
                "subTitle": [{"show": False}],
                "visualHeader": [{"show": False}],
                "shape": [
                    {
                        "$id": "default",
                        "tileShape": "rectangleRounded",
                        "roundEdge": 6,
                    }
                ],
                "fill": [
                    {"show": True},
                    {"$id": "default", "fillColor": {"solid": {"color": "#131C31"}}, "transparency": 0},
                    {"$id": "hover", "fillColor": {"solid": {"color": "#1E293B"}}, "transparency": 0},
                    {"$id": "pressed", "fillColor": {"solid": {"color": "#0F2942"}}, "transparency": 0},
                    {"$id": "selected", "fillColor": {"solid": {"color": "#0F2942"}}, "transparency": 0},
                ],
                "outline": [
                    {"show": True},
                    {"$id": "default", "lineColor": {"solid": {"color": "#1E293B"}}, "weight": 1, "transparency": 0},
                    {"$id": "hover", "lineColor": {"solid": {"color": "#38BDF8"}}, "weight": 1, "transparency": 40},
                    {"$id": "pressed", "lineColor": {"solid": {"color": "#38BDF8"}}, "weight": 1, "transparency": 0},
                    {"$id": "selected", "lineColor": {"solid": {"color": "#38BDF8"}}, "weight": 1.5, "transparency": 0},
                ],
                "text": [
                    {"show": True},
                    {
                        "$id": "default",
                        "fontColor": {"solid": {"color": "#94A3B8"}},
                        "fontFamily": "Segoe UI",
                        "fontSize": 9,
                        "bold": False,
                    },
                    {
                        "$id": "hover",
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    },
                    {
                        "$id": "pressed",
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    },
                    {
                        "$id": "selected",
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                        "bold": True,
                    },
                ],
            }
        },
        "slicer": {
            "*": {
                "items": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "background": {"solid": {"color": "#1E293B"}},
                        "textSize": 10,
                    }
                ],
                "header": [
                    {
                        "fontColor": {"solid": {"color": "#94A3B8"}},
                        "textSize": 9,
                    }
                ],
            }
        },
        "cardVisual": {
            "*": {
                "background": [{"show": False}],
                "border": [{"show": False}],
                "title": [{"show": False}],
                "subTitle": [{"show": False}],
            }
        },
        "pieChart": {
            "*": {
                "legend": [{"show": True, "position": "RightCenter", "labelColor": {"solid": {"color": "#E2E8F0"}}, "fontSize": 10}],
                "labels": [{"show": True, "labelStyle": "Data value, percent of total", "color": {"solid": {"color": "#F8FAFC"}}, "fontSize": 9}],
            }
        },
        "pivotTable": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#1E293B"}},
                        "outlineColor": {"solid": {"color": "#334155"}},
                        "textSize": 9,
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    }
                ],
                "rowHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#E2E8F0"}},
                        "backColor": {"solid": {"color": "#131C31"}},
                        "fontSize": 9,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#F8FAFC"}},
                        "backColorPrimary": {"solid": {"color": "#131C31"}},
                        "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                        "backColorSecondary": {"solid": {"color": "#0F172A"}},
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
        "tableEx": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#1E293B"}},
                        "outlineColor": {"solid": {"color": "#334155"}},
                        "textSize": 10,
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 10,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#F8FAFC"}},
                        "backColorPrimary": {"solid": {"color": "#131C31"}},
                        "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                        "backColorSecondary": {"solid": {"color": "#0F172A"}},
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
    },
}

report_json = {
    "$schema": SCHEMA_REPORT,
    "themeCollection": {
        "baseTheme": {
            "name": BASE_THEME_NAME,
            "reportVersionAtImport": {"visual": "2.15.0", "report": "3.4.0", "page": "2.3.1"},
            "type": "SharedResources",
        },
        "customTheme": {
            "name": CUSTOM_THEME_FILENAME,
            "reportVersionAtImport": {"visual": "2.15.0", "report": "3.4.0", "page": "2.3.1"},
            "type": "RegisteredResources",
        },
    },
    "objects": {
        "section": [{"properties": {"verticalAlignment": {"expr": {"Literal": {"Value": "'Top'"}}}}}],
        "outspacePane": [{"properties": {"expanded": {"expr": {"Literal": {"Value": "false"}}}}}],
    },
    "resourcePackages": [
        {
            "name": "SharedResources",
            "type": "SharedResources",
            "items": [
                {
                    "name": BASE_THEME_NAME,
                    "path": f"BaseThemes/{BASE_THEME_NAME}.json",
                    "type": "BaseTheme",
                }
            ],
        },
        {
            "name": "RegisteredResources",
            "type": "RegisteredResources",
            "items": [
                {
                    "name": CUSTOM_THEME_FILENAME,
                    "path": CUSTOM_THEME_FILENAME,
                    "type": "CustomTheme",
                }
            ],
        },
    ],
    "settings": {
        "useStylableVisualContainerHeader": True,
        "exportDataMode": "AllowSummarized",
        "defaultDrillFilterOtherVisuals": True,
        "allowChangeFilterTypes": True,
        "useEnhancedTooltips": True,
        "useDefaultAggregateDisplayName": True,
    },
}

# Domyślna selekcja slicera dim_date[year] = 2025
DEFAULT_YEAR_FILTER = {
    "filter": {
        "Version": 2,
        "From": [{"Name": "d", "Entity": "dim_date", "Type": 0}],
        "Where": [
            {
                "Condition": {
                    "In": {
                        "Expressions": [
                            {"Column": {"Expression": {"SourceRef": {"Source": "d"}}, "Property": "year"}}
                        ],
                        "Values": [[{"Literal": {"Value": "2025L"}}]],
                    }
                }
            }
        ],
    }
}

# ==============================================================================
# 2. HELPERY DO BUDOWANIA PBIR
# ==============================================================================
def uid(seed: str) -> str:
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:20]

def lit(val: str) -> dict:
    return {"expr": {"Literal": {"Value": val}}}

def col_proj(entity: str, prop: str, active: bool | None = None) -> dict:
    p = {
        "field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if active is not None:
        p["active"] = active
    return p

def msr_proj(prop: str, entity: str = "_Measures") -> dict:
    return {
        "field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }

def sort_by_msr(prop: str, direction: str = "Descending", entity: str = "_Measures") -> dict:
    return {"sort": [{"field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}, "direction": direction}]}

def sort_by_col(entity: str, prop: str, direction: str = "Ascending") -> dict:
    return {"sort": [{"field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}, "direction": direction}]}

def vco_title(text: str | None = None, show: bool = True) -> dict:
    base = {"subTitle": [{"properties": {"show": lit("false")}}]}
    if not show:
        base["title"] = [{"properties": {"show": lit("false")}}]
    else:
        base["title"] = [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{text}'"),
                    "fontColor": {"solid": {"color": lit("'#F8FAFC'")}},
                    "fontSize": lit("11D"),
                    "fontFamily": lit("'Segoe UI Semibold'"),
                }
            }
        ]
    return base

MARGIN_COLOR_OBJECTS = {
    "dataPoint": [
        {
            "properties": {
                "fill": {
                    "solid": {
                        "color": {
                            "expr": {
                                "Measure": {
                                    "Expression": {"SourceRef": {"Entity": "_Measures"}},
                                    "Property": "Margin Color",
                                }
                            }
                        }
                    }
                }
            }
        }
    ]
}

SINGLE_POINT_MARKERS = {
    "markers": [
        {
            "properties": {
                "show": lit("true"),
                "size": lit("6D"),
            }
        }
    ]
}

def make_header_textbox(page_key: str, title: str, subtitle: str) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_header"),
        "position": {"x": 20, "y": 14, "z": 0, "height": 52, "width": 780, "tabOrder": 0},
        "visual": {
            "visualType": "textbox",
            "objects": {
                "general": [
                    {
                        "properties": {
                            "paragraphs": [
                                {
                                    "textRuns": [
                                        {
                                            "value": title,
                                            "textStyle": {"fontFamily": "Segoe UI Semibold", "fontSize": "18px", "color": "#F8FAFC"},
                                        }
                                    ],
                                    "horizontalTextAlignment": "left",
                                },
                                {
                                    "textRuns": [
                                        {
                                            "value": subtitle,
                                            "textStyle": {"fontFamily": "Segoe UI", "fontSize": "11px", "color": "#94A3B8"},
                                        }
                                    ],
                                    "horizontalTextAlignment": "left",
                                },
                            ]
                        }
                    }
                ]
            },
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                "padding": [{"properties": {"top": lit("2D"), "bottom": lit("0D"), "left": lit("2D"), "right": lit("0D")}}],
            },
        },
    }

def make_page_nav(page_key: str) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_pagenav"),
        "position": {"x": 20, "y": 72, "z": 1, "height": 34, "width": 1240, "tabOrder": 1},
        "visual": {
            "visualType": "pageNavigator",
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                **vco_title(show=False),
            },
        },
    }

def make_slicer(page_key: str, idx: int, entity: str, prop: str, x: int, sync_group: str, default_filter: dict | None = None) -> dict:
    objects = {
        "data": [{"properties": {"mode": lit("'Dropdown'")}}],
        "header": [{"properties": {"show": lit("true"), "fontColor": {"solid": {"color": lit("'#94A3B8'")}}, "textSize": lit("9D")}}],
    }
    if default_filter is not None:
        objects["general"] = [{"properties": {"filter": default_filter}}]
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_slicer_{idx}_{entity}_{prop}"),
        "position": {"x": x, "y": 14, "z": 2 + idx, "height": 52, "width": 214, "tabOrder": 2 + idx},
        "visual": {
            "visualType": "slicer",
            "query": {"queryState": {"Values": {"projections": [col_proj(entity, prop, active=True)]}}},
            "syncGroup": {"groupName": sync_group, "fieldChanges": True, "filterChanges": True},
            "objects": objects,
            "visualContainerObjects": {
                **vco_title(show=False),
                "padding": [{"properties": {"top": lit("2D"), "bottom": lit("2D"), "left": lit("10D"), "right": lit("10D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }

def make_kpi_card(page_key: str, idx: int, measure: str, x: int, w: int) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_kpi_{idx}_{measure}"),
        "position": {"x": x, "y": 116, "z": 10 + idx, "height": 94, "width": w, "tabOrder": 10 + idx},
        "visual": {
            "visualType": "cardVisual",
            "query": {"queryState": {"Data": {"projections": [msr_proj(measure)]}}},
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                **vco_title(show=False),
                "padding": [{"properties": {"top": lit("0D"), "bottom": lit("0D"), "left": lit("0D"), "right": lit("0D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }

def kpi_row(page_key: str, measures: list[str]) -> list[dict]:
    n = len(measures)
    gap = 12
    total_w = 1240
    card_w = (total_w - gap * (n - 1)) // n
    return [make_kpi_card(page_key, i, m, 20 + i * (card_w + gap), card_w) for i, m in enumerate(measures)]

def make_chart(
    page_key: str,
    key: str,
    visual_type: str,
    title: str,
    query_state: dict,
    x: int,
    y: int,
    w: int,
    h: int,
    z: int,
    sort_def: dict | None = None,
    hide_labels: bool = False,
    extra_objects: dict | None = None,
) -> dict:
    query_obj = {"queryState": query_state}
    if sort_def:
        query_obj["sortDefinition"] = sort_def
    vis_obj = {
        "visualType": visual_type,
        "query": query_obj,
        "visualContainerObjects": {
            **vco_title(title, show=True),
            "padding": [{"properties": {"top": lit("8D"), "bottom": lit("8D"), "left": lit("10D"), "right": lit("10D")}}],
        },
        "drillFilterOtherVisuals": True,
    }
    objects = dict(extra_objects) if extra_objects else {}
    if hide_labels:
        objects["labels"] = [{"properties": {"show": lit("false")}}]
    if objects:
        vis_obj["objects"] = objects
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_{key}"),
        "position": {"x": x, "y": y, "z": z, "height": h, "width": w, "tabOrder": z},
        "visual": vis_obj,
    }

# ==============================================================================
# 3. UKŁAD 5 STRON (SIATKA 1280x720, MARGINES 20px)
# ==============================================================================
pages_spec = []

# --- STRONA 1: Overview ---
p1 = "p1_overview"
pages_spec.append((p1, "01 | Overview", [
    make_header_textbox(p1, "Commerce Executive Analytics — Overview", "Revenue, gross margin, order volume & category performance across Direct Lake gold layer"),
    make_slicer(p1, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p1, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p1),
    *kpi_row(p1, ["Total Revenue", "Gross Margin", "Gross Margin %", "Total Orders", "Average Order Value"]),
    make_chart(
        p1, "combo_daily", "lineClusteredColumnComboChart",
        "Daily Revenue vs Running Total",
        {
            "Category": {"projections": [col_proj("dim_date", "full_date", active=True)]},
            "Y": {"projections": [msr_proj("Total Revenue")]},
            "Y2": {"projections": [msr_proj("Revenue Running Total")]},
        },
        20, 224, 738, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
        extra_objects=SINGLE_POINT_MARKERS,
    ),
    make_chart(
        p1, "bar_category", "clusteredBarChart",
        "Revenue by Product Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        774, 224, 486, 232, 21,
        sort_by_msr("Total Revenue", "Descending"),
    ),
    make_chart(
        p1, "bar_company", "clusteredBarChart",
        "Top Companies by Revenue",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        20, 470, 612, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
    make_chart(
        p1, "pie_color", "pieChart",
        "Revenue Share by Product Color",
        {"Category": {"projections": [col_proj("dim_product", "product_color", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        648, 470, 612, 230, 23,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 2: Time & Trends ---
p2 = "p2_time"
pages_spec.append((p2, "02 | Time & Trends", [
    make_header_textbox(p2, "Time & Order Cadence Analytics", "YTD accumulation, weekday demand patterns, weekend split & date hierarchy matrix"),
    make_slicer(p2, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p2, 2, "dim_date", "month_name", 1046, "SyncMonth"),
    make_page_nav(p2),
    *kpi_row(p2, ["Revenue YTD", "Total Quantity", "Total Order Lines", "Avg Lines per Order"]),
    make_chart(
        p2, "area_running", "areaChart",
        "Cumulative Revenue (Running Total)",
        {"Category": {"projections": [col_proj("dim_date", "full_date", active=True)]}, "Y": {"projections": [msr_proj("Revenue Running Total")]}},
        20, 224, 612, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
        extra_objects=SINGLE_POINT_MARKERS,
    ),
    make_chart(
        p2, "col_weekday", "clusteredColumnChart",
        "Revenue by Day of Week",
        {"Category": {"projections": [col_proj("dim_date", "day_of_week_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        648, 224, 612, 232, 21,
        sort_by_col("dim_date", "day_of_week_name", "Ascending"),
    ),
    make_chart(
        p2, "matrix_time", "pivotTable",
        "Monthly & Daily Performance Matrix (click + to expand)",
        {
            "Columns": {"projections": []},
            "Rows": {"projections": [col_proj("dim_date", "year_month", active=True), col_proj("dim_date", "full_date", active=False)]},
            "Values": {"projections": [msr_proj("Total Revenue"), msr_proj("Total Cost"), msr_proj("Gross Margin"), msr_proj("Gross Margin %"), msr_proj("Total Orders")]},
        },
        20, 470, 738, 230, 22,
        sort_by_col("dim_date", "year_month", "Ascending"),
    ),
    make_chart(
        p2, "pie_weekend", "pieChart",
        "Weekday vs Weekend Revenue",
        {"Category": {"projections": [col_proj("dim_date", "is_weekend", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        774, 470, 486, 230, 23,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 3: Products & Margin ---
p3 = "p3_products"
pages_spec.append((p3, "03 | Products & Margin", [
    make_header_textbox(p3, "Product Portfolio & Profitability", "Category margin contribution, cost structure & full SCD Type 2 product ranking"),
    make_slicer(p3, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p3, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p3),
    *kpi_row(p3, ["Gross Margin", "Gross Margin %", "Total Cost", "Active Products"]),
    make_chart(
        p3, "bar_cat_margin", "clusteredBarChart",
        "Gross Margin ($) by Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Gross Margin")]}},
        20, 224, 612, 232, 20,
        sort_by_msr("Gross Margin", "Descending"),
        extra_objects=MARGIN_COLOR_OBJECTS,
    ),
    make_chart(
        p3, "bar_cat_margin_pct", "clusteredBarChart",
        "Gross Margin % by Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Gross Margin %")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Gross Margin %", "Descending"),
        extra_objects=MARGIN_COLOR_OBJECTS,
    ),
    make_chart(
        p3, "table_products", "tableEx",
        "Top Products Profitability & Ranking",
        {
            "Values": {
                "projections": [
                    msr_proj("Product Rank"),
                    col_proj("dim_product", "product_name"),
                    col_proj("dim_product", "product_category_name"),
                    col_proj("dim_product", "product_color"),
                    msr_proj("Total Revenue"),
                    msr_proj("Gross Margin"),
                    msr_proj("Gross Margin %"),
                    msr_proj("Total Quantity"),
                ]
            }
        },
        20, 470, 1240, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 4: Customers & Discounts ---
p4 = "p4_customers"
pages_spec.append((p4, "04 | Customers & Discounts", [
    make_header_textbox(p4, "Customers & Discount Governance", "B2B customer lifetime value, gross-to-net discount leakage & customer ranking"),
    make_slicer(p4, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p4, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p4),
    *kpi_row(p4, ["Active Customers", "Revenue per Customer", "Total Discount Amount", "Discount Rate %"]),
    make_chart(
        p4, "bar_gross_vs_net", "clusteredBarChart",
        "Gross Sales Before Discount vs Net Revenue",
        {
            "Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]},
            "Y": {"projections": [msr_proj("Gross Sales Before Discount"), msr_proj("Total Revenue")]},
        },
        20, 224, 612, 232, 20,
        sort_by_msr("Total Revenue", "Descending"),
        hide_labels=True,
    ),
    make_chart(
        p4, "bar_discount_company", "clusteredBarChart",
        "Total Discount Amount by Company",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Total Discount Amount")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Total Discount Amount", "Descending"),
    ),
    make_chart(
        p4, "table_customers", "tableEx",
        "Customer Value & Profitability Ranking",
        {
            "Values": {
                "projections": [
                    msr_proj("Customer Rank"),
                    col_proj("dim_customer", "customer_name"),
                    col_proj("dim_customer", "company_name"),
                    msr_proj("Total Orders"),
                    msr_proj("Total Revenue"),
                    msr_proj("Gross Margin"),
                    msr_proj("Discount Rate %"),
                ]
            }
        },
        20, 470, 1240, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 5: Delivery & Logistics ---
p5 = "p5_delivery"
pages_spec.append((p5, "05 | Delivery & Logistics", [
    make_header_textbox(p5, "Delivery & Fulfillment SLA", "Order vs due vs ship date revenue via role-playing date relationships & on-time SLA"),
    make_slicer(p5, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p5, 2, "fact_sales", "order_status", 1046, "SyncStatus"),
    make_page_nav(p5),
    *kpi_row(p5, ["Shipped Date Revenue", "Due Date Revenue", "On-Time Delivery %", "Late Shipments"]),
    make_chart(
        p5, "col_dates_compare", "clusteredColumnChart",
        "Order vs Due vs Shipped Revenue by Date",
        {
            "Category": {"projections": [col_proj("dim_date", "full_date", active=True)]},
            "Y": {"projections": [msr_proj("Total Revenue"), msr_proj("Due Date Revenue"), msr_proj("Shipped Date Revenue")]},
        },
        20, 224, 612, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
    ),
    make_chart(
        p5, "bar_shipped_company", "clusteredBarChart",
        "Shipped Orders by Company",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Shipped Orders")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Shipped Orders", "Descending"),
    ),
    make_chart(
        p5, "col_otd_cat", "clusteredColumnChart",
        "On-Time Delivery % by Product Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("On-Time Delivery %")]}},
        20, 470, 612, 230, 22,
        sort_by_msr("On-Time Delivery %", "Descending"),
    ),
    make_chart(
        p5, "table_sla", "tableEx",
        "Fulfillment SLA by Company",
        {
            "Values": {
                "projections": [
                    col_proj("dim_customer", "company_name"),
                    msr_proj("Shipped Orders"),
                    msr_proj("On-Time Delivery %"),
                    msr_proj("Late Shipments"),
                ]
            }
        },
        648, 470, 612, 230, 23,
        sort_by_msr("Shipped Orders", "Descending"),
    ),
]))

# ==============================================================================
# 4. ZŁOŻENIE PLIKÓW PBIR I PUBLIKACJA DO FABRIC
# ==============================================================================
parts = [
    {"path": "definition.pbir", "payload": encode_json(definition_pbir), "payloadType": "InlineBase64"},
    {"path": "definition/version.json", "payload": encode_json(version_json), "payloadType": "InlineBase64"},
    {"path": BASE_THEME_PATH, "payload": encode_json(base_theme_json), "payloadType": "InlineBase64"},
    {"path": f"StaticResources/RegisteredResources/{CUSTOM_THEME_FILENAME}", "payload": encode_json(custom_theme), "payloadType": "InlineBase64"},
    {"path": "definition/report.json", "payload": encode_json(report_json), "payloadType": "InlineBase64"},
]

page_order = []
for p_key, p_title, p_visuals in pages_spec:
    p_id = uid(p_key)
    page_order.append(p_id)
    parts.append({
        "path": f"definition/pages/{p_id}/page.json",
        "payload": encode_json({
            "$schema": SCHEMA_PAGE,
            "name": p_id,
            "displayName": p_title,
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
        }),
        "payloadType": "InlineBase64",
    })
    for vis in p_visuals:
        parts.append({
            "path": f"definition/pages/{p_id}/visuals/{vis['name']}/visual.json",
            "payload": encode_json(vis),
            "payloadType": "InlineBase64",
        })

parts.append({
    "path": "definition/pages/pages.json",
    "payload": encode_json({"$schema": SCHEMA_PAGES, "pageOrder": page_order, "activePageName": page_order[0]}),
    "payloadType": "InlineBase64",
})

existing = fabric.list_reports(workspace=ws_id)
existing_match = existing[existing["Name"] == REPORT_NAME]

if existing_match.empty:
    resp = client.post(
        f"/v1/workspaces/{ws_id}/reports",
        json={
            "displayName": REPORT_NAME,
            "description": "5-page Direct Lake PBIR analytics report over CommerceSemanticModel",
            "definition": {"parts": parts},
        },
        lro_wait=True,
    )
    created = resp.json() if resp.text else {}
    new_id = created.get("id") or fabric.list_reports(workspace=ws_id).loc[
        lambda d: d["Name"] == REPORT_NAME, "Id"
    ].iloc[0]
    print(f"✅ Utworzono raport '{REPORT_NAME}' (ID: {new_id})")
else:
    new_id = existing_match["Id"].iloc[0]
    client.post(
        f"/v1/workspaces/{ws_id}/reports/{new_id}/updateDefinition",
        json={"definition": {"parts": parts}},
        lro_wait=True,
    )
    print(f"✅ Zaktualizowano raport '{REPORT_NAME}' (ID: {new_id})")

print(f"\n🔗 Otwórz raport: https://app.fabric.microsoft.com/groups/{ws_id}/reports/{new_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import hashlib
import json
import sempy.fabric as fabric

# ==============================================================================
# KONFIGURACJA
# ==============================================================================
REPORT_NAME = "CommerceSalesReport"
MODEL_NAME = "CommerceSemanticModel"

ws_id = fabric.get_workspace_id()
ws_name = fabric.resolve_workspace_name(ws_id)
client = fabric.FabricRestClient()

ds_df = fabric.list_datasets(workspace=ws_id)
model_id = ds_df.loc[ds_df["Dataset Name"] == MODEL_NAME, "Dataset ID"].iloc[0]

def encode_json(obj: dict) -> str:
    raw = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
    return base64.b64encode(raw).decode("utf-8")

# ==============================================================================
# 1. SCHEMATY PBIR, POŁĄCZENIE DO MODELU I MOTYWY (100% STANDALONE)
# ==============================================================================
SCHEMA_PBIR = "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json"
SCHEMA_VERSION = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json"
SCHEMA_REPORT = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.4.0/schema.json"
SCHEMA_PAGES = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json"
SCHEMA_PAGE = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json"
SCHEMA_VISUAL = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.15.0/schema.json"

definition_pbir = {
    "$schema": SCHEMA_PBIR,
    "version": "4.0",
    "datasetReference": {
        "byConnection": {
            "connectionString": (
                f'Data Source=powerbi://api.powerbi.com/v1.0/myorg/{ws_name};'
                f'initial catalog="{MODEL_NAME}";'
                f'integrated security=ClaimsToken;'
                f'semanticmodelid={model_id}'
            )
        }
    },
}

version_json = {
    "$schema": SCHEMA_VERSION,
    "version": "2.0.0",
}

BASE_THEME_NAME = "CY25SU12"
BASE_THEME_PATH = f"StaticResources/SharedResources/BaseThemes/{BASE_THEME_NAME}.json"
base_theme_json = {
    "name": BASE_THEME_NAME,
    "dataColors": ["#118DFF", "#12239E", "#E66C37", "#6B007B", "#E044A7", "#744EC2", "#D9B300", "#D64550"],
    "background": "#FFFFFF",
    "foreground": "#252423",
    "tableAccent": "#118DFF",
}

CUSTOM_THEME_FILENAME = "CommerceExecutiveDark_v1.json"
custom_theme = {
    "name": "CommerceExecutiveDark_v1",
    "dataColors": [
        "#38BDF8",  # Electric Cyan
        "#818CF8",  # Soft Indigo
        "#34D399",  # Emerald
        "#FBBF24",  # Amber
        "#FB7185",  # Rose
        "#A78BFA",  # Violet
        "#2DD4BF",  # Teal
        "#F472B6",  # Pink
    ],
    "background": "#0B1120",
    "foreground": "#F8FAFC",
    "firstLevelElements": "#F8FAFC",
    "secondLevelElements": "#CBD5E1",
    "thirdLevelElements": "#334155",
    "fourthLevelElements": "#475569",
    "secondaryBackground": "#1E293B",
    "tableAccent": "#38BDF8",
    "good": "#34D399",
    "neutral": "#FBBF24",
    "bad": "#FB7185",
    "textClasses": {
        "callout": {"fontSize": 23, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "header": {"fontSize": 10, "fontFace": "Segoe UI Semibold", "color": "#E2E8F0"},
        "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": "#CBD5E1"},
    },
    "visualStyles": {
        "page": {
            "*": {
                "background": [{"color": {"solid": {"color": "#0B1120"}}, "transparency": 0}],
                "outspace": [{"color": {"solid": {"color": "#070B14"}}, "transparency": 0}],
            }
        },
        "*": {
            "*": {
                "background": [{"color": {"solid": {"color": "#131C31"}}, "transparency": 0}],
                "border": [{"show": True, "color": {"solid": {"color": "#1E293B"}}, "radius": 10}],
                "title": [
                    {
                        "show": True,
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "fontSize": 11,
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
                "subTitle": [{"show": False}],
                "categoryAxis": [
                    {
                        "show": True,
                        "labelColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "gridlineShow": False,
                        "showAxisTitle": False,
                    }
                ],
                "valueAxis": [
                    {
                        "show": True,
                        "labelColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "gridlineShow": True,
                        "gridlineColor": {"solid": {"color": "#293548"}},
                        "showAxisTitle": False,
                    }
                ],
                "legend": [
                    {
                        "show": True,
                        "position": "Top",
                        "labelColor": {"solid": {"color": "#E2E8F0"}},
                        "fontSize": 10,
                    }
                ],
                "labels": [
                    {
                        "show": True,
                        "color": {"solid": {"color": "#F1F5F9"}},
                        "fontSize": 9,
                    }
                ],
                "visualHeader": [
                    {
                        "background": {"solid": {"color": "#1E293B"}},
                        "foreground": {"solid": {"color": "#CBD5E1"}},
                        "transparency": 0,
                    }
                ],
            }
        },
        "pageNavigator": {
            "*": {
                "background": [{"show": False}],
                "border": [{"show": False}],
                "title": [{"show": False}],
                "subTitle": [{"show": False}],
                "visualHeader": [{"show": False}],
                "shape": [
                    {
                        "$id": "default",
                        "tileShape": "rectangleRounded",
                        "roundEdge": 6,
                    }
                ],
                "fill": [
                    {"show": True},
                    {"$id": "default", "fillColor": {"solid": {"color": "#131C31"}}, "transparency": 0},
                    {"$id": "hover", "fillColor": {"solid": {"color": "#1E293B"}}, "transparency": 0},
                    {"$id": "pressed", "fillColor": {"solid": {"color": "#0F2942"}}, "transparency": 0},
                    {"$id": "selected", "fillColor": {"solid": {"color": "#0F2942"}}, "transparency": 0},
                ],
                "outline": [
                    {"show": True},
                    {"$id": "default", "lineColor": {"solid": {"color": "#1E293B"}}, "weight": 1, "transparency": 0},
                    {"$id": "hover", "lineColor": {"solid": {"color": "#38BDF8"}}, "weight": 1, "transparency": 40},
                    {"$id": "pressed", "lineColor": {"solid": {"color": "#38BDF8"}}, "weight": 1, "transparency": 0},
                    {"$id": "selected", "lineColor": {"solid": {"color": "#38BDF8"}}, "weight": 1.5, "transparency": 0},
                ],
                "text": [
                    {"show": True},
                    {
                        "$id": "default",
                        "fontColor": {"solid": {"color": "#94A3B8"}},
                        "fontFamily": "Segoe UI",
                        "fontSize": 9,
                        "bold": False,
                    },
                    {
                        "$id": "hover",
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    },
                    {
                        "$id": "pressed",
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    },
                    {
                        "$id": "selected",
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                        "bold": True,
                    },
                ],
            }
        },
        "slicer": {
            "*": {
                "items": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "background": {"solid": {"color": "#1E293B"}},
                        "textSize": 10,
                    }
                ],
                "header": [
                    {
                        "fontColor": {"solid": {"color": "#94A3B8"}},
                        "textSize": 9,
                    }
                ],
            }
        },
        "cardVisual": {
            "*": {
                "background": [{"show": False}],
                "border": [{"show": False}],
                "title": [{"show": False}],
                "subTitle": [{"show": False}],
            }
        },
        "pieChart": {
            "*": {
                "legend": [{"show": True, "position": "RightCenter", "labelColor": {"solid": {"color": "#E2E8F0"}}, "fontSize": 10}],
                "labels": [{"show": True, "labelStyle": "Data value, percent of total", "color": {"solid": {"color": "#F8FAFC"}}, "fontSize": 9}],
            }
        },
        "pivotTable": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#1E293B"}},
                        "outlineColor": {"solid": {"color": "#334155"}},
                        "textSize": 9,
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    }
                ],
                "rowHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#E2E8F0"}},
                        "backColor": {"solid": {"color": "#131C31"}},
                        "fontSize": 9,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#F8FAFC"}},
                        "backColorPrimary": {"solid": {"color": "#131C31"}},
                        "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                        "backColorSecondary": {"solid": {"color": "#0F172A"}},
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
        "tableEx": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#1E293B"}},
                        "outlineColor": {"solid": {"color": "#334155"}},
                        "textSize": 10,
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#F8FAFC"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 10,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#F8FAFC"}},
                        "backColorPrimary": {"solid": {"color": "#131C31"}},
                        "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                        "backColorSecondary": {"solid": {"color": "#0F172A"}},
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#38BDF8"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
    },
}

report_json = {
    "$schema": SCHEMA_REPORT,
    "themeCollection": {
        "baseTheme": {
            "name": BASE_THEME_NAME,
            "reportVersionAtImport": {"visual": "2.15.0", "report": "3.4.0", "page": "2.3.1"},
            "type": "SharedResources",
        },
        "customTheme": {
            "name": CUSTOM_THEME_FILENAME,
            "reportVersionAtImport": {"visual": "2.15.0", "report": "3.4.0", "page": "2.3.1"},
            "type": "RegisteredResources",
        },
    },
    "objects": {
        "section": [{"properties": {"verticalAlignment": {"expr": {"Literal": {"Value": "'Top'"}}}}}],
        "outspacePane": [{"properties": {"expanded": {"expr": {"Literal": {"Value": "false"}}}}}],
    },
    "resourcePackages": [
        {
            "name": "SharedResources",
            "type": "SharedResources",
            "items": [
                {
                    "name": BASE_THEME_NAME,
                    "path": f"BaseThemes/{BASE_THEME_NAME}.json",
                    "type": "BaseTheme",
                }
            ],
        },
        {
            "name": "RegisteredResources",
            "type": "RegisteredResources",
            "items": [
                {
                    "name": CUSTOM_THEME_FILENAME,
                    "path": CUSTOM_THEME_FILENAME,
                    "type": "CustomTheme",
                }
            ],
        },
    ],
    "settings": {
        "useStylableVisualContainerHeader": True,
        "exportDataMode": "AllowSummarized",
        "defaultDrillFilterOtherVisuals": True,
        "allowChangeFilterTypes": True,
        "useEnhancedTooltips": True,
        "useDefaultAggregateDisplayName": True,
    },
}

# Domyślna selekcja slicera dim_date[year] = 2025
DEFAULT_YEAR_FILTER = {
    "filter": {
        "Version": 2,
        "From": [{"Name": "d", "Entity": "dim_date", "Type": 0}],
        "Where": [
            {
                "Condition": {
                    "In": {
                        "Expressions": [
                            {"Column": {"Expression": {"SourceRef": {"Source": "d"}}, "Property": "year"}}
                        ],
                        "Values": [[{"Literal": {"Value": "2025L"}}]],
                    }
                }
            }
        ],
    }
}

# ==============================================================================
# 2. HELPERY DO BUDOWANIA PBIR
# ==============================================================================
def uid(seed: str) -> str:
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:20]

def lit(val: str) -> dict:
    return {"expr": {"Literal": {"Value": val}}}

def col_proj(entity: str, prop: str, active: bool | None = None) -> dict:
    p = {
        "field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if active is not None:
        p["active"] = active
    return p

def msr_proj(prop: str, entity: str = "_Measures") -> dict:
    return {
        "field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }

def sort_by_msr(prop: str, direction: str = "Descending", entity: str = "_Measures") -> dict:
    return {"sort": [{"field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}, "direction": direction}]}

def sort_by_col(entity: str, prop: str, direction: str = "Ascending") -> dict:
    return {"sort": [{"field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}, "direction": direction}]}

def vco_title(text: str | None = None, show: bool = True) -> dict:
    base = {"subTitle": [{"properties": {"show": lit("false")}}]}
    if not show:
        base["title"] = [{"properties": {"show": lit("false")}}]
    else:
        base["title"] = [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{text}'"),
                    "fontColor": {"solid": {"color": lit("'#F8FAFC'")}},
                    "fontSize": lit("11D"),
                    "fontFamily": lit("'Segoe UI Semibold'"),
                }
            }
        ]
    return base

MARGIN_COLOR_OBJECTS = {
    "dataPoint": [
        {
            "properties": {
                "fill": {
                    "solid": {
                        "color": {
                            "expr": {
                                "Measure": {
                                    "Expression": {"SourceRef": {"Entity": "_Measures"}},
                                    "Property": "Margin Color",
                                }
                            }
                        }
                    }
                }
            },
            "selector": {
                "data": [
                    {
                        "dataViewWildcard": {
                            "matchingOption": 1
                        }
                    }
                ]
            },
        }
    ]
}

SINGLE_POINT_MARKERS = {
    "markers": [
        {
            "properties": {
                "show": lit("true"),
                "size": lit("6D"),
            }
        }
    ]
}

def make_header_textbox(page_key: str, title: str, subtitle: str) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_header"),
        "position": {"x": 20, "y": 14, "z": 0, "height": 52, "width": 780, "tabOrder": 0},
        "visual": {
            "visualType": "textbox",
            "objects": {
                "general": [
                    {
                        "properties": {
                            "paragraphs": [
                                {
                                    "textRuns": [
                                        {
                                            "value": title,
                                            "textStyle": {"fontFamily": "Segoe UI Semibold", "fontSize": "18px", "color": "#F8FAFC"},
                                        }
                                    ],
                                    "horizontalTextAlignment": "left",
                                },
                                {
                                    "textRuns": [
                                        {
                                            "value": subtitle,
                                            "textStyle": {"fontFamily": "Segoe UI", "fontSize": "11px", "color": "#94A3B8"},
                                        }
                                    ],
                                    "horizontalTextAlignment": "left",
                                },
                            ]
                        }
                    }
                ]
            },
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                "padding": [{"properties": {"top": lit("2D"), "bottom": lit("0D"), "left": lit("2D"), "right": lit("0D")}}],
            },
        },
    }

def make_page_nav(page_key: str) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_pagenav"),
        "position": {"x": 20, "y": 72, "z": 1, "height": 34, "width": 1240, "tabOrder": 1},
        "visual": {
            "visualType": "pageNavigator",
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                **vco_title(show=False),
            },
        },
    }

def make_slicer(page_key: str, idx: int, entity: str, prop: str, x: int, sync_group: str, default_filter: dict | None = None) -> dict:
    objects = {
        "data": [{"properties": {"mode": lit("'Dropdown'")}}],
        "header": [{"properties": {"show": lit("true"), "fontColor": {"solid": {"color": lit("'#94A3B8'")}}, "textSize": lit("9D")}}],
    }
    if default_filter is not None:
        objects["general"] = [{"properties": {"filter": default_filter}}]
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_slicer_{idx}_{entity}_{prop}"),
        "position": {"x": x, "y": 14, "z": 2 + idx, "height": 52, "width": 214, "tabOrder": 2 + idx},
        "visual": {
            "visualType": "slicer",
            "query": {"queryState": {"Values": {"projections": [col_proj(entity, prop, active=True)]}}},
            "syncGroup": {"groupName": sync_group, "fieldChanges": True, "filterChanges": True},
            "objects": objects,
            "visualContainerObjects": {
                **vco_title(show=False),
                "padding": [{"properties": {"top": lit("2D"), "bottom": lit("2D"), "left": lit("10D"), "right": lit("10D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }

def make_kpi_card(page_key: str, idx: int, measure: str, x: int, w: int) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_kpi_{idx}_{measure}"),
        "position": {"x": x, "y": 116, "z": 10 + idx, "height": 94, "width": w, "tabOrder": 10 + idx},
        "visual": {
            "visualType": "cardVisual",
            "query": {"queryState": {"Data": {"projections": [msr_proj(measure)]}}},
            "visualContainerObjects": {
                "background": [{"properties": {"show": lit("false")}}],
                "border": [{"properties": {"show": lit("false")}}],
                **vco_title(show=False),
                "padding": [{"properties": {"top": lit("0D"), "bottom": lit("0D"), "left": lit("0D"), "right": lit("0D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }

def kpi_row(page_key: str, measures: list[str]) -> list[dict]:
    n = len(measures)
    gap = 12
    total_w = 1240
    card_w = (total_w - gap * (n - 1)) // n
    return [make_kpi_card(page_key, i, m, 20 + i * (card_w + gap), card_w) for i, m in enumerate(measures)]

def make_chart(
    page_key: str,
    key: str,
    visual_type: str,
    title: str,
    query_state: dict,
    x: int,
    y: int,
    w: int,
    h: int,
    z: int,
    sort_def: dict | None = None,
    hide_labels: bool = False,
    extra_objects: dict | None = None,
) -> dict:
    query_obj = {"queryState": query_state}
    if sort_def:
        query_obj["sortDefinition"] = sort_def
    vis_obj = {
        "visualType": visual_type,
        "query": query_obj,
        "visualContainerObjects": {
            **vco_title(title, show=True),
            "padding": [{"properties": {"top": lit("8D"), "bottom": lit("8D"), "left": lit("10D"), "right": lit("10D")}}],
        },
        "drillFilterOtherVisuals": True,
    }
    objects = dict(extra_objects) if extra_objects else {}
    if hide_labels:
        objects["labels"] = [{"properties": {"show": lit("false")}}]
    if objects:
        vis_obj["objects"] = objects
    return {
        "$schema": SCHEMA_VISUAL,
        "name": uid(f"{page_key}_{key}"),
        "position": {"x": x, "y": y, "z": z, "height": h, "width": w, "tabOrder": z},
        "visual": vis_obj,
    }

# ==============================================================================
# 3. UKŁAD 5 STRON (SIATKA 1280x720, MARGINES 20px)
# ==============================================================================
pages_spec = []

# --- STRONA 1: Overview ---
p1 = "p1_overview"
pages_spec.append((p1, "01 | Overview", [
    make_header_textbox(p1, "Commerce Executive Analytics — Overview", "Revenue, gross margin, order volume & category performance across Direct Lake gold layer"),
    make_slicer(p1, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p1, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p1),
    *kpi_row(p1, ["Total Revenue", "Gross Margin", "Gross Margin %", "Total Orders", "Average Order Value"]),
    make_chart(
        p1, "combo_daily", "lineClusteredColumnComboChart",
        "Daily Revenue vs Running Total",
        {
            "Category": {"projections": [col_proj("dim_date", "full_date", active=True)]},
            "Y": {"projections": [msr_proj("Total Revenue")]},
            "Y2": {"projections": [msr_proj("Revenue Running Total")]},
        },
        20, 224, 738, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
        extra_objects=SINGLE_POINT_MARKERS,
    ),
    make_chart(
        p1, "bar_category", "clusteredBarChart",
        "Revenue by Product Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        774, 224, 486, 232, 21,
        sort_by_msr("Total Revenue", "Descending"),
    ),
    make_chart(
        p1, "bar_company", "clusteredBarChart",
        "Top Companies by Revenue",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        20, 470, 612, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
    make_chart(
        p1, "pie_color", "pieChart",
        "Revenue Share by Product Color",
        {"Category": {"projections": [col_proj("dim_product", "product_color", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        648, 470, 612, 230, 23,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 2: Time & Trends ---
p2 = "p2_time"
pages_spec.append((p2, "02 | Time & Trends", [
    make_header_textbox(p2, "Time & Order Cadence Analytics", "YTD accumulation, weekday demand patterns, weekend split & date hierarchy matrix"),
    make_slicer(p2, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p2, 2, "dim_date", "month_name", 1046, "SyncMonth"),
    make_page_nav(p2),
    *kpi_row(p2, ["Revenue YTD", "Total Quantity", "Total Order Lines", "Avg Lines per Order"]),
    make_chart(
        p2, "area_running", "areaChart",
        "Cumulative Revenue (Running Total)",
        {"Category": {"projections": [col_proj("dim_date", "full_date", active=True)]}, "Y": {"projections": [msr_proj("Revenue Running Total")]}},
        20, 224, 612, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
        extra_objects=SINGLE_POINT_MARKERS,
    ),
    make_chart(
        p2, "col_weekday", "clusteredColumnChart",
        "Revenue by Day of Week",
        {"Category": {"projections": [col_proj("dim_date", "day_of_week_name", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        648, 224, 612, 232, 21,
        sort_by_col("dim_date", "day_of_week_name", "Ascending"),
    ),
    make_chart(
        p2, "matrix_time", "pivotTable",
        "Monthly & Daily Performance Matrix (click + to expand)",
        {
            "Columns": {"projections": []},
            "Rows": {"projections": [col_proj("dim_date", "year_month", active=True), col_proj("dim_date", "full_date", active=False)]},
            "Values": {"projections": [msr_proj("Total Revenue"), msr_proj("Total Cost"), msr_proj("Gross Margin"), msr_proj("Gross Margin %"), msr_proj("Total Orders")]},
        },
        20, 470, 738, 230, 22,
        sort_by_col("dim_date", "year_month", "Ascending"),
    ),
    make_chart(
        p2, "pie_weekend", "pieChart",
        "Weekday vs Weekend Revenue",
        {"Category": {"projections": [col_proj("dim_date", "is_weekend", active=True)]}, "Y": {"projections": [msr_proj("Total Revenue")]}},
        774, 470, 486, 230, 23,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 3: Products & Margin ---
p3 = "p3_products"
pages_spec.append((p3, "03 | Products & Margin", [
    make_header_textbox(p3, "Product Portfolio & Profitability", "Category margin contribution, cost structure & full SCD Type 2 product ranking"),
    make_slicer(p3, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p3, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p3),
    *kpi_row(p3, ["Gross Margin", "Gross Margin %", "Total Cost", "Active Products"]),
    make_chart(
        p3, "bar_cat_margin", "clusteredBarChart",
        "Gross Margin ($) by Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Gross Margin")]}},
        20, 224, 612, 232, 20,
        sort_by_msr("Gross Margin", "Descending"),
        extra_objects=MARGIN_COLOR_OBJECTS,
    ),
    make_chart(
        p3, "bar_cat_margin_pct", "clusteredBarChart",
        "Gross Margin % by Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("Gross Margin %")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Gross Margin %", "Descending"),
        extra_objects=MARGIN_COLOR_OBJECTS,
    ),
    make_chart(
        p3, "table_products", "tableEx",
        "Top Products Profitability & Ranking",
        {
            "Values": {
                "projections": [
                    msr_proj("Product Rank"),
                    col_proj("dim_product", "product_name"),
                    col_proj("dim_product", "product_category_name"),
                    col_proj("dim_product", "product_color"),
                    msr_proj("Total Revenue"),
                    msr_proj("Gross Margin"),
                    msr_proj("Gross Margin %"),
                    msr_proj("Total Quantity"),
                ]
            }
        },
        20, 470, 1240, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 4: Customers & Discounts ---
p4 = "p4_customers"
pages_spec.append((p4, "04 | Customers & Discounts", [
    make_header_textbox(p4, "Customers & Discount Governance", "B2B customer lifetime value, gross-to-net discount leakage & customer ranking"),
    make_slicer(p4, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p4, 2, "dim_product", "product_category_name", 1046, "SyncCategory"),
    make_page_nav(p4),
    *kpi_row(p4, ["Active Customers", "Revenue per Customer", "Total Discount Amount", "Discount Rate %"]),
    make_chart(
        p4, "bar_gross_vs_net", "clusteredBarChart",
        "Gross Sales Before Discount vs Net Revenue",
        {
            "Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]},
            "Y": {"projections": [msr_proj("Gross Sales Before Discount"), msr_proj("Total Revenue")]},
        },
        20, 224, 612, 232, 20,
        sort_by_msr("Total Revenue", "Descending"),
        hide_labels=True,
    ),
    make_chart(
        p4, "bar_discount_company", "clusteredBarChart",
        "Total Discount Amount by Company",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Total Discount Amount")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Total Discount Amount", "Descending"),
    ),
    make_chart(
        p4, "table_customers", "tableEx",
        "Customer Value & Profitability Ranking",
        {
            "Values": {
                "projections": [
                    msr_proj("Customer Rank"),
                    col_proj("dim_customer", "customer_name"),
                    col_proj("dim_customer", "company_name"),
                    msr_proj("Total Orders"),
                    msr_proj("Total Revenue"),
                    msr_proj("Gross Margin"),
                    msr_proj("Discount Rate %"),
                ]
            }
        },
        20, 470, 1240, 230, 22,
        sort_by_msr("Total Revenue", "Descending"),
    ),
]))

# --- STRONA 5: Delivery & Logistics ---
p5 = "p5_delivery"
pages_spec.append((p5, "05 | Delivery & Logistics", [
    make_header_textbox(p5, "Delivery & Fulfillment SLA", "Order vs due vs ship date revenue via role-playing date relationships & on-time SLA"),
    make_slicer(p5, 1, "dim_date", "year", 816, "SyncYear", DEFAULT_YEAR_FILTER),
    make_slicer(p5, 2, "fact_sales", "order_status", 1046, "SyncStatus"),
    make_page_nav(p5),
    *kpi_row(p5, ["Shipped Date Revenue", "Due Date Revenue", "On-Time Delivery %", "Late Shipments"]),
    make_chart(
        p5, "col_dates_compare", "clusteredColumnChart",
        "Order vs Due vs Shipped Revenue by Date",
        {
            "Category": {"projections": [col_proj("dim_date", "full_date", active=True)]},
            "Y": {"projections": [msr_proj("Total Revenue"), msr_proj("Due Date Revenue"), msr_proj("Shipped Date Revenue")]},
        },
        20, 224, 612, 232, 20,
        sort_by_col("dim_date", "full_date", "Ascending"),
        hide_labels=True,
    ),
    make_chart(
        p5, "bar_shipped_company", "clusteredBarChart",
        "Shipped Orders by Company",
        {"Category": {"projections": [col_proj("dim_customer", "company_name", active=True)]}, "Y": {"projections": [msr_proj("Shipped Orders")]}},
        648, 224, 612, 232, 21,
        sort_by_msr("Shipped Orders", "Descending"),
    ),
    make_chart(
        p5, "col_otd_cat", "clusteredColumnChart",
        "On-Time Delivery % by Product Category",
        {"Category": {"projections": [col_proj("dim_product", "product_category_name", active=True)]}, "Y": {"projections": [msr_proj("On-Time Delivery %")]}},
        20, 470, 612, 230, 22,
        sort_by_msr("On-Time Delivery %", "Descending"),
    ),
    make_chart(
        p5, "table_sla", "tableEx",
        "Fulfillment SLA by Company",
        {
            "Values": {
                "projections": [
                    col_proj("dim_customer", "company_name"),
                    msr_proj("Shipped Orders"),
                    msr_proj("On-Time Delivery %"),
                    msr_proj("Late Shipments"),
                ]
            }
        },
        648, 470, 612, 230, 23,
        sort_by_msr("Shipped Orders", "Descending"),
    ),
]))

# ==============================================================================
# 4. ZŁOŻENIE PLIKÓW PBIR I PUBLIKACJA DO FABRIC
# ==============================================================================
parts = [
    {"path": "definition.pbir", "payload": encode_json(definition_pbir), "payloadType": "InlineBase64"},
    {"path": "definition/version.json", "payload": encode_json(version_json), "payloadType": "InlineBase64"},
    {"path": BASE_THEME_PATH, "payload": encode_json(base_theme_json), "payloadType": "InlineBase64"},
    {"path": f"StaticResources/RegisteredResources/{CUSTOM_THEME_FILENAME}", "payload": encode_json(custom_theme), "payloadType": "InlineBase64"},
    {"path": "definition/report.json", "payload": encode_json(report_json), "payloadType": "InlineBase64"},
]

page_order = []
for p_key, p_title, p_visuals in pages_spec:
    p_id = uid(p_key)
    page_order.append(p_id)
    parts.append({
        "path": f"definition/pages/{p_id}/page.json",
        "payload": encode_json({
            "$schema": SCHEMA_PAGE,
            "name": p_id,
            "displayName": p_title,
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
        }),
        "payloadType": "InlineBase64",
    })
    for vis in p_visuals:
        parts.append({
            "path": f"definition/pages/{p_id}/visuals/{vis['name']}/visual.json",
            "payload": encode_json(vis),
            "payloadType": "InlineBase64",
        })

parts.append({
    "path": "definition/pages/pages.json",
    "payload": encode_json({"$schema": SCHEMA_PAGES, "pageOrder": page_order, "activePageName": page_order[0]}),
    "payloadType": "InlineBase64",
})

existing = fabric.list_reports(workspace=ws_id)
existing_match = existing[existing["Name"] == REPORT_NAME]

if existing_match.empty:
    resp = client.post(
        f"/v1/workspaces/{ws_id}/reports",
        json={
            "displayName": REPORT_NAME,
            "description": "5-page Direct Lake PBIR analytics report over CommerceSemanticModel",
            "definition": {"parts": parts},
        },
        lro_wait=True,
    )
    created = resp.json() if resp.text else {}
    new_id = created.get("id") or fabric.list_reports(workspace=ws_id).loc[
        lambda d: d["Name"] == REPORT_NAME, "Id"
    ].iloc[0]
    print(f"✅ Utworzono raport '{REPORT_NAME}' (ID: {new_id})")
else:
    new_id = existing_match["Id"].iloc[0]
    client.post(
        f"/v1/workspaces/{ws_id}/reports/{new_id}/updateDefinition",
        json={"definition": {"parts": parts}},
        lro_wait=True,
    )
    print(f"✅ Zaktualizowano raport '{REPORT_NAME}' (ID: {new_id})")

print(f"\n🔗 Otwórz raport: https://app.fabric.microsoft.com/groups/{ws_id}/reports/{new_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
