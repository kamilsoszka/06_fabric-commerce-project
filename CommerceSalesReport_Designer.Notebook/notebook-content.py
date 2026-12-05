# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import base64
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

GET_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)

token = notebookutils.credentials.getToken("pbi")

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

response = requests.post(
    GET_DEFINITION_URL,
    headers=headers,
    timeout=60
)

print(f"Initial response status: {response.status_code}")

if response.status_code == 200:
    definition_data = response.json()

elif response.status_code == 202:
    operation_id = response.headers.get("x-ms-operation-id")
    operation_url = response.headers.get("Location")
    retry_after = int(response.headers.get("Retry-After", "5"))

    if not operation_id:
        raise RuntimeError(
            "Fabric returned HTTP 202 without x-ms-operation-id."
        )

    if not operation_url:
        operation_url = (
            f"{API_BASE_URL}/operations/{operation_id}"
        )

    result_url = (
        f"{API_BASE_URL}/operations/{operation_id}/result"
    )

    print(f"Operation ID: {operation_id}")

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        operation_status = str(
            status_data.get("status", "")
        ).lower()

        print(
            f"Attempt {attempt + 1}: "
            f"operation status = {operation_status}"
        )

        if operation_status == "succeeded":
            result_response = requests.get(
                result_url,
                headers=headers,
                timeout=60
            )

            result_response.raise_for_status()
            definition_data = result_response.json()
            break

        if operation_status in {
            "failed",
            "cancelled"
        }:
            raise RuntimeError(
                json.dumps(
                    status_data,
                    indent=2
                )
            )
    else:
        raise TimeoutError(
            "Timed out while waiting for the report definition."
        )

else:
    raise RuntimeError(
        f"Fabric API request failed.\n"
        f"Status: {response.status_code}\n"
        f"Response: {response.text}"
    )

definition = definition_data.get(
    "definition",
    definition_data
)

parts = definition.get("parts", [])

if not parts:
    print(
        json.dumps(
            definition_data,
            indent=2
        )[:5000]
    )

    raise RuntimeError(
        "The final API result did not contain definition parts."
    )

decoded_parts = {}

for part in parts:
    path = part["path"]
    payload = part.get("payload", "")
    payload_type = part.get("payloadType", "")

    if payload_type == "InlineBase64":
        padding = "=" * (-len(payload) % 4)

        decoded_parts[path] = base64.b64decode(
            payload + padding
        )
    else:
        decoded_parts[path] = payload.encode("utf-8")

json_files = []
other_files = []

for path, content in decoded_parts.items():
    if (
        path.lower().endswith(".json")
        or path.lower().endswith(".pbir")
    ):
        try:
            json.loads(content.decode("utf-8"))
            json_files.append(path)
        except (
            UnicodeDecodeError,
            json.JSONDecodeError
        ):
            other_files.append(path)
    else:
        other_files.append(path)

page_files = [
    path
    for path in json_files
    if (
        "/pages/" in path.lower()
        and path.lower().endswith("/page.json")
    )
]

visual_files = [
    path
    for path in json_files
    if (
        "/visuals/" in path.lower()
        and path.lower().endswith("/visual.json")
    )
]

print("\nREPORT DEFINITION DOWNLOADED SUCCESSFULLY")
print(f"Total definition parts: {len(parts)}")
print(f"Valid JSON/PBIR files: {len(json_files)}")
print(f"Detected report pages: {len(page_files)}")
print(f"Detected visuals: {len(visual_files)}")

print("\nDEFINITION PARTS")

for path in sorted(decoded_parts):
    print(path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

if "decoded_parts" not in globals():
    raise RuntimeError(
        "Run the report definition download cell first."
    )

visual_paths = sorted(
    path
    for path in decoded_parts
    if path.lower().endswith("/visual.json")
)

if not visual_paths:
    raise RuntimeError(
        "No visual.json files were found."
    )


def decode_json(path):
    return json.loads(
        decoded_parts[path].decode("utf-8")
    )


def find_literal_values(value):
    literals = []

    if isinstance(value, dict):
        literal = value.get("Literal")

        if isinstance(literal, dict):
            literal_value = literal.get("Value")

            if literal_value is not None:
                literals.append(str(literal_value))

        for nested_value in value.values():
            literals.extend(
                find_literal_values(nested_value)
            )

    elif isinstance(value, list):
        for nested_value in value:
            literals.extend(
                find_literal_values(nested_value)
            )

    return literals


def clean_literal(value):
    value = str(value)

    if (
        len(value) >= 2
        and value.startswith("'")
        and value.endswith("'")
    ):
        value = value[1:-1]

    return value


def get_visual_title(visual_data):
    visual = visual_data.get("visual", {})
    objects = visual.get("visualContainerObjects", {})
    title_objects = objects.get("title", [])

    for title_object in title_objects:
        properties = title_object.get("properties", {})
        text_property = properties.get("text", {})
        literals = find_literal_values(text_property)

        if literals:
            return clean_literal(literals[0])

    return "(no explicit title)"


def get_visual_type(visual_data):
    visual = visual_data.get("visual", {})

    return (
        visual.get("visualType")
        or visual_data.get("visualType")
        or "(unknown)"
    )


def get_position(visual_data):
    position = visual_data.get("position", {})

    return {
        "x": round(float(position.get("x", 0)), 2),
        "y": round(float(position.get("y", 0)), 2),
        "width": round(float(position.get("width", 0)), 2),
        "height": round(float(position.get("height", 0)), 2)
    }


def collect_projection_fields(visual_data):
    query = visual_data.get("visual", {}).get("query", {})
    query_state = query.get("queryState", {})
    fields = []

    for role_name, role_data in query_state.items():
        projections = role_data.get("projections", [])

        for projection in projections:
            field = (
                projection.get("queryRef")
                or projection.get("nativeQueryRef")
                or projection.get("displayName")
            )

            if field:
                fields.append(
                    {
                        "role": role_name,
                        "field": field
                    }
                )

    return fields


print("\nVISUAL AUDIT")
print("=" * 80)

audit_results = []

for index, path in enumerate(visual_paths, start=1):
    visual_data = decode_json(path)
    visual_id = path.split("/visuals/")[1].split("/")[0]

    audit_item = {
        "number": index,
        "visual_id": visual_id,
        "type": get_visual_type(visual_data),
        "title": get_visual_title(visual_data),
        "position": get_position(visual_data),
        "fields": collect_projection_fields(
            visual_data
        )
    }

    audit_results.append(audit_item)

    print(f"\nVISUAL {index}")
    print(f"ID: {audit_item['visual_id']}")
    print(f"Type: {audit_item['type']}")
    print(f"Title: {audit_item['title']}")

    position = audit_item["position"]

    print(
        "Position: "
        f"x={position['x']}, "
        f"y={position['y']}, "
        f"width={position['width']}, "
        f"height={position['height']}"
    )

    print("Fields:")

    if audit_item["fields"]:
        for field in audit_item["fields"]:
            print(
                f"  - {field['role']}: "
                f"{field['field']}"
            )
    else:
        print("  - No projection fields detected")

print("\nAUDIT COMPLETED")
print(f"Visuals analyzed: {len(audit_results)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

if "audit_results" not in globals():
    raise RuntimeError(
        "Run the visual audit cell first."
    )

print(
    json.dumps(
        audit_results,
        indent=2,
        ensure_ascii=False
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

if "decoded_parts" not in globals():
    raise RuntimeError(
        "Run the report definition download cell first."
    )

TARGET_VISUAL_IDS = [
    "3fa42660eb73e4ebbbaa",
    "6a475554ab1253309743",
    "7b32f1113e81e2dc0100"
]

for visual_id in TARGET_VISUAL_IDS:
    matching_paths = [
        path
        for path in decoded_parts
        if (
            f"/visuals/{visual_id}/visual.json"
            in path
        )
    ]

    if not matching_paths:
        raise RuntimeError(
            f"Visual definition not found: {visual_id}"
        )

    path = matching_paths[0]

    visual_definition = json.loads(
        decoded_parts[path].decode("utf-8")
    )

    print("\n" + "=" * 80)
    print(f"VISUAL ID: {visual_id}")
    print("=" * 80)

    print(
        json.dumps(
            visual_definition,
            indent=2,
            ensure_ascii=False
        )
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import copy
import json

if "decoded_parts" not in globals():
    raise RuntimeError(
        "Run the report definition download cell first."
    )

TEMPLATE_VISUAL_ID = "0f6912833e343e0ab588"

TARGET_VISUALS = {
    "3fa42660eb73e4ebbbaa": "Top 3 Colors",
    "6a475554ab1253309743": "Top 3 Products",
    "7b32f1113e81e2dc0100": "Top 3 Customers"
}


def find_visual_path(visual_id):
    expected_suffix = (
        f"/visuals/{visual_id}/visual.json"
    )

    matches = [
        path
        for path in decoded_parts
        if path.endswith(expected_suffix)
    ]

    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one definition for {visual_id}, "
            f"found {len(matches)}."
        )

    return matches[0]


def load_visual(visual_id):
    path = find_visual_path(visual_id)

    data = json.loads(
        decoded_parts[path].decode("utf-8")
    )

    return path, data


def set_title(visual_data, title):
    container_objects = visual_data[
        "visual"
    ].setdefault(
        "visualContainerObjects",
        {}
    )

    title_objects = container_objects.setdefault(
        "title",
        [{}]
    )

    if not title_objects:
        title_objects.append({})

    properties = title_objects[0].setdefault(
        "properties",
        {}
    )

    properties["text"] = {
        "expr": {
            "Literal": {
                "Value": f"'{title}'"
            }
        }
    }

    properties["show"] = {
        "expr": {
            "Literal": {
                "Value": "true"
            }
        }
    }

    properties["alignment"] = {
        "expr": {
            "Literal": {
                "Value": "'left'"
            }
        }
    }


template_path, template_data = load_visual(
    TEMPLATE_VISUAL_ID
)

template_objects = copy.deepcopy(
    template_data["visual"].get(
        "objects",
        {}
    )
)

modified_parts = copy.deepcopy(decoded_parts)
change_log = []

for visual_id, title in TARGET_VISUALS.items():
    path, original_data = load_visual(visual_id)
    modified_data = copy.deepcopy(original_data)

    old_type = modified_data[
        "visual"
    ].get(
        "visualType",
        "(unknown)"
    )

    modified_data["visual"][
        "visualType"
    ] = "clusteredBarChart"

    modified_data["visual"][
        "objects"
    ] = copy.deepcopy(template_objects)

    set_title(
        modified_data,
        title
    )

    modified_parts[path] = json.dumps(
        modified_data,
        ensure_ascii=False,
        separators=(",", ":")
    ).encode("utf-8")

    preserved_filter_count = len(
        modified_data.get(
            "filterConfig",
            {}
        ).get(
            "filters",
            []
        )
    )

    change_log.append(
        {
            "visual_id": visual_id,
            "title": title,
            "old_type": old_type,
            "new_type": "clusteredBarChart",
            "top_n_filters_preserved": (
                preserved_filter_count
            ),
            "path": path
        }
    )

print("\nMODIFIED COPY CREATED IN MEMORY")
print("The live report has not been updated.")

for item in change_log:
    print("\n" + item["title"])
    print(
        f"Type: {item['old_type']} -> "
        f"{item['new_type']}"
    )
    print(
        "Preserved filters: "
        f"{item['top_n_filters_preserved']}"
    )

print(
    "\nModified definitions: "
    f"{len(change_log)}"
)

print(
    "Original definition parts: "
    f"{len(decoded_parts)}"
)

print(
    "Modified definition parts: "
    f"{len(modified_parts)}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import hashlib
import json

if "decoded_parts" not in globals():
    raise RuntimeError(
        "Run the report definition download cell first."
    )

if "modified_parts" not in globals():
    raise RuntimeError(
        "Run the modified copy creation cell first."
    )

EXPECTED_VISUAL_IDS = {
    "3fa42660eb73e4ebbbaa",
    "6a475554ab1253309743",
    "7b32f1113e81e2dc0100"
}


def calculate_hash(content):
    return hashlib.sha256(content).hexdigest()


original_paths = set(decoded_parts)
modified_paths = set(modified_parts)

if original_paths != modified_paths:
    missing_paths = sorted(
        original_paths - modified_paths
    )

    unexpected_paths = sorted(
        modified_paths - original_paths
    )

    raise RuntimeError(
        "Definition paths changed unexpectedly.\n"
        f"Missing paths: {missing_paths}\n"
        f"Unexpected paths: {unexpected_paths}"
    )

changed_paths = []

for path in sorted(original_paths):
    original_hash = calculate_hash(
        decoded_parts[path]
    )

    modified_hash = calculate_hash(
        modified_parts[path]
    )

    if original_hash != modified_hash:
        changed_paths.append(path)

changed_visual_ids = {
    path.split("/visuals/")[1].split("/")[0]
    for path in changed_paths
    if "/visuals/" in path
}

if len(changed_paths) != 3:
    raise RuntimeError(
        "Validation failed. Expected exactly 3 changed "
        f"files, but found {len(changed_paths)}.\n"
        + "\n".join(changed_paths)
    )

if changed_visual_ids != EXPECTED_VISUAL_IDS:
    raise RuntimeError(
        "Validation failed. Unexpected visuals changed.\n"
        f"Expected: {sorted(EXPECTED_VISUAL_IDS)}\n"
        f"Detected: {sorted(changed_visual_ids)}"
    )

for path in changed_paths:
    visual_data = json.loads(
        modified_parts[path].decode("utf-8")
    )

    visual_type = visual_data.get(
        "visual",
        {}
    ).get(
        "visualType"
    )

    filter_count = len(
        visual_data.get(
            "filterConfig",
            {}
        ).get(
            "filters",
            []
        )
    )

    if visual_type != "clusteredBarChart":
        raise RuntimeError(
            f"Invalid visual type in {path}: "
            f"{visual_type}"
        )

    if filter_count != 1:
        raise RuntimeError(
            f"Top 3 filter missing in {path}."
        )

print("\nPRE-UPDATE VALIDATION PASSED")
print(f"Definition parts checked: {len(original_paths)}")
print(f"Changed files: {len(changed_paths)}")
print("Unexpected changes: 0")

print("\nAPPROVED CHANGES")

for path in changed_paths:
    visual_id = path.split(
        "/visuals/"
    )[1].split("/")[0]

    print(
        f"- {visual_id}: "
        "donutChart -> clusteredBarChart"
    )

print("\nThe live report has not been updated.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

UPDATE_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/updateDefinition"
)

if "modified_parts" not in globals():
    raise RuntimeError(
        "Run the modified copy creation and validation cells first."
    )

if "changed_paths" not in globals():
    raise RuntimeError(
        "Run the pre-update validation cell first."
    )

if len(changed_paths) != 3:
    raise RuntimeError(
        "Update blocked because validation did not confirm "
        "exactly three changed files."
    )

definition_parts = []

for path in sorted(modified_parts):
    encoded_payload = base64.b64encode(
        modified_parts[path]
    ).decode("ascii")

    definition_parts.append(
        {
            "path": path,
            "payload": encoded_payload,
            "payloadType": "InlineBase64"
        }
    )

request_body = {
    "definition": {
        "parts": definition_parts
    }
}

token = notebookutils.credentials.getToken("pbi")

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

response = requests.post(
    UPDATE_DEFINITION_URL,
    headers=headers,
    json=request_body,
    timeout=120
)

print(f"Initial update status: {response.status_code}")

if response.status_code == 200:
    final_status = "Succeeded"

elif response.status_code == 202:
    operation_id = response.headers.get(
        "x-ms-operation-id"
    )

    operation_url = response.headers.get(
        "Location"
    )

    retry_after = int(
        response.headers.get(
            "Retry-After",
            "5"
        )
    )

    if not operation_id:
        raise RuntimeError(
            "Fabric returned HTTP 202 without "
            "x-ms-operation-id."
        )

    if not operation_url:
        operation_url = (
            f"{API_BASE_URL}/operations/{operation_id}"
        )

    print(f"Operation ID: {operation_id}")

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        final_status = str(
            status_data.get("status", "")
        )

        print(
            f"Attempt {attempt + 1}: "
            f"operation status = {final_status}"
        )

        if final_status.lower() == "succeeded":
            break

        if final_status.lower() in {
            "failed",
            "cancelled"
        }:
            raise RuntimeError(
                "Report update failed:\n"
                + json.dumps(
                    status_data,
                    indent=2
                )
            )
    else:
        raise TimeoutError(
            "Timed out while waiting for the report update."
        )

else:
    raise RuntimeError(
        "Fabric report update failed.\n"
        f"Status: {response.status_code}\n"
        f"Response: {response.text}"
    )

print("\nREPORT UPDATE COMPLETED")
print(f"Final status: {final_status}")
print(f"Definition parts uploaded: {len(definition_parts)}")
print(f"Changed visuals: {len(changed_paths)}")
print("Top 3 filters preserved: 3")
print("\nRefresh the report in Power BI to verify the result.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"
GET_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)

token = notebookutils.credentials.getToken("pbi")

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

response = requests.post(
    GET_DEFINITION_URL,
    headers=headers,
    timeout=120
)

if response.status_code == 200:
    definition_response = response.json()

elif response.status_code == 202:
    operation_id = response.headers.get("x-ms-operation-id")
    operation_url = response.headers.get("Location")
    retry_after = int(response.headers.get("Retry-After", "5"))

    if not operation_id:
        raise RuntimeError(
            "Fabric returned HTTP 202 without x-ms-operation-id."
        )

    if not operation_url:
        operation_url = (
            f"{API_BASE_URL}/operations/{operation_id}"
        )

    result_url = (
        f"{API_BASE_URL}/operations/{operation_id}/result"
    )

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        operation_status = str(
            status_data.get("status", "")
        ).lower()

        if operation_status == "succeeded":
            result_response = requests.get(
                result_url,
                headers=headers,
                timeout=120
            )

            result_response.raise_for_status()
            definition_response = result_response.json()
            break

        if operation_status in {"failed", "cancelled"}:
            raise RuntimeError(
                json.dumps(status_data, indent=2)
            )
    else:
        raise TimeoutError(
            "Timed out while retrieving the report definition."
        )

else:
    raise RuntimeError(
        f"Request failed with HTTP {response.status_code}.\n"
        f"{response.text}"
    )

definition = definition_response.get(
    "definition",
    definition_response
)

parts = definition.get("parts", [])

if not parts:
    raise RuntimeError(
        "The report definition contains no parts."
    )

current_parts = {}

for part in parts:
    path = part["path"]
    payload = part.get("payload", "")
    payload_type = part.get("payloadType", "")

    if payload_type == "InlineBase64":
        padding = "=" * (-len(payload) % 4)
        content = base64.b64decode(payload + padding)
    else:
        content = payload.encode("utf-8")

    current_parts[path] = content

visuals = []

for path, content in current_parts.items():
    if not path.lower().endswith("/visual.json"):
        continue

    visual_data = json.loads(content.decode("utf-8"))
    visual = visual_data.get("visual", {})
    visual_id = visual_data.get("name", "")
    visual_type = visual.get("visualType", "unknown")

    title = "(no title)"

    title_objects = (
        visual
        .get("visualContainerObjects", {})
        .get("title", [])
    )

    if title_objects:
        title_value = (
            title_objects[0]
            .get("properties", {})
            .get("text", {})
            .get("expr", {})
            .get("Literal", {})
            .get("Value")
        )

        if title_value:
            title = str(title_value).strip("'")

    filter_count = len(
        visual_data
        .get("filterConfig", {})
        .get("filters", [])
    )

    visuals.append(
        {
            "visual_id": visual_id,
            "visual_type": visual_type,
            "title": title,
            "filter_count": filter_count
        }
    )

visuals.sort(key=lambda item: item["title"])

print("\nCURRENT REPORT STATE")
print(f"Definition parts: {len(current_parts)}")
print(f"Visuals: {len(visuals)}")

for item in visuals:
    print("\n" + item["title"])
    print(f"ID: {item['visual_id']}")
    print(f"Type: {item['visual_type']}")
    print(f"Filters: {item['filter_count']}")

print("\nSTATE CHECK COMPLETED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import copy
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

GET_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)

UPDATE_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/updateDefinition"
)

VISUAL_IDS = {
    "category": "0f6912833e343e0ab588",
    "colors": "ab748ee501bd00e6377c",
    "kpi": "5d86c5a01b2606954c11",
    "top_customers": "7b32f1113e81e2dc0100",
    "top_products": "6a475554ab1253309743",
    "top_colors": "3fa42660eb73e4ebbbaa"
}

EXPECTED_TYPES = {
    VISUAL_IDS["category"]: "clusteredBarChart",
    VISUAL_IDS["colors"]: "clusteredBarChart",
    VISUAL_IDS["kpi"]: "cardVisual",
    VISUAL_IDS["top_customers"]: "clusteredBarChart",
    VISUAL_IDS["top_products"]: "clusteredBarChart",
    VISUAL_IDS["top_colors"]: "clusteredBarChart"
}


def get_token():
    return notebookutils.credentials.getToken("pbi")


def build_headers():
    return {
        "Authorization": f"Bearer {get_token()}",
        "Content-Type": "application/json"
    }


def wait_for_operation(response, headers):
    if response.status_code == 200:
        return None

    if response.status_code != 202:
        raise RuntimeError(
            f"Fabric API request failed.\n"
            f"Status: {response.status_code}\n"
            f"Response: {response.text}"
        )

    operation_id = response.headers.get("x-ms-operation-id")
    operation_url = response.headers.get("Location")
    retry_after = int(response.headers.get("Retry-After", "5"))

    if not operation_id:
        raise RuntimeError(
            "Fabric returned HTTP 202 without x-ms-operation-id."
        )

    if not operation_url:
        operation_url = (
            f"{API_BASE_URL}/operations/{operation_id}"
        )

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        operation_status = str(
            status_data.get("status", "")
        ).lower()

        print(
            f"Operation attempt {attempt + 1}: "
            f"{operation_status}"
        )

        if operation_status == "succeeded":
            return operation_id

        if operation_status in {"failed", "cancelled"}:
            raise RuntimeError(
                json.dumps(
                    status_data,
                    indent=2
                )
            )

    raise TimeoutError(
        "Fabric operation timed out."
    )


def download_definition():
    headers = build_headers()

    response = requests.post(
        GET_DEFINITION_URL,
        headers=headers,
        timeout=120
    )

    if response.status_code == 200:
        response_data = response.json()

    elif response.status_code == 202:
        operation_id = wait_for_operation(
            response,
            headers
        )

        result_url = (
            f"{API_BASE_URL}/operations/"
            f"{operation_id}/result"
        )

        result_response = requests.get(
            result_url,
            headers=headers,
            timeout=120
        )

        result_response.raise_for_status()
        response_data = result_response.json()

    else:
        raise RuntimeError(
            f"Definition download failed.\n"
            f"Status: {response.status_code}\n"
            f"Response: {response.text}"
        )

    definition = response_data.get(
        "definition",
        response_data
    )

    parts = definition.get("parts", [])

    if not parts:
        raise RuntimeError(
            "The downloaded definition contains no parts."
        )

    decoded = {}

    for part in parts:
        path = part["path"]
        payload = part.get("payload", "")
        payload_type = part.get("payloadType", "")

        if payload_type == "InlineBase64":
            padding = "=" * (-len(payload) % 4)
            decoded[path] = base64.b64decode(
                payload + padding
            )
        else:
            decoded[path] = payload.encode("utf-8")

    return decoded


def find_visual_path(parts, visual_id):
    expected_suffix = (
        f"/visuals/{visual_id}/visual.json"
    )

    matching_paths = [
        path
        for path in parts
        if path.endswith(expected_suffix)
    ]

    if len(matching_paths) != 1:
        raise RuntimeError(
            f"Expected one definition for visual "
            f"{visual_id}, found {len(matching_paths)}."
        )

    return matching_paths[0]


def literal(value):
    return {
        "expr": {
            "Literal": {
                "Value": value
            }
        }
    }


def set_position(
    visual_data,
    x,
    y,
    width,
    height,
    tab_order
):
    position = visual_data.setdefault(
        "position",
        {}
    )

    position["x"] = float(x)
    position["y"] = float(y)
    position["width"] = float(width)
    position["height"] = float(height)
    position["tabOrder"] = int(tab_order)


def set_container_format(
    visual_data,
    title,
    title_size=14
):
    visual = visual_data.setdefault(
        "visual",
        {}
    )

    container_objects = visual.setdefault(
        "visualContainerObjects",
        {}
    )

    container_objects["title"] = [
        {
            "properties": {
                "text": literal(f"'{title}'"),
                "show": literal("true"),
                "titleWrap": literal("true"),
                "alignment": literal("'left'"),
                "fontSize": literal(f"'{title_size}'"),
                "bold": literal("true")
            }
        }
    ]

    container_objects["background"] = [
        {
            "properties": {
                "show": literal("true"),
                "color": {
                    "solid": {
                        "color": literal("'#242424'")
                    }
                },
                "transparency": literal("0D")
            }
        }
    ]

    container_objects["border"] = [
        {
            "properties": {
                "show": literal("true"),
                "color": {
                    "solid": {
                        "color": literal("'#454545'")
                    }
                },
                "radius": literal("6D"),
                "width": literal("1D")
            }
        }
    ]

    container_objects["dropShadow"] = [
        {
            "properties": {
                "show": literal("false")
            }
        }
    ]

    container_objects["padding"] = [
        {
            "properties": {
                "top": literal("10D"),
                "bottom": literal("10D"),
                "left": literal("12D"),
                "right": literal("12D")
            }
        }
    ]


def configure_bar_chart(
    visual_data,
    title
):
    visual = visual_data["visual"]
    visual["visualType"] = "clusteredBarChart"

    objects = visual.setdefault(
        "objects",
        {}
    )

    objects.pop("legend", None)
    objects.pop("slices", None)
    objects.pop("value", None)

    objects["labels"] = [
        {
            "properties": {
                "show": literal("true"),
                "labelDisplayUnits": literal("1D"),
                "labelPrecision": literal("0L"),
                "bold": literal("false")
            }
        }
    ]

    set_container_format(
        visual_data,
        title
    )


def encode_definition(parts):
    encoded_parts = []

    for path in sorted(parts):
        encoded_parts.append(
            {
                "path": path,
                "payload": base64.b64encode(
                    parts[path]
                ).decode("ascii"),
                "payloadType": "InlineBase64"
            }
        )

    return {
        "definition": {
            "parts": encoded_parts
        }
    }


print("Downloading the current report definition...")

original_parts = download_definition()
modified_parts = copy.deepcopy(original_parts)

rollback_request_body = encode_definition(
    original_parts
)

visual_definitions = {}

for visual_name, visual_id in VISUAL_IDS.items():
    path = find_visual_path(
        modified_parts,
        visual_id
    )

    visual_definitions[visual_name] = {
        "path": path,
        "data": json.loads(
            modified_parts[path].decode("utf-8")
        )
    }

set_position(
    visual_definitions["kpi"]["data"],
    12,
    12,
    1256,
    112,
    0
)

set_position(
    visual_definitions["category"]["data"],
    12,
    136,
    618,
    280,
    1
)

set_position(
    visual_definitions["colors"]["data"],
    642,
    136,
    626,
    280,
    2
)

set_position(
    visual_definitions["top_customers"]["data"],
    12,
    428,
    408,
    278,
    3
)

set_position(
    visual_definitions["top_products"]["data"],
    432,
    428,
    408,
    278,
    4
)

set_position(
    visual_definitions["top_colors"]["data"],
    852,
    428,
    416,
    278,
    5
)

configure_bar_chart(
    visual_definitions["category"]["data"],
    "Sales by Product Category"
)

configure_bar_chart(
    visual_definitions["colors"]["data"],
    "Sales by Product Color"
)

configure_bar_chart(
    visual_definitions["top_customers"]["data"],
    "Top 3 Customers"
)

configure_bar_chart(
    visual_definitions["top_products"]["data"],
    "Top 3 Products"
)

configure_bar_chart(
    visual_definitions["top_colors"]["data"],
    "Top 3 Colors"
)

for visual_name, visual_definition in visual_definitions.items():
    path = visual_definition["path"]

    modified_parts[path] = json.dumps(
        visual_definition["data"],
        ensure_ascii=False,
        separators=(",", ":")
    ).encode("utf-8")

changed_paths = [
    path
    for path in sorted(original_parts)
    if original_parts[path] != modified_parts[path]
]

expected_changed_visual_ids = set(
    VISUAL_IDS.values()
)

detected_changed_visual_ids = {
    path.split("/visuals/")[1].split("/")[0]
    for path in changed_paths
    if "/visuals/" in path
}

if detected_changed_visual_ids != expected_changed_visual_ids:
    raise RuntimeError(
        "Validation failed. Unexpected changed visuals.\n"
        f"Expected: {sorted(expected_changed_visual_ids)}\n"
        f"Detected: {sorted(detected_changed_visual_ids)}"
    )

for visual_name, visual_id in VISUAL_IDS.items():
    visual_data = visual_definitions[
        visual_name
    ]["data"]

    actual_type = (
        visual_data
        .get("visual", {})
        .get("visualType")
    )

    expected_type = EXPECTED_TYPES[visual_id]

    if actual_type != expected_type:
        raise RuntimeError(
            f"Invalid type for {visual_id}. "
            f"Expected {expected_type}, "
            f"found {actual_type}."
        )

for visual_name in [
    "top_customers",
    "top_products",
    "top_colors"
]:
    filter_count = len(
        visual_definitions[visual_name]["data"]
        .get("filterConfig", {})
        .get("filters", [])
    )

    if filter_count != 1:
        raise RuntimeError(
            f"Top 3 filter validation failed for "
            f"{visual_name}."
        )

update_request_body = encode_definition(
    modified_parts
)

print("\nVALIDATION PASSED")
print(f"Definition parts: {len(modified_parts)}")
print(f"Changed visual definitions: {len(changed_paths)}")
print("Top 3 filters preserved: 3")
print("Rollback definition stored: rollback_request_body")
print("\nUpdating the report...")

headers = build_headers()

update_response = requests.post(
    UPDATE_DEFINITION_URL,
    headers=headers,
    json=update_request_body,
    timeout=180
)

print(
    f"Initial update status: "
    f"{update_response.status_code}"
)

if update_response.status_code == 200:
    final_status = "Succeeded"

elif update_response.status_code == 202:
    wait_for_operation(
        update_response,
        headers
    )

    final_status = "Succeeded"

else:
    raise RuntimeError(
        f"Report update failed.\n"
        f"Status: {update_response.status_code}\n"
        f"Response: {update_response.text}"
    )

print("\nFULL REPORT REDESIGN COMPLETED")
print(f"Final status: {final_status}")
print("Main charts standardized: 2")
print("Top 3 charts standardized: 3")
print("KPI section aligned: 1")
print("Top 3 filters preserved: 3")
print("Semantic model changed: No")
print("Lakehouse required: No")
print("\nClose the report without saving, reopen it, and press Ctrl+F5.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import copy
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

GET_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)

UPDATE_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/updateDefinition"
)

VISUAL_LAYOUT = {
    "5d86c5a01b2606954c11": (12, 12, 1252, 112, 0),
    "0f6912833e343e0ab588": (12, 136, 620, 280, 1),
    "ab748ee501bd00e6377c": (644, 136, 620, 280, 2),
    "7b32f1113e81e2dc0100": (12, 428, 409.333, 278, 3),
    "6a475554ab1253309743": (433.333, 428, 409.334, 278, 4),
    "3fa42660eb73e4ebbbaa": (854.667, 428, 409.333, 278, 5)
}


def get_headers():
    token = notebookutils.credentials.getToken("pbi")

    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }


def wait_for_operation(response, headers):
    if response.status_code == 200:
        return None

    if response.status_code != 202:
        raise RuntimeError(
            f"Request failed with HTTP {response.status_code}.\n"
            f"{response.text}"
        )

    operation_id = response.headers.get("x-ms-operation-id")

    if not operation_id:
        raise RuntimeError(
            "The response does not contain x-ms-operation-id."
        )

    operation_url = response.headers.get(
        "Location",
        f"{API_BASE_URL}/operations/{operation_id}"
    )

    retry_after = int(
        response.headers.get("Retry-After", "5")
    )

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        status = str(
            status_data.get("status", "")
        ).lower()

        print(
            f"Operation attempt {attempt + 1}: {status}"
        )

        if status == "succeeded":
            return operation_id

        if status in {"failed", "cancelled"}:
            raise RuntimeError(
                json.dumps(status_data, indent=2)
            )

    raise TimeoutError(
        "The Fabric operation timed out."
    )


def download_report_definition():
    headers = get_headers()

    response = requests.post(
        GET_DEFINITION_URL,
        headers=headers,
        timeout=120
    )

    if response.status_code == 200:
        response_data = response.json()

    elif response.status_code == 202:
        operation_id = wait_for_operation(
            response,
            headers
        )

        result_response = requests.get(
            (
                f"{API_BASE_URL}/operations/"
                f"{operation_id}/result"
            ),
            headers=headers,
            timeout=120
        )

        result_response.raise_for_status()
        response_data = result_response.json()

    else:
        raise RuntimeError(
            f"Download failed with HTTP "
            f"{response.status_code}.\n"
            f"{response.text}"
        )

    definition = response_data.get(
        "definition",
        response_data
    )

    source_parts = definition.get("parts", [])

    if not source_parts:
        raise RuntimeError(
            "The report definition contains no parts."
        )

    decoded_parts = {}

    for part in source_parts:
        path = part["path"]
        payload = part.get("payload", "")
        payload_type = part.get("payloadType", "")

        if payload_type == "InlineBase64":
            padding = "=" * (-len(payload) % 4)

            decoded_parts[path] = base64.b64decode(
                payload + padding
            )
        else:
            decoded_parts[path] = payload.encode("utf-8")

    return decoded_parts


def find_visual_path(parts, visual_id):
    suffix = f"/visuals/{visual_id}/visual.json"

    matches = [
        path
        for path in parts
        if path.endswith(suffix)
    ]

    if len(matches) != 1:
        raise RuntimeError(
            f"Visual {visual_id}: expected one file, "
            f"found {len(matches)}."
        )

    return matches[0]


def encode_report_definition(parts):
    encoded_parts = []

    for path in sorted(parts):
        encoded_parts.append(
            {
                "path": path,
                "payload": base64.b64encode(
                    parts[path]
                ).decode("ascii"),
                "payloadType": "InlineBase64"
            }
        )

    return {
        "definition": {
            "parts": encoded_parts
        }
    }


print("Downloading the current report definition...")

original_parts = download_report_definition()
modified_parts = copy.deepcopy(original_parts)

for visual_id, layout in VISUAL_LAYOUT.items():
    path = find_visual_path(
        modified_parts,
        visual_id
    )

    visual_data = json.loads(
        modified_parts[path].decode("utf-8")
    )

    x, y, width, height, tab_order = layout

    position = visual_data.setdefault(
        "position",
        {}
    )

    position.update(
        {
            "x": float(x),
            "y": float(y),
            "width": float(width),
            "height": float(height),
            "tabOrder": int(tab_order)
        }
    )

    modified_parts[path] = json.dumps(
        visual_data,
        ensure_ascii=False,
        separators=(",", ":")
    ).encode("utf-8")


changed_paths = [
    path
    for path in modified_parts
    if modified_parts[path] != original_parts[path]
]


if not changed_paths:
    print("\nSYMMETRICAL LAYOUT ALREADY APPLIED")
    print("No update was required.")

else:
    changed_visual_ids = {
        path.split("/visuals/")[1].split("/")[0]
        for path in changed_paths
        if "/visuals/" in path
    }

    expected_visual_ids = set(
        VISUAL_LAYOUT.keys()
    )

    if not changed_visual_ids.issubset(
        expected_visual_ids
    ):
        raise RuntimeError(
            "Unexpected visual definitions changed."
        )

    if len(changed_visual_ids) > 6:
        raise RuntimeError(
            "More than six visual definitions changed."
        )

    rollback_request_body = encode_report_definition(
        original_parts
    )

    update_request_body = encode_report_definition(
        modified_parts
    )

    print("\nLAYOUT VALIDATION PASSED")
    print(f"Changed visuals: {len(changed_visual_ids)}")
    print("Left edge: 12")
    print("Right edge: 1264")
    print("Horizontal gaps: 12")
    print("Rollback stored: rollback_request_body")

    headers = get_headers()

    update_response = requests.post(
        UPDATE_DEFINITION_URL,
        headers=headers,
        json=update_request_body,
        timeout=180
    )

    print(
        f"Initial update status: "
        f"{update_response.status_code}"
    )

    if update_response.status_code == 200:
        final_status = "Succeeded"

    elif update_response.status_code == 202:
        wait_for_operation(
            update_response,
            headers
        )

        final_status = "Succeeded"

    else:
        raise RuntimeError(
            f"Update failed with HTTP "
            f"{update_response.status_code}.\n"
            f"{update_response.text}"
        )

    print("\nSYMMETRICAL LAYOUT UPDATE COMPLETED")
    print(f"Final status: {final_status}")
    print(f"Updated visuals: {len(changed_visual_ids)}")
    print("Fields changed: No")
    print("Filters changed: No")
    print("Semantic model changed: No")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

GET_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)


def get_headers():
    token = notebookutils.credentials.getToken("pbi")

    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }


def wait_for_operation(response, headers):
    operation_id = response.headers.get("x-ms-operation-id")
    operation_url = response.headers.get("Location")
    retry_after = int(response.headers.get("Retry-After", "5"))

    if not operation_id:
        raise RuntimeError(
            "Fabric returned HTTP 202 without x-ms-operation-id."
        )

    if not operation_url:
        operation_url = (
            f"{API_BASE_URL}/operations/{operation_id}"
        )

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        operation_status = str(
            status_data.get("status", "")
        ).lower()

        print(
            f"Operation attempt {attempt + 1}: "
            f"{operation_status}"
        )

        if operation_status == "succeeded":
            return operation_id

        if operation_status in {"failed", "cancelled"}:
            raise RuntimeError(
                json.dumps(status_data, indent=2)
            )

    raise TimeoutError(
        "The Fabric operation timed out."
    )


def download_definition():
    headers = get_headers()

    response = requests.post(
        GET_DEFINITION_URL,
        headers=headers,
        timeout=120
    )

    if response.status_code == 200:
        response_data = response.json()

    elif response.status_code == 202:
        operation_id = wait_for_operation(
            response,
            headers
        )

        result_url = (
            f"{API_BASE_URL}/operations/"
            f"{operation_id}/result"
        )

        result_response = requests.get(
            result_url,
            headers=headers,
            timeout=120
        )

        result_response.raise_for_status()
        response_data = result_response.json()

    else:
        raise RuntimeError(
            f"Definition download failed.\n"
            f"Status: {response.status_code}\n"
            f"Response: {response.text}"
        )

    definition = response_data.get(
        "definition",
        response_data
    )

    source_parts = definition.get("parts", [])

    if not source_parts:
        raise RuntimeError(
            "The report definition contains no parts."
        )

    decoded_parts = {}

    for part in source_parts:
        path = part["path"]
        payload = part.get("payload", "")
        payload_type = part.get("payloadType", "")

        if payload_type == "InlineBase64":
            padding = "=" * (-len(payload) % 4)

            decoded_parts[path] = base64.b64decode(
                payload + padding
            )
        else:
            decoded_parts[path] = payload.encode("utf-8")

    return decoded_parts


def get_title(visual_data):
    title_objects = (
        visual_data
        .get("visual", {})
        .get("visualContainerObjects", {})
        .get("title", [])
    )

    if not title_objects:
        return "(no title)"

    title_value = (
        title_objects[0]
        .get("properties", {})
        .get("text", {})
        .get("expr", {})
        .get("Literal", {})
        .get("Value")
    )

    if title_value is None:
        return "(no title)"

    return str(title_value).strip("'")


print("Downloading the current report definition...")

current_parts = download_definition()
visuals = []

for path, content in current_parts.items():
    if not path.lower().endswith("/visual.json"):
        continue

    visual_data = json.loads(
        content.decode("utf-8")
    )

    visual = visual_data.get("visual", {})
    position = visual_data.get("position", {})

    visuals.append(
        {
            "visual_id": visual_data.get("name", ""),
            "title": get_title(visual_data),
            "visual_type": visual.get(
                "visualType",
                "unknown"
            ),
            "filter_count": len(
                visual_data
                .get("filterConfig", {})
                .get("filters", [])
            ),
            "x": position.get("x"),
            "y": position.get("y"),
            "width": position.get("width"),
            "height": position.get("height"),
            "path": path
        }
    )

visuals.sort(
    key=lambda item: (
        item["y"] if item["y"] is not None else 0,
        item["x"] if item["x"] is not None else 0
    )
)

print("\nCURRENT REPORT STATE")
print(f"Definition parts: {len(current_parts)}")
print(f"Visuals: {len(visuals)}")

for item in visuals:
    print("\n" + item["title"])
    print(f"ID: {item['visual_id']}")
    print(f"Type: {item['visual_type']}")
    print(f"Filters: {item['filter_count']}")
    print(
        "Position: "
        f"x={item['x']}, "
        f"y={item['y']}, "
        f"width={item['width']}, "
        f"height={item['height']}"
    )

print("\nSTATE CHECK COMPLETED")
print("Report updated: No")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

TARGET_VISUALS = {
    "0f6912833e343e0ab588": "Sales by Product Category",
    "ab748ee501bd00e6377c": "Sales by Product Color"
}

if "current_parts" not in globals():
    raise RuntimeError(
        "Run the CURRENT REPORT STATE cell first."
    )


def find_visual_path(parts, visual_id):
    expected_suffix = (
        f"/visuals/{visual_id}/visual.json"
    )

    matches = [
        path
        for path in parts
        if path.endswith(expected_suffix)
    ]

    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one visual definition for "
            f"{visual_id}, found {len(matches)}."
        )

    return matches[0]


print("PARETO SOURCE DEFINITIONS")
print("Report updated: No")

for visual_id, visual_title in TARGET_VISUALS.items():
    visual_path = find_visual_path(
        current_parts,
        visual_id
    )

    visual_definition = json.loads(
        current_parts[visual_path].decode("utf-8")
    )

    print("\n" + "=" * 80)
    print(f"TITLE: {visual_title}")
    print(f"VISUAL ID: {visual_id}")
    print(f"PATH: {visual_path}")
    print("=" * 80)

    print(
        json.dumps(
            visual_definition,
            indent=2,
            ensure_ascii=False
        )
    )

print("\nPARETO SOURCE EXPORT COMPLETED")
print("Report updated: No")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import copy
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

SOURCE_VISUAL_ID = "0f6912833e343e0ab588"
TARGET_VISUAL_ID = "ab748ee501bd00e6377c"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

GET_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)

UPDATE_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/updateDefinition"
)


def get_headers():
    token = notebookutils.credentials.getToken("pbi")

    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }


def wait_for_operation(response, request_headers):
    if response.status_code == 200:
        return None

    if response.status_code != 202:
        raise RuntimeError(
            f"HTTP {response.status_code}: {response.text}"
        )

    operation_id = response.headers.get(
        "x-ms-operation-id"
    )

    if not operation_id:
        raise RuntimeError(
            "Missing x-ms-operation-id."
        )

    operation_url = (
        response.headers.get("Location")
        or f"{API_BASE_URL}/operations/{operation_id}"
    )

    retry_after = int(
        response.headers.get("Retry-After", "5")
    )

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=request_headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        status = str(
            status_data.get("status", "")
        ).lower()

        print(
            f"Operation attempt {attempt + 1}: {status}"
        )

        if status == "succeeded":
            return operation_id

        if status in {"failed", "cancelled"}:
            raise RuntimeError(
                json.dumps(
                    status_data,
                    indent=2
                )
            )

    raise TimeoutError(
        "Fabric operation timed out."
    )


def download_definition():
    request_headers = get_headers()

    response = requests.post(
        GET_URL,
        headers=request_headers,
        timeout=120
    )

    if response.status_code == 200:
        result = response.json()

    elif response.status_code == 202:
        operation_id = wait_for_operation(
            response,
            request_headers
        )

        result_response = requests.get(
            (
                f"{API_BASE_URL}/operations/"
                f"{operation_id}/result"
            ),
            headers=request_headers,
            timeout=120
        )

        result_response.raise_for_status()
        result = result_response.json()

    else:
        raise RuntimeError(
            f"HTTP {response.status_code}: "
            f"{response.text}"
        )

    parts = (
        result
        .get("definition", result)
        .get("parts", [])
    )

    if not parts:
        raise RuntimeError(
            "The report definition contains no parts."
        )

    decoded = {}

    for part in parts:
        path = part["path"]
        payload = part.get("payload", "")

        if part.get("payloadType") == "InlineBase64":
            payload += "=" * (-len(payload) % 4)
            decoded[path] = base64.b64decode(payload)
        else:
            decoded[path] = payload.encode("utf-8")

    return decoded


def find_visual_path(parts, visual_id):
    suffix = f"/visuals/{visual_id}/visual.json"

    matches = [
        path
        for path in parts
        if path.endswith(suffix)
    ]

    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one definition for {visual_id}; "
            f"found {len(matches)}."
        )

    return matches[0]


def replace_strings(value, replacements):
    if isinstance(value, dict):
        return {
            key: replace_strings(
                item,
                replacements
            )
            for key, item in value.items()
        }

    if isinstance(value, list):
        return [
            replace_strings(
                item,
                replacements
            )
            for item in value
        ]

    if isinstance(value, str):
        for old_value, new_value in replacements.items():
            value = value.replace(
                old_value,
                new_value
            )

    return value


def encode_definition(parts):
    encoded_parts = []

    for path in sorted(parts):
        encoded_parts.append(
            {
                "path": path,
                "payload": base64.b64encode(
                    parts[path]
                ).decode("ascii"),
                "payloadType": "InlineBase64"
            }
        )

    return {
        "definition": {
            "parts": encoded_parts
        }
    }


print("Downloading the saved report definition...")

original_parts = download_definition()
modified_parts = copy.deepcopy(original_parts)

source_path = find_visual_path(
    original_parts,
    SOURCE_VISUAL_ID
)

target_path = find_visual_path(
    original_parts,
    TARGET_VISUAL_ID
)

source_visual = json.loads(
    original_parts[source_path].decode("utf-8")
)

target_visual = json.loads(
    original_parts[target_path].decode("utf-8")
)

source_text = json.dumps(
    source_visual,
    ensure_ascii=False
)

source_type = (
    source_visual
    .get("visual", {})
    .get("visualType", "")
)

if "Pareto %" not in source_text:
    raise RuntimeError(
        "The saved source visual does not contain "
        "Pareto %."
    )

if (
    "line" not in source_type.lower()
    or "column" not in source_type.lower()
):
    raise RuntimeError(
        "The source is not a line-column combo chart. "
        f"Detected type: {source_type}"
    )

replacements = {
    SOURCE_VISUAL_ID: TARGET_VISUAL_ID,
    "dim_product.product_category_name":
        "dim_product.product_color",
    "product_category_name":
        "product_color",
    "Product Category":
        "Product Color",
    "Sales by Product Category":
        "Sales by Product Color"
}

updated_target = replace_strings(
    copy.deepcopy(source_visual),
    replacements
)

updated_target["name"] = TARGET_VISUAL_ID

updated_target["position"] = copy.deepcopy(
    target_visual.get("position", {})
)

if "filterConfig" in target_visual:
    updated_target["filterConfig"] = copy.deepcopy(
        target_visual["filterConfig"]
    )
else:
    updated_target.pop(
        "filterConfig",
        None
    )

modified_parts[target_path] = json.dumps(
    updated_target,
    ensure_ascii=False,
    separators=(",", ":")
).encode("utf-8")

changed_paths = [
    path
    for path in sorted(modified_parts)
    if modified_parts[path] != original_parts[path]
]

if (
    len(changed_paths) != 1
    or changed_paths[0] != target_path
):
    raise RuntimeError(
        "Validation failed. Exactly the target visual "
        "must change.\n"
        f"Expected: {target_path}\n"
        f"Detected: {changed_paths}"
    )

updated_text = json.dumps(
    updated_target,
    ensure_ascii=False
)

if "dim_product.product_color" not in updated_text:
    raise RuntimeError(
        "product_color was not applied."
    )

if "product_category_name" in updated_text:
    raise RuntimeError(
        "A source category reference remains."
    )

if "Pareto %" not in updated_text:
    raise RuntimeError(
        "Pareto % was not copied."
    )

if (
    updated_target.get("position", {})
    != target_visual.get("position", {})
):
    raise RuntimeError(
        "The target position changed."
    )

rollback_request_body = encode_definition(
    original_parts
)

update_request_body = encode_definition(
    modified_parts
)

print("\nPARETO CLONE VALIDATION PASSED")
print("Changed visual definitions: 1")
print("Target: Sales by Product Color")
print(f"Visual type: {source_type}")
print("Position preserved: Yes")
print("Other visuals changed: No")
print("Rollback stored: rollback_request_body")

request_headers = get_headers()

update_response = requests.post(
    UPDATE_URL,
    headers=request_headers,
    json=update_request_body,
    timeout=180
)

print(
    f"Initial update status: "
    f"{update_response.status_code}"
)

wait_for_operation(
    update_response,
    request_headers
)

print("\nSECOND PARETO CHART UPDATE COMPLETED")
print("Final status: Succeeded")
print("Updated visual: Sales by Product Color")
print("Updated visual definitions: 1")
print("Other visuals changed: No")
print("Positions changed: No")
print("Semantic model changed: No")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"
KPI_VISUAL_ID = "5d86c5a01b2606954c11"

API_BASE_URL = "https://api.fabric.microsoft.com/v1"

GET_DEFINITION_URL = (
    f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}"
    f"/reports/{REPORT_ID}/getDefinition"
)


def get_headers():
    token = notebookutils.credentials.getToken("pbi")

    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }


def wait_for_operation(response, request_headers):
    if response.status_code != 202:
        raise RuntimeError(
            f"Unexpected status: {response.status_code}\n"
            f"{response.text}"
        )

    operation_id = response.headers.get(
        "x-ms-operation-id"
    )

    if not operation_id:
        raise RuntimeError(
            "Missing x-ms-operation-id."
        )

    operation_url = (
        response.headers.get("Location")
        or f"{API_BASE_URL}/operations/{operation_id}"
    )

    retry_after = int(
        response.headers.get("Retry-After", "5")
    )

    for attempt in range(60):
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=request_headers,
            timeout=60
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        status = str(
            status_data.get("status", "")
        ).lower()

        print(
            f"Operation attempt {attempt + 1}: {status}"
        )

        if status == "succeeded":
            return operation_id

        if status in {"failed", "cancelled"}:
            raise RuntimeError(
                json.dumps(status_data, indent=2)
            )

    raise TimeoutError(
        "Fabric operation timed out."
    )


def download_definition():
    request_headers = get_headers()

    response = requests.post(
        GET_DEFINITION_URL,
        headers=request_headers,
        timeout=120
    )

    if response.status_code == 200:
        result = response.json()

    elif response.status_code == 202:
        operation_id = wait_for_operation(
            response,
            request_headers
        )

        result_response = requests.get(
            (
                f"{API_BASE_URL}/operations/"
                f"{operation_id}/result"
            ),
            headers=request_headers,
            timeout=120
        )

        result_response.raise_for_status()
        result = result_response.json()

    else:
        raise RuntimeError(
            f"Definition download failed.\n"
            f"Status: {response.status_code}\n"
            f"Response: {response.text}"
        )

    parts = (
        result
        .get("definition", result)
        .get("parts", [])
    )

    if not parts:
        raise RuntimeError(
            "The report definition contains no parts."
        )

    decoded_parts = {}

    for part in parts:
        path = part["path"]
        payload = part.get("payload", "")

        if part.get("payloadType") == "InlineBase64":
            payload += "=" * (-len(payload) % 4)

            decoded_parts[path] = base64.b64decode(
                payload
            )
        else:
            decoded_parts[path] = payload.encode(
                "utf-8"
            )

    return decoded_parts


def find_visual_path(parts, visual_id):
    expected_suffix = (
        f"/visuals/{visual_id}/visual.json"
    )

    matches = [
        path
        for path in parts
        if path.endswith(expected_suffix)
    ]

    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one KPI definition; "
            f"found {len(matches)}."
        )

    return matches[0]


print("Downloading the KPI visual definition...")

report_parts = download_definition()

kpi_path = find_visual_path(
    report_parts,
    KPI_VISUAL_ID
)

kpi_definition = json.loads(
    report_parts[kpi_path].decode("utf-8")
)

print("\nKPI VISUAL DEFINITION")
print(f"Visual ID: {KPI_VISUAL_ID}")
print(f"Path: {kpi_path}")
print("Report updated: No")
print("=" * 80)

print(
    json.dumps(
        kpi_definition,
        indent=2,
        ensure_ascii=False
    )
)

print("\nKPI DEFINITION EXPORT COMPLETED")
print("Report updated: No")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import copy
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"
KPI_VISUAL_ID = "5d86c5a01b2606954c11"
COVERAGE_VISUAL_ID = "b8e1c9a4f2d64730ab11"
API_BASE_URL = "https://api.fabric.microsoft.com/v1"
GET_URL = f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/getDefinition"
UPDATE_URL = f"{API_BASE_URL}/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/updateDefinition"
TITLE_UPDATES = {
    "0f6912833e343e0ab588": "Revenue Pareto by Product Category",
    "ab748ee501bd00e6377c": "Revenue Pareto by Product Color",
    "7b32f1113e81e2dc0100": "Top 3 Customers by Revenue",
    "6a475554ab1253309743": "Top 3 Products by Revenue",
    "3fa42660eb73e4ebbbaa": "Top 3 Colors by Revenue",
}
KPI_NAMES = {
    "_Measures.Total Sales": "Revenue",
    "_Measures.Total Quantity": "Units Sold",
    "_Measures.Total Orders": "Orders",
    "_Measures.Customers": "Customers",
    "_Measures.Total Products": "Products",
    "_Measures.Total Categories": "Categories",
}


def get_headers():
    token = notebookutils.credentials.getToken("pbi")
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def wait_for_operation(response, request_headers):
    if response.status_code == 200:
        return None
    if response.status_code != 202:
        raise RuntimeError(f"HTTP {response.status_code}: {response.text}")
    operation_id = response.headers.get("x-ms-operation-id")
    if not operation_id:
        raise RuntimeError("Missing x-ms-operation-id.")
    operation_url = response.headers.get("Location") or f"{API_BASE_URL}/operations/{operation_id}"
    retry_after = int(response.headers.get("Retry-After", "5"))
    for attempt in range(60):
        time.sleep(retry_after)
        status_response = requests.get(operation_url, headers=request_headers, timeout=60)
        status_response.raise_for_status()
        status_data = status_response.json()
        status = str(status_data.get("status", "")).lower()
        print(f"Operation attempt {attempt + 1}: {status}")
        if status == "succeeded":
            return operation_id
        if status in {"failed", "cancelled"}:
            raise RuntimeError(json.dumps(status_data, indent=2))
    raise TimeoutError("Fabric operation timed out.")


def download_definition():
    request_headers = get_headers()
    response = requests.post(GET_URL, headers=request_headers, timeout=120)
    if response.status_code == 200:
        result = response.json()
    elif response.status_code == 202:
        operation_id = wait_for_operation(response, request_headers)
        result_response = requests.get(
            f"{API_BASE_URL}/operations/{operation_id}/result",
            headers=request_headers,
            timeout=120,
        )
        result_response.raise_for_status()
        result = result_response.json()
    else:
        raise RuntimeError(f"HTTP {response.status_code}: {response.text}")
    parts = result.get("definition", result).get("parts", [])
    if not parts:
        raise RuntimeError("The report definition contains no parts.")
    decoded = {}
    for part in parts:
        payload = part.get("payload", "")
        if part.get("payloadType") == "InlineBase64":
            payload += "=" * (-len(payload) % 4)
            decoded[part["path"]] = base64.b64decode(payload)
        else:
            decoded[part["path"]] = payload.encode("utf-8")
    return decoded


def visual_path(parts, visual_id):
    suffix = f"/visuals/{visual_id}/visual.json"
    matches = [path for path in parts if path.endswith(suffix)]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one definition for {visual_id}; found {len(matches)}.")
    return matches[0]


def literal(value):
    return {"expr": {"Literal": {"Value": value}}}


def set_title(visual_data, title):
    container = visual_data.setdefault("visual", {}).setdefault("visualContainerObjects", {})
    container["title"] = [{
        "properties": {
            "text": literal(f"'{title}'"),
            "show": literal("true"),
            "titleWrap": literal("true"),
            "alignment": literal("'left'"),
            "fontSize": literal("'14'"),
            "bold": literal("true"),
        }
    }]


def rename_projections(visual_data):
    projections = (
        visual_data.get("visual", {})
        .get("query", {})
        .get("queryState", {})
        .get("Data", {})
        .get("projections", [])
    )
    for projection in projections:
        query_ref = projection.get("queryRef")
        if query_ref in KPI_NAMES:
            projection["nativeQueryRef"] = KPI_NAMES[query_ref]
            projection["displayName"] = KPI_NAMES[query_ref]
    return projections


def filter_value_objects(visual_data, allowed_refs):
    objects = visual_data.get("visual", {}).get("objects", {})
    if "value" not in objects:
        return
    objects["value"] = [
        item
        for item in objects["value"]
        if item.get("selector", {}).get("metadata") in allowed_refs
    ]


def encode_definition(parts):
    return {
        "definition": {
            "parts": [
                {
                    "path": path,
                    "payload": base64.b64encode(parts[path]).decode("ascii"),
                    "payloadType": "InlineBase64",
                }
                for path in sorted(parts)
            ]
        }
    }


print("Downloading the saved report definition...")
original_parts = download_definition()
modified_parts = copy.deepcopy(original_parts)

kpi_path = visual_path(original_parts, KPI_VISUAL_ID)
kpi_visual = json.loads(original_parts[kpi_path].decode("utf-8"))
all_projections = rename_projections(kpi_visual)

if len(all_projections) != 6:
    raise RuntimeError(f"Expected 6 KPI projections; found {len(all_projections)}.")

sales_visual = copy.deepcopy(kpi_visual)
coverage_visual = copy.deepcopy(kpi_visual)

sales_projections = copy.deepcopy(all_projections[:3])
coverage_projections = copy.deepcopy(all_projections[3:])

sales_visual["visual"]["query"]["queryState"]["Data"]["projections"] = sales_projections
coverage_visual["visual"]["query"]["queryState"]["Data"]["projections"] = coverage_projections

sales_refs = {item["queryRef"] for item in sales_projections}
coverage_refs = {item["queryRef"] for item in coverage_projections}
filter_value_objects(sales_visual, sales_refs)
filter_value_objects(coverage_visual, coverage_refs)

sales_visual["name"] = KPI_VISUAL_ID
sales_visual["position"].update({"x": 12.0, "y": 12.0, "width": 620.0, "height": 112.0, "tabOrder": 0})
set_title(sales_visual, "Sales Performance")

coverage_visual["name"] = COVERAGE_VISUAL_ID
coverage_visual["position"].update({"x": 644.0, "y": 12.0, "width": 620.0, "height": 112.0, "z": 7, "tabOrder": 1})
set_title(coverage_visual, "Business Coverage")

new_kpi_path = kpi_path.replace(KPI_VISUAL_ID, COVERAGE_VISUAL_ID)
if new_kpi_path in original_parts:
    raise RuntimeError("The new KPI visual ID already exists.")

modified_parts[kpi_path] = json.dumps(sales_visual, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
modified_parts[new_kpi_path] = json.dumps(coverage_visual, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

for visual_id, new_title in TITLE_UPDATES.items():
    path = visual_path(modified_parts, visual_id)
    visual_data = json.loads(modified_parts[path].decode("utf-8"))
    set_title(visual_data, new_title)
    modified_parts[path] = json.dumps(visual_data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

changed_existing_paths = [
    path
    for path in sorted(original_parts)
    if modified_parts.get(path) != original_parts[path]
]
new_paths = sorted(set(modified_parts) - set(original_parts))
expected_existing = {kpi_path} | {visual_path(original_parts, visual_id) for visual_id in TITLE_UPDATES}

if set(changed_existing_paths) != expected_existing:
    raise RuntimeError(
        "Unexpected existing definitions changed.\n"
        f"Expected: {sorted(expected_existing)}\n"
        f"Detected: {changed_existing_paths}"
    )
if new_paths != [new_kpi_path]:
    raise RuntimeError(f"Unexpected new definitions: {new_paths}")
if [item.get("displayName") for item in sales_projections] != ["Revenue", "Units Sold", "Orders"]:
    raise RuntimeError("Sales KPI names failed validation.")
if [item.get("displayName") for item in coverage_projections] != ["Customers", "Products", "Categories"]:
    raise RuntimeError("Coverage KPI names failed validation.")

rollback_request_body = encode_definition(original_parts)
update_request_body = encode_definition(modified_parts)

print("\nKPI GROUPING VALIDATION PASSED")
print("KPI groups: Sales Performance / Business Coverage")
print("KPI names: Revenue, Units Sold, Orders, Customers, Products, Categories")
print("Chart titles updated: 5")
print("Pareto definitions changed: Titles only")
print("Top 3 definitions changed: Titles only")
print("Positions below KPI row changed: No")
print("Rollback stored: rollback_request_body")

request_headers = get_headers()
update_response = requests.post(
    UPDATE_URL,
    headers=request_headers,
    json=update_request_body,
    timeout=180,
)
print(f"Initial update status: {update_response.status_code}")
wait_for_operation(update_response, request_headers)

print("\nKPI GROUPING AND TITLES UPDATE COMPLETED")
print("Final status: Succeeded")
print("KPI visual groups: 2")
print("Chart titles updated: 5")
print("Other chart properties changed: No")
print("Semantic model changed: No")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
