"""Unified type generator for frontend, iOS, and bridge contracts.

This script consolidates generated artifacts derived from backend schemas:
- Exports Pydantic WebSocket schemas and the FastAPI OpenAPI spec
- Generates frontend Zod schemas, entity interfaces, and permission constants
- Generates iOS Swift models and permission constants
- Generates the snapper-mcp bridge wire-contract when explicitly requested

Usage:
    python scripts/generate_types.py --export       # Export JSON schemas only
    python scripts/generate_types.py --frontend     # Generate frontend Zod schemas
    python scripts/generate_types.py --ios          # Generate iOS Swift types
    python scripts/generate_types.py --bridge       # Generate bridge wire contract
    python scripts/generate_types.py --all          # Default main-repo targets
"""

import argparse
import inspect
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any
from typing import cast

from pydantic import BaseModel

from snapper.api.schemas.base import StrictDataSchema
from snapper.auth.domain.permissions import RESOURCE_PERMISSIONS as BACKEND_RESOURCE_PERMISSIONS
from snapper.auth.domain.permissions import ROLE_PERMISSIONS as BACKEND_ROLE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.infrastructure.security.path_validation import canonical_directory
from snapper.infrastructure.security.path_validation import resolve_path_within_root
from snapper.interface.websocket import schemas as ws_schemas
from snapper.interface.websocket.schemas import WSAuthCompleteResponse
from snapper.interface.websocket.schemas import WSAuthenticateRequest
from snapper.interface.websocket.schemas import WSAuthExpiredResponse
from snapper.interface.websocket.schemas import WSAuthFailedResponse
from snapper.interface.websocket.schemas import WSAuthOkResponse
from snapper.interface.websocket.schemas import WSAuthRequiredResponse
from snapper.interface.websocket.schemas import WSErrorResponse
from snapper.interface.websocket.schemas import WSPingRequest
from snapper.interface.websocket.schemas import WSPongResponse
from snapper.interface.websocket.schemas import WSReauthOkResponse
from snapper.interface.websocket.schemas import WSReauthRequest
from snapper.interface.websocket.schemas import WSReauthRequiredResponse
from snapper.interface.websocket.schemas import WSSubscribeRequest
from snapper.interface.websocket.schemas import WSSubscriptionSuccessResponse
from snapper.messaging.schemas import data as data_schemas
from snapper.messaging.schemas.data import AiResearchRequestFrameData
from snapper.messaging.schemas.data import AiReviewCapsViolationFrameData
from snapper.messaging.schemas.data import AiReviewDecisionAckFrameData
from snapper.messaging.schemas.data import AiReviewRequestFrameData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import SignalData
from snapper.server.app import create_app

JsonValue = dict[str, Any] | list[Any] | str | int | float | bool | None

_DEFS_REF_PREFIX = "#/definitions/"
_LEGACY_DEFS_REF_PREFIX = "#/$defs/"
_COMPONENTS_REF_PREFIX = "#/components/schemas/"
_USER_PROFILE_SCHEMAS = ("UserDirectoryProfile", "UserProfile")
_WS_SCHEMAS_FILE = "ws-schemas.json"
_OPENAPI_FILE = "openapi.json"
_PERMISSIONS_SWIFT_ENUMS = frozenset({"Permission"})
"""Enums authoritatively emitted by ``generate_ios_permissions`` into
``Permissions.swift``. They are excluded from the OpenAPI-driven
``APITypes.swift``/``WSMessages.swift`` generation so the module keeps a single
``Permission`` declaration. The OpenAPI schema now exposes ``Permission`` as a
top-level enum whose values (``read:market_data``) carry colons that are not
valid Swift identifier characters, so ``Permissions.swift`` is the only correct
source for it."""
_DEFS_KEY = "$defs"
_SHARED_ZOD_SCHEMA_NAMES = frozenset({"PositionDisplayFields"})
_SHARED_ZOD_NAMESPACE = "sharedSchemas"
_ORDER_IGNORED_REFS = frozenset({"PositionDisplayFields"})
_SHARED_ZOD_PATH = Path("frontend") / "src" / "lib" / "schemas" / "shared.generated.zod.ts"
_MIN_OMIT_PREFIX_FIELDS = 9
_MIN_FACTORED_FIELD_SPAN = 10
_FACTOR_SENTINEL = "__factor__"
_STRIP_ESLINT_DISABLE_TARGET = Path("frontend") / "src" / "types" / "ws.generated.ts"
_OPENAPI_TYPESCRIPT_TARGET = Path("frontend") / "src" / "types" / "api.generated.ts"
_SWIFT_HEADER_LINES = [
    "// This file was auto-generated from backend schemas.",
    "// DO NOT EDIT - regenerate with: make ios-gen-types",
    "",
    "import Foundation",
    "",
]
_TS_CONST_OBJECT_CLOSE = "} as const"

ENTITY_RENAMES: dict[str, str] = {}
DATA_SUFFIX = "Data"
SNAPSHOT_SUFFIX = "Snapshot"
REQUEST_SUFFIX = "Request"
ENTITY_EXCLUDE_FIELDS = {"type"}
ENTITY_UNION_ID_FIELDS = {"id", "order_id"}

SWIFT_KEYWORD_RENAMES: dict[str, str] = {
    "operator": "operatorRole",
    "open": "openStatus",
    "class": "classValue",
    "struct": "structValue",
    "enum": "enumValue",
    "protocol": "protocolValue",
    "extension": "extensionValue",
    "func": "funcValue",
    "var": "varValue",
    "let": "letValue",
    "import": "importValue",
    "return": "returnValue",
    "if": "ifValue",
    "else": "elseValue",
    "for": "forValue",
    "while": "whileValue",
    "switch": "switchValue",
    "case": "caseValue",
    "default": "defaultValue",
    "break": "breakValue",
    "continue": "continueValue",
    "in": "inValue",
    "true": "trueValue",
    "false": "falseValue",
    "nil": "nilValue",
    "self": "selfValue",
    "Self": "selfType",
    "super": "superValue",
    "init": "initValue",
    "deinit": "deinitValue",
    "get": "getValue",
    "set": "setValue",
    "willSet": "willSetValue",
    "didSet": "didSetValue",
    "throws": "throwsValue",
    "throw": "throwValue",
    "try": "tryValue",
    "catch": "catchValue",
    "as": "asValue",
    "is": "isValue",
    "Any": "anyValue",
    "Type": "typeValue",
    "static": "staticValue",
    "private": "privateValue",
    "public": "publicValue",
    "internal": "internalValue",
    "fileprivate": "fileprivateValue",
    "final": "finalValue",
    "override": "overrideValue",
    "mutating": "mutatingValue",
}


def fix_refs_pydantic(obj: JsonValue) -> JsonValue:
    """Convert Pydantic $defs refs to JSON Schema definitions format.

    Args:
        obj: JSON value to process for reference conversion.

    Returns:
        JSON value with converted references.
    """
    if isinstance(obj, dict):
        result: dict[str, JsonValue] = {}
        for key, value in obj.items():
            if (
                key == "$ref"
                and isinstance(value, str)
                and value.startswith(_LEGACY_DEFS_REF_PREFIX)
            ):
                result[key] = value.replace(_LEGACY_DEFS_REF_PREFIX, _DEFS_REF_PREFIX)
            else:
                result[key] = fix_refs_pydantic(value)
        return result
    if isinstance(obj, list):
        return [fix_refs_pydantic(item) for item in obj]
    return obj


def fix_refs_openapi(obj: JsonValue) -> JsonValue:
    """Convert OpenAPI $ref paths to JSON Schema definitions format.

    Args:
        obj: JSON value to process for reference conversion.

    Returns:
        JSON value with converted references.
    """
    if isinstance(obj, dict):
        result: dict[str, JsonValue] = {}
        for key, value in obj.items():
            if key == "$ref" and isinstance(value, str):
                if value.startswith(_COMPONENTS_REF_PREFIX):
                    result[key] = value.replace(_COMPONENTS_REF_PREFIX, _DEFS_REF_PREFIX)
                else:
                    result[key] = value
            else:
                result[key] = fix_refs_openapi(value)
        return result
    if isinstance(obj, list):
        return [fix_refs_openapi(item) for item in obj]
    return obj


def _process_property(
    prop_schema: JsonValue,
    const_fields: list[str],
    prop_name: str,
) -> JsonValue:
    """Process a single property schema, tracking const fields.

    Args:
        prop_schema: The property schema to process.
        const_fields: Accumulator for const field names (mutated in place).
        prop_name: Name of the property.

    Returns:
        Processed property schema.
    """
    if not isinstance(prop_schema, dict):
        return prop_schema
    processed_schema = prop_schema
    if "const" in prop_schema:
        const_fields.append(prop_name)
        if "default" in prop_schema:
            processed_schema = dict(prop_schema)
            del processed_schema["default"]
    return make_const_fields_required(processed_schema)


def _process_schema_value(
    key: str,
    value: JsonValue,
    const_fields: list[str],
) -> JsonValue:
    """Process a single key-value pair from a schema dict.

    Args:
        key: Schema key.
        value: Schema value.
        const_fields: Accumulator for const field names (mutated in place).

    Returns:
        Processed value.
    """
    if key == "properties" and isinstance(value, dict):
        return {
            prop_name: _process_property(prop_schema, const_fields, prop_name)
            for prop_name, prop_schema in value.items()
        }
    if isinstance(value, dict):
        return make_const_fields_required(value)
    if isinstance(value, list):
        return [
            make_const_fields_required(item) if isinstance(item, dict) else item for item in value
        ]
    return value


def _add_const_to_required(
    result: dict[str, JsonValue],
    const_fields: list[str],
) -> None:
    """Add const fields to the required list in place.

    Args:
        result: Schema result dict (mutated in place).
        const_fields: List of const field names to add.
    """
    required = result.get("required", [])
    if not isinstance(required, list):
        return
    for field in const_fields:
        if field not in required:
            required.append(field)
    result["required"] = required


def make_const_fields_required(schema: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Ensure const fields are in required list for proper discriminator handling.

    Args:
        schema: JSON Schema dictionary to process.

    Returns:
        Schema with const fields added to required list.
    """
    if not isinstance(schema, dict):
        return schema
    const_fields: list[str] = []
    result: dict[str, JsonValue] = {
        key: _process_schema_value(key, value, const_fields) for key, value in schema.items()
    }
    if const_fields:
        _add_const_to_required(result, const_fields)
    return result


def discover_ws_schemas() -> list[tuple[str, type[BaseModel]]]:
    """Auto-discover WebSocket schemas from snapper modules.

    Returns:
        List of tuples containing schema name and model class.
    """
    discovered: list[tuple[str, type[BaseModel]]] = []
    discovered.append(("WsMessageBase", StrictDataSchema))

    for name, obj in inspect.getmembers(data_schemas):
        if (
            inspect.isclass(obj)
            and issubclass(obj, StrictDataSchema)
            and obj is not StrictDataSchema
            and name.endswith("Data")
        ):
            discovered.append((name, cast(type[BaseModel], obj)))

    for name, obj in inspect.getmembers(ws_schemas):
        if (
            inspect.isclass(obj)
            and issubclass(obj, BaseModel)
            and obj is not BaseModel
            and name.startswith("WS")
        ):
            discovered.append((name, obj))

    return discovered


_PRIMITIVE_JSON_TYPES = frozenset({"string", "number", "integer", "boolean"})
_TS_AFFECTING_SCHEMA_KEYS = frozenset(
    {
        "const",
        "enum",
        "anyOf",
        "oneOf",
        "allOf",
        "$ref",
        "items",
        "properties",
    }
)


def strip_primitive_titles(schema: JsonValue) -> JsonValue:
    """Remove title from properties that are bare primitive types.

    When json-schema-to-typescript encounters ``{"title": "Open", "type": "number"}``,
    it emits ``export type Open = number`` which SonarCloud flags as a redundant
    type alias (S6564).  Stripping the title forces the tool to inline the primitive.

    Only strips title when the property has no TypeScript-affecting constraints
    (const, enum, anyOf, etc.) that would make a named alias meaningful.

    Args:
        schema: JSON Schema value to process (mutates nothing, returns a new tree).

    Returns:
        A copy of the schema with redundant titles removed.
    """
    if isinstance(schema, dict):
        result: dict[str, JsonValue] = {k: strip_primitive_titles(v) for k, v in schema.items()}
        type_value = result.get("type")
        has_primitive_type = isinstance(type_value, str) and type_value in _PRIMITIVE_JSON_TYPES
        has_title = "title" in result
        has_semantic_key = any(k in result for k in _TS_AFFECTING_SCHEMA_KEYS)
        if has_primitive_type and has_title and not has_semantic_key:
            del result["title"]
        return result
    if isinstance(schema, list):
        return [strip_primitive_titles(item) for item in schema]
    return schema


def export_ws_schemas(project_root: Path) -> Path:
    """Export WebSocket Pydantic schemas to JSON Schema.

    Args:
        project_root: Root directory of the project.

    Returns:
        Path to the generated JSON schema file.
    """
    output_path = project_root / "build" / _WS_SCHEMAS_FILE
    output_path.parent.mkdir(parents=True, exist_ok=True)
    schemas = discover_ws_schemas()

    all_definitions: dict[str, JsonValue] = {}

    for name, model in schemas:
        schema: dict[str, JsonValue] = model.model_json_schema(mode="serialization")
        if _DEFS_KEY in schema:
            defs_value = schema[_DEFS_KEY]
            if isinstance(defs_value, dict):
                for def_name, def_schema in defs_value.items():
                    all_definitions[def_name] = fix_refs_pydantic(def_schema)
            del schema[_DEFS_KEY]
        schema_fixed = fix_refs_pydantic(schema)
        if isinstance(schema_fixed, dict):
            all_definitions[name] = schema_fixed

    combined_schema: dict[str, JsonValue] = {
        "$schema": "https://json-schema.org/draft-07/schema#",
        "title": "WebSocket Messages",
        "description": "WebSocket message schemas for Snapper trading platform",
        "definitions": all_definitions,
        "oneOf": [{"$ref": f"{_DEFS_REF_PREFIX}{name}"} for name, _ in schemas],
    }
    combined_schema = make_const_fields_required(combined_schema)
    stripped = strip_primitive_titles(combined_schema)
    assert isinstance(stripped, dict)
    combined_schema = stripped

    with output_path.open("w", encoding="utf-8") as f:
        json.dump(combined_schema, f, indent=2)

    print(f"Exported {len(schemas)} WebSocket schemas to {output_path}")
    return output_path


def export_openapi_spec(project_root: Path) -> Path:
    """Export OpenAPI spec from FastAPI app.

    Args:
        project_root: Root directory of the project.

    Returns:
        Path to the generated OpenAPI spec file.
    """
    output_path = project_root / "build" / _OPENAPI_FILE
    output_path.parent.mkdir(parents=True, exist_ok=True)
    app = create_app()
    spec = app.openapi()

    with output_path.open("w", encoding="utf-8") as f:
        json.dump(spec, f, indent=2)

    print(f"Exported OpenAPI spec to {output_path}")
    return output_path


def _register_openapi_schema(
    name: str,
    fixed_schema: JsonValue,
    json_schema: dict[str, JsonValue],
) -> None:
    """Register a single OpenAPI schema into the combined JSON Schema document.

    Adds the fixed schema to the ``definitions`` mapping and appends a
    ``$ref`` entry to the ``oneOf`` list.  Both lookups are guarded by
    ``isinstance`` checks so the function is safe to call even when the
    parent document has an unexpected shape.

    Args:
        name: Schema name used as the definition key.
        fixed_schema: Schema dict with ``$ref`` paths already rewritten.
        json_schema: The combined JSON Schema document being assembled.
    """
    definitions = json_schema.get("definitions")
    one_of = json_schema.get("oneOf")
    if isinstance(definitions, dict):
        definitions[name] = fixed_schema
    if isinstance(one_of, list):
        one_of.append({"$ref": f"{_DEFS_REF_PREFIX}{name}"})


def export_openapi_schemas(project_root: Path) -> Path:
    """Export OpenAPI component schemas to combined JSON Schema format.

    Args:
        project_root: Root directory of the project.

    Returns:
        Path to the generated JSON schema file.
    """
    openapi_path = project_root / "build" / _OPENAPI_FILE
    output_path = project_root / "build" / "openapi-schemas.json"

    with openapi_path.open(encoding="utf-8") as f:
        openapi_spec = json.load(f)

    schemas = openapi_spec.get("components", {}).get("schemas", {})

    json_schema: dict[str, JsonValue] = {
        "$schema": "https://json-schema.org/draft-07/schema#",
        "title": "APITypes",
        "description": "API schemas for Snapper trading platform",
        "definitions": {},
        "oneOf": [],
    }

    for name, schema in schemas.items():
        fixed_schema = fix_refs_openapi(schema)
        _register_openapi_schema(name, fixed_schema, json_schema)

    with output_path.open("w", encoding="utf-8") as f:
        json.dump(json_schema, f, indent=2)

    print(f"Exported {len(schemas)} API schemas to {output_path}")
    return output_path


def to_camel_case(snake_str: str) -> str:
    """Convert snake_case to camelCase.

    Args:
        snake_str: String in snake_case format.

    Returns:
        String converted to camelCase format.
    """
    components = snake_str.split("_")
    return components[0] + "".join(x.title() for x in components[1:])


_SWIFT_SIMPLE_TYPE_MAP: dict[str, str] = {
    "integer": "Int",
    "number": "Double",
    "boolean": "Bool",
}


def _swift_string_type(prop: dict[str, Any], suffix: str) -> str:
    """Resolve Swift type for a JSON Schema string property.

    Args:
        prop: Property schema.
        suffix: Optional suffix (e.g., '?').

    Returns:
        Swift type string.
    """
    if prop.get("format") == "date-time":
        return f"Date{suffix}"
    return f"String{suffix}"


def _swift_object_type(prop: dict[str, Any], definitions: dict[str, Any], suffix: str) -> str:
    """Resolve Swift type for a JSON Schema object property.

    Args:
        prop: Property schema.
        definitions: Schema definitions for reference resolution.
        suffix: Optional suffix.

    Returns:
        Swift type string.
    """
    additional = prop.get("additionalProperties")
    if additional:
        if additional is True:
            return f"[String: AnyCodable]{suffix}"
        value_type = json_type_to_swift(additional, definitions, optional=False)
        return f"[String: {value_type}]{suffix}"
    return f"[String: AnyCodable]{suffix}"


def _swift_ref_type(prop: dict[str, Any], definitions: dict[str, Any], suffix: str) -> str:
    """Resolve Swift type for a JSON Schema $ref property.

    A ``$ref`` that targets a union definition (a top-level ``anyOf``/``oneOf``
    with no ``type: object`` and no ``enum``) resolves to ``AnyCodable`` instead
    of the bare definition name. Such unions are not emitted as named Swift
    types, so referring to them by name produces a dangling type and breaks
    ``Codable`` conformance of the enclosing struct. This mirrors the inline
    ``anyOf`` handling in ``_swift_anyof_type``. Object and enum targets keep
    their generated name.

    Args:
        prop: Property schema with $ref.
        definitions: Schema definitions for reference resolution.
        suffix: Optional suffix (e.g., '?').

    Returns:
        Swift type string.
    """
    ref_name = prop["$ref"].split("/")[-1]
    target = definitions.get(ref_name, {})
    is_union = (
        ("anyOf" in target or "oneOf" in target)
        and target.get("type") != "object"
        and "enum" not in target
    )
    if is_union:
        return f"AnyCodable{suffix}"
    return f"{ref_name}{suffix}"


def _swift_anyof_type(prop: dict[str, Any], definitions: dict[str, Any], _suffix: str) -> str:
    """Resolve Swift type for a JSON Schema anyOf property.

    Args:
        prop: Property schema with anyOf.
        definitions: Schema definitions for reference resolution.
        _suffix: Optional suffix (unused; kept for call-site symmetry).

    Returns:
        Swift type string.
    """
    types = prop["anyOf"]
    non_null = [t for t in types if t.get("type") != "null"]
    if len(non_null) == 1:
        return json_type_to_swift(non_null[0], definitions, optional=True)
    return "AnyCodable?"


def _swift_array_type(prop: dict[str, Any], definitions: dict[str, Any], suffix: str) -> str:
    """Resolve Swift type for a JSON Schema array property.

    Args:
        prop: Property schema with array type.
        definitions: Schema definitions for reference resolution.
        suffix: Optional suffix.

    Returns:
        Swift type string.
    """
    items = prop.get("items", {})
    item_type = json_type_to_swift(items, definitions, optional=False)
    return f"[{item_type}]{suffix}"


def json_type_to_swift(
    prop: dict[str, Any], definitions: dict[str, Any], optional: bool = True
) -> str:
    """Convert JSON Schema type to Swift type.

    Args:
        prop: Property schema from JSON Schema.
        definitions: Schema definitions for reference resolution.
        optional: Whether the type should be optional.

    Returns:
        Swift type string representation.
    """
    suffix = "?" if optional else ""

    if "$ref" in prop:
        return _swift_ref_type(prop, definitions, suffix)

    if "anyOf" in prop:
        return _swift_anyof_type(prop, definitions, suffix)

    if "allOf" in prop:
        return json_type_to_swift(prop["allOf"][0], definitions, optional)

    prop_type = prop.get("type")

    simple_type = _SWIFT_SIMPLE_TYPE_MAP.get(prop_type or "")
    if simple_type:
        return f"{simple_type}{suffix}"

    type_handlers: dict[str, Callable[..., str]] = {
        "string": lambda: _swift_string_type(prop, suffix),
        "array": lambda: _swift_array_type(prop, definitions, suffix),
        "object": lambda: _swift_object_type(prop, definitions, suffix),
    }
    handler = type_handlers.get(prop_type or "")
    if handler:
        return handler()

    return f"AnyCodable{suffix}"


SwiftPropertySpec = tuple[str, str, str, bool]


def _swift_struct_property_specs(
    schema: dict[str, Any], definitions: dict[str, Any]
) -> list[SwiftPropertySpec]:
    """Resolve Swift names and types for every schema property.

    Args:
        schema: JSON Schema definition for the struct.
        definitions: Schema definitions for reference resolution.

    Returns:
        Ordered property specifications for Swift rendering.
    """
    properties = schema.get("properties", {})
    required = set(schema.get("required", []))
    specs: list[SwiftPropertySpec] = []
    for property_name, property_schema in properties.items():
        swift_name = to_camel_case(property_name)
        is_required = property_name in required
        swift_type = json_type_to_swift(
            property_schema,
            definitions,
            optional=not is_required,
        )
        specs.append((property_name, swift_name, swift_type, is_required))
    return specs


_SWIFT_PROPERTY_KEYWORDS = frozenset(SWIFT_KEYWORD_RENAMES) | frozenset(
    {
        "associatedtype",
        "defer",
        "do",
        "fallthrough",
        "guard",
        "inout",
        "repeat",
        "rethrows",
        "subscript",
        "typealias",
        "where",
        "while",
        "fileprivate",
        "precedencegroup",
        "some",
        "any",
        "actor",
        "async",
        "await",
        "borrowing",
        "consuming",
        "distributed",
        "isolated",
        "nonisolated",
        "package",
        "sending",
    }
)


def _swift_property_identifier(name: str) -> str:
    """Escape Swift declaration keywords without changing their wire spelling.

    Args:
        name: Camel-cased property or coding-key identifier.

    Returns:
        A backtick-escaped keyword or the unchanged identifier.
    """
    return f"`{name}`" if name in _SWIFT_PROPERTY_KEYWORDS else name


def _swift_struct_field_lines(properties: list[SwiftPropertySpec]) -> list[str]:
    """Render stored properties for a generated Swift struct.

    Args:
        properties: Ordered Swift property specifications.

    Returns:
        Swift stored-property declarations.
    """
    return [
        f"    let {_swift_property_identifier(swift_name)}: {swift_type}"
        for _, swift_name, swift_type, _ in properties
    ]


def _swift_struct_coding_key_lines(properties: list[SwiftPropertySpec]) -> list[str]:
    """Render coding keys when a property name changes during camel-casing.

    Args:
        properties: Ordered Swift property specifications.

    Returns:
        CodingKeys declaration lines, or an empty list when unnecessary.
    """
    if all(swift_name == property_name for property_name, swift_name, _, _ in properties):
        return []
    lines = ["", "    enum CodingKeys: String, CodingKey {"]
    for property_name, swift_name, _, _ in properties:
        if swift_name == property_name:
            lines.append(f"        case {_swift_property_identifier(swift_name)}")
        else:
            lines.append(
                f'        case {_swift_property_identifier(swift_name)} = "{property_name}"'
            )
    lines.append("    }")
    return lines


def _deref_local_schema(schema: dict[str, Any], definitions: dict[str, Any]) -> dict[str, Any]:
    """Resolve a local JSON Schema ``$ref`` to its definition.

    Args:
        schema: Schema object that may contain ``$ref``.
        definitions: Schema definitions keyed by name.

    Returns:
        The referenced definition, or ``schema`` when it is not a local ref.
    """
    ref = schema.get("$ref")
    if not isinstance(ref, str):
        return schema
    target = definitions.get(ref.rsplit("/", 1)[-1])
    if isinstance(target, dict):
        return target
    return schema


def _ordered_allof_members(members: list[Any]) -> list[Any]:
    """Place object members before ``$ref`` members.

    Display-field components are referenced from ``allOf``. Emitting the
    payload's own properties first keeps generated Swift fields in their
    previous order, with the shared fields appended.

    Args:
        members: ``allOf`` members in schema order.

    Returns:
        Members with plain objects before references.
    """
    objects: list[Any] = []
    refs: list[Any] = []
    for member in members:
        if isinstance(member, dict) and isinstance(member.get("$ref"), str):
            refs.append(member)
        else:
            objects.append(member)
    return [*objects, *refs]


def _append_object_fields(
    schema: dict[str, Any],
    properties: dict[str, Any],
    required: list[Any],
) -> None:
    """Merge one object's properties and required names into accumulators.

    Args:
        schema: Object schema or a schema that may carry those keywords.
        properties: Accumulated properties in emission order.
        required: Accumulated required names in emission order.
    """
    member_properties = schema.get("properties")
    if isinstance(member_properties, dict):
        properties.update(member_properties)
    member_required = schema.get("required")
    if isinstance(member_required, list):
        required.extend(member_required)


def _flatten_schema_allof(schema: dict[str, Any], definitions: dict[str, Any]) -> dict[str, Any]:
    """Merge ``allOf`` members into one object schema.

    Swift structs stay flat so decoding matches the JSON object. A shared
    display component contributes its properties instead of becoming a
    nested value.

    Args:
        schema: JSON Schema definition, possibly composed with ``allOf``.
        definitions: Schema definitions for reference resolution.

    Returns:
        The original schema, or an object schema with merged properties.
    """
    members = schema.get("allOf")
    if not isinstance(members, list):
        return schema
    properties: dict[str, Any] = {}
    required: list[Any] = []
    for member in _ordered_allof_members(members):
        if not isinstance(member, dict):
            continue
        flat = _flatten_schema_allof(_deref_local_schema(member, definitions), definitions)
        _append_object_fields(flat, properties, required)
    _append_object_fields(schema, properties, required)
    return {**schema, "type": "object", "properties": properties, "required": required}


def _is_swift_struct_schema(schema: dict[str, Any]) -> bool:
    """Return whether a definition should be emitted as a Swift struct.

    Args:
        schema: JSON Schema definition.

    Returns:
        True for object schemas and for ``allOf`` compositions of objects.
    """
    return schema.get("type") == "object" or isinstance(schema.get("allOf"), list)


def generate_swift_struct(
    name: str, schema: dict[str, Any], definitions: dict[str, Any]
) -> list[str]:
    """Generate Swift struct from JSON Schema.

    Args:
        name: Name of the struct to generate.
        schema: JSON Schema definition for the struct.
        definitions: Schema definitions for reference resolution.

    Returns:
        List of Swift code lines for the struct.
    """
    schema = _flatten_schema_allof(schema, definitions)
    properties = _swift_struct_property_specs(schema, definitions)
    lines = [f"struct {name}: Codable, Sendable {{"]
    lines.extend(_swift_struct_field_lines(properties))
    lines.extend(_swift_struct_coding_key_lines(properties))
    lines.append("}")
    return lines


def _swift_enum_case_name(value: str) -> str:
    """Convert a JSON Schema string enum value into a valid Swift case identifier.

    Treats ``_``, ``:``, and ``-`` as word separators so scope strings
    (``read:market_data``) and hyphenated instrument literals
    (``BTC-USD-PERP``) produce valid lowerCamelCase Swift identifiers while
    preserving the exact wire string as the raw value.

    Args:
        value: Raw wire string from the schema enum.

    Returns:
        Valid Swift identifier, renamed via ``SWIFT_KEYWORD_RENAMES`` when needed.
    """
    normalized = value.replace(":", "_").replace("-", "_")
    if normalized.isupper():
        normalized = normalized.lower()
    swift_case = to_camel_case(normalized)
    return SWIFT_KEYWORD_RENAMES.get(swift_case, swift_case)


def _generate_swift_user_role(values: list[str]) -> list[str]:
    """Generate an open role value that preserves additive backend identities.

    Args:
        values: Known backend role strings in schema order.

    Returns:
        Swift code preserving unknown strings without recognizing new roles.
    """
    case_names = [_swift_enum_case_name(value) for value in values]
    constants = [
        f'    static let {case_name} = UserRole(rawValue: "{value}")'
        for case_name, value in zip(case_names, values, strict=True)
    ]
    return [
        "struct UserRole: RawRepresentable, Hashable, Codable, CaseIterable, Sendable {",
        "    let rawValue: String",
        "",
        "    init(rawValue: String) {",
        "        self.rawValue = rawValue",
        "    }",
        "",
        *constants,
        "",
        "    static let allCases: [UserRole] = [",
        *(f"        .{case_name}," for case_name in case_names),
        "    ]",
        "",
        "    var isKnown: Bool {",
        "        Self.allCases.contains(self)",
        "    }",
        "",
        "    init(from decoder: Decoder) throws {",
        "        let container = try decoder.singleValueContainer()",
        "        rawValue = try container.decode(String.self)",
        "    }",
        "",
        "    func encode(to encoder: Encoder) throws {",
        "        var container = encoder.singleValueContainer()",
        "        try container.encode(rawValue)",
        "    }",
        "}",
    ]


def generate_swift_enum(name: str, values: list[str]) -> list[str]:
    """Generate a Swift enum or forward-compatible authenticated role value.

    ``UserRole`` is an open string value so newly added backend roles do not
    invalidate otherwise valid authentication responses. Recognition remains
    explicit through its generated ``isKnown`` property.

    ``_``, ``:``, and ``-`` are treated as word separators when deriving the
    Swift case identifier so scope-style values (``read:market_data``) and
    hyphenated contract literals (``BTC-USD-PERP``) become valid camelCase
    identifiers while their raw values keep the exact wire strings.

    Args:
        name: Name of the enum to generate.
        values: List of enum case values.

    Returns:
        List of Swift code lines for the enum.
    """
    if name == "UserRole":
        return _generate_swift_user_role(values)
    lines: list[str] = []
    lines.append(f"enum {name}: String, Codable, Sendable {{")
    for value in values:
        swift_case = _swift_enum_case_name(value)
        if swift_case != value:
            lines.append(f'    case {swift_case} = "{value}"')
        else:
            lines.append(f"    case {swift_case}")
    lines.append("}")
    return lines


def get_any_codable_helper() -> list[str]:
    """Get AnyCodable helper struct for Swift.

    Returns:
        List of Swift code lines for the AnyCodable helper struct.
    """
    return [
        "struct AnyCodable: Codable, @unchecked Sendable {",
        "    let value: Any",
        "",
        "    init(_ value: Any) {",
        "        self.value = value",
        "    }",
        "",
        "    init(from decoder: Decoder) throws {",
        "        let container = try decoder.singleValueContainer()",
        "        if container.decodeNil() {",
        "            value = NSNull()",
        "        } else if let bool = try? container.decode(Bool.self) {",
        "            value = bool",
        "        } else if let int = try? container.decode(Int.self) {",
        "            value = int",
        "        } else if let double = try? container.decode(Double.self) {",
        "            value = double",
        "        } else if let string = try? container.decode(String.self) {",
        "            value = string",
        "        } else if let array = try? container.decode([AnyCodable].self) {",
        "            value = array.map { $0.value }",
        "        } else if let dict = try? container.decode([String: AnyCodable].self) {",
        "            value = dict.mapValues { $0.value }",
        "        } else {",
        (
            "            throw DecodingError.dataCorruptedError(in: container, "
            'debugDescription: "Cannot decode AnyCodable")'
        ),
        "        }",
        "    }",
        "",
        "    func encode(to encoder: Encoder) throws {",
        "        var container = encoder.singleValueContainer()",
        "        switch value {",
        "        case is NSNull:",
        "            try container.encodeNil()",
        "        case let bool as Bool:",
        "            try container.encode(bool)",
        "        case let int as Int:",
        "            try container.encode(int)",
        "        case let double as Double:",
        "            try container.encode(double)",
        "        case let string as String:",
        "            try container.encode(string)",
        "        case let array as [Any]:",
        "            try container.encode(array.map { AnyCodable($0) })",
        "        case let dict as [String: Any]:",
        "            try container.encode(dict.mapValues { AnyCodable($0) })",
        "        default:",
        "            try container.encodeNil()",
        "        }",
        "    }",
        "}",
        "",
    ]


def _collect_top_level_enums(
    definitions: dict[str, Any],
    lines: list[str],
    generated_enums: set[str],
) -> None:
    """Emit Swift enums for named string enum and singleton const definitions.

    Args:
        definitions: JSON Schema definitions dict.
        lines: Mutable output lines list.
        generated_enums: Mutable set of already-generated enum names.
    """
    for name, type_schema in definitions.items():
        if type_schema.get("type") != "string" or name in generated_enums:
            continue
        if "enum" in type_schema:
            values = type_schema["enum"]
        elif isinstance(type_schema.get("const"), str):
            values = [type_schema["const"]]
        else:
            continue
        lines.extend(generate_swift_enum(name, values))
        lines.append("")
        generated_enums.add(name)


def _collect_inline_enums(
    definitions: dict[str, Any],
    lines: list[str],
    generated_enums: set[str],
) -> None:
    """Emit Swift enums for inline string enum properties on object definitions.

    Args:
        definitions: JSON Schema definitions dict.
        lines: Mutable output lines list.
        generated_enums: Mutable set of already-generated enum names.
    """
    for name, type_schema in definitions.items():
        flat = _flatten_schema_allof(type_schema, definitions)
        if flat.get("type") != "object":
            continue
        for prop_name, prop_schema in flat.get("properties", {}).items():
            if "enum" not in prop_schema or prop_schema.get("type") != "string":
                continue
            enum_name = f"{name}{prop_name.title().replace('_', '')}"
            if enum_name not in generated_enums:
                lines.extend(generate_swift_enum(enum_name, prop_schema["enum"]))
                lines.append("")
                generated_enums.add(enum_name)


def _collect_structs(
    definitions: dict[str, Any],
    lines: list[str],
    generated_structs: set[str] | None = None,
) -> set[str]:
    """Emit Swift structs for object definitions.

    Args:
        definitions: JSON Schema definitions dict.
        lines: Mutable output lines list.
        generated_structs: Struct names already emitted to skip.

    Returns:
        Set of struct names generated in this call.
    """
    skip = set(generated_structs or ())
    emitted: set[str] = set()
    for name, type_schema in definitions.items():
        if not _is_swift_struct_schema(type_schema):
            continue
        if name in skip:
            continue
        lines.extend(generate_swift_struct(name, type_schema, definitions))
        lines.append("")
        emitted.add(name)
    return emitted


def generate_swift_types(
    _project_root: Path,
    schema_path: Path,
    output_path: Path,
    include_any_codable: bool = True,
    exclude_enums: set[str] | None = None,
    exclude_structs: set[str] | None = None,
) -> tuple[set[str], set[str]]:
    """Generate Swift types from JSON Schema.

    Args:
        _project_root: Root directory argument accepted by the public helper.
        schema_path: Path to the JSON Schema file.
        output_path: Path for the generated Swift file.
        include_any_codable: Whether to include the AnyCodable helper.
        exclude_enums: Enum names already emitted in another file to skip here.
        exclude_structs: Struct names already emitted in another file to skip.

    Returns:
        Tuple of (enum names, struct names) generated in this file.
    """
    with schema_path.open(encoding="utf-8") as f:
        schema = json.load(f)

    definitions = schema.get("definitions", {})

    lines: list[str] = [*_SWIFT_HEADER_LINES]
    if include_any_codable:
        lines.extend(get_any_codable_helper())

    generated_enums: set[str] = set(exclude_enums or ())
    _collect_top_level_enums(definitions, lines, generated_enums)
    _collect_inline_enums(definitions, lines, generated_enums)
    emitted_structs = _collect_structs(definitions, lines, exclude_structs)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"Generated {output_path} ({len(definitions)} types)")
    return generated_enums - (exclude_enums or set()), emitted_structs


def generate_ios_types(project_root: Path) -> None:
    """Generate Swift types for iOS from JSON schemas.

    Args:
        project_root: Root directory of the project.
    """
    ios_gen_dir = project_root / "ios" / "Snapper" / "Models" / "Generated"
    ios_gen_dir.mkdir(parents=True, exist_ok=True)

    any_codable_path = ios_gen_dir / "AnyCodable.swift"
    any_codable_lines = [*_SWIFT_HEADER_LINES]
    any_codable_lines.extend(get_any_codable_helper())
    any_codable_path.write_text("\n".join(any_codable_lines), encoding="utf-8")
    print(f"Generated {any_codable_path}")

    ws_schema_path = project_root / "build" / _WS_SCHEMAS_FILE

    api_schema_path = project_root / "build" / "openapi-schemas.json"
    api_enums: set[str] = set()
    api_structs: set[str] = set()
    if api_schema_path.exists():
        api_enums, api_structs = generate_swift_types(
            project_root,
            api_schema_path,
            ios_gen_dir / "APITypes.swift",
            include_any_codable=False,
            exclude_enums=set(_PERMISSIONS_SWIFT_ENUMS),
        )

    if ws_schema_path.exists():
        generate_swift_types(
            project_root,
            ws_schema_path,
            ios_gen_dir / "WSMessages.swift",
            include_any_codable=False,
            exclude_enums=api_enums | set(_PERMISSIONS_SWIFT_ENUMS),
            exclude_structs=api_structs,
        )

    generate_ios_permissions(project_root)


_ZOD_SIMPLE_TYPE_MAP: dict[str, str] = {
    "integer": "z.number().int()",
    "number": "z.number()",
    "boolean": "z.boolean()",
    "null": "z.null()",
}

_ZOD_STRING_FORMAT_MAP: dict[str, str] = {
    "date-time": "z.iso.datetime()",
    "uuid": "z.string().uuid()",
    "email": "z.string().email()",
}


def _zod_anyof_type(prop: dict[str, Any], definitions: dict[str, Any]) -> str:
    """Resolve Zod type for an anyOf JSON Schema property.

    Args:
        prop: Property schema containing 'anyOf'.
        definitions: Schema definitions for reference resolution.

    Returns:
        Zod type string.
    """
    types = prop["anyOf"]
    non_null = [t for t in types if t.get("type") != "null"]
    has_null = any(t.get("type") == "null" for t in types)
    if len(non_null) == 1:
        base = json_type_to_zod(non_null[0], True, definitions)
        return f"{base}.nullable()" if has_null else base
    zod_types = [json_type_to_zod(t, True, definitions) for t in non_null]
    union = f"z.union([{', '.join(zod_types)}])"
    return f"{union}.nullable()" if has_null else union


def _zod_string_type(prop: dict[str, Any]) -> str:
    """Resolve Zod type for a JSON Schema string property.

    Args:
        prop: Property schema with type 'string'.

    Returns:
        Zod type string.
    """
    if "const" in prop:
        return f"z.literal('{prop['const']}')"
    prop_format = prop.get("format")
    if prop_format in _ZOD_STRING_FORMAT_MAP:
        return _ZOD_STRING_FORMAT_MAP[prop_format]
    if "enum" in prop:
        enum_values = ", ".join(f"'{v}'" for v in prop["enum"])
        return f"z.enum([{enum_values}])"
    result = "z.string()"
    min_length = prop.get("minLength")
    max_length = prop.get("maxLength")
    if min_length is not None:
        result += f".refine(hasAtLeastUnicodeCodePoints({min_length}))"
    if max_length is not None:
        result += f".refine(hasAtMostUnicodeCodePoints({max_length}))"
    return result


def _zod_array_or_tuple_type(prop: dict[str, Any], definitions: dict[str, Any]) -> str:
    """Resolve Zod type for a JSON Schema array property.

    A fixed-length tuple emitted by Pydantic for ``tuple[T1, T2, ...]``
    carries a ``prefixItems`` list describing each positional type. Map
    that to ``z.tuple([...])`` so runtime validation enforces the
    length + per-position type instead of degrading to
    ``z.array(z.unknown())``.

    A variable-length array (no ``prefixItems``) keeps the historical
    ``z.array(item_type)`` emission, with ``item_type`` derived from
    the ``items`` schema.

    Args:
        prop: Property schema with type ``array``.
        definitions: Schema definitions for reference resolution.

    Returns:
        Zod type string, either ``z.tuple([...])`` or
        ``z.array(...)``.
    """
    prefix_items = prop.get("prefixItems")
    if isinstance(prefix_items, list) and prefix_items:
        positional = [json_type_to_zod(item, True, definitions) for item in prefix_items]
        return f"z.tuple([{', '.join(positional)}])"
    items = prop.get("items", {})
    item_type = json_type_to_zod(items, True, definitions)
    return f"z.array({item_type})"


def _zod_object_type(prop: dict[str, Any], definitions: dict[str, Any]) -> str:
    """Resolve Zod type for a JSON Schema object property.

    Args:
        prop: Property schema with type 'object'.
        definitions: Schema definitions for reference resolution.

    Returns:
        Zod type string.
    """
    if "properties" in prop:
        return generate_zod_object_schema(prop, definitions)
    additional = prop.get("additionalProperties")
    _zod_record_unknown = "z.record(z.string(), z.unknown())"
    if additional:
        if additional is True:
            return _zod_record_unknown
        value_type = json_type_to_zod(additional, True, definitions)
        return f"z.record(z.string(), {value_type})"
    return _zod_record_unknown


def json_type_to_zod(prop: dict[str, Any], required: bool, definitions: dict[str, Any]) -> str:
    """Convert JSON Schema type to Zod type.

    Args:
        prop: Property schema from JSON Schema.
        required: Whether the field is required.
        definitions: Schema definitions for reference resolution.

    Returns:
        Zod type string representation.
    """
    if "$ref" in prop:
        ref_name = prop["$ref"].split("/")[-1]
        if ref_name in _RECURSIVE_JSON_TYPES:
            if ref_name == "JsonObject":
                return _ZOD_JSON_RECORD
            return "z.unknown()"
        return f"{ref_name}Schema"
    if "anyOf" in prop:
        return _zod_anyof_type(prop, definitions)
    if "allOf" in prop:
        return json_type_to_zod(prop["allOf"][0], required, definitions)
    prop_type = prop.get("type")
    if prop_type in _ZOD_SIMPLE_TYPE_MAP:
        return _ZOD_SIMPLE_TYPE_MAP[prop_type]
    if prop_type == "string":
        return _zod_string_type(prop)
    if prop_type == "array":
        return _zod_array_or_tuple_type(prop, definitions)
    if prop_type == "object":
        return _zod_object_type(prop, definitions)
    return "z.unknown()"


def _zod_field_pairs(
    schema: dict[str, Any],
    definitions: dict[str, Any],
) -> list[tuple[str, str]]:
    """Return object fields as ``(name, zod type)`` pairs.

    Args:
        schema: JSON Schema object definition.
        definitions: Schema definitions for reference resolution.

    Returns:
        Fields in schema order. Optional fields already include ``.optional()``.
    """
    properties = schema.get("properties", {})
    required_fields = set(schema.get("required", []))
    pairs: list[tuple[str, str]] = []
    for name, prop in properties.items():
        has_default = "default" in prop
        default_is_none = has_default and prop.get("default") is None
        is_required = name in required_fields or (has_default and not default_is_none)
        zod_type = json_type_to_zod(prop, is_required, definitions)
        if not is_required:
            zod_type = f"{zod_type}.optional()"
        pairs.append((name, zod_type))
    return pairs


def _pairs_object_expr(pairs: list[tuple[str, str]]) -> str:
    """Return a Zod object expression for concrete fields.

    Args:
        pairs: Field name and Zod type pairs.

    Returns:
        ``z.object({...})`` expression without ``.strict()``.
    """
    fields = "\n".join(f"    {name}: {zod_type}," for name, zod_type in pairs)
    return f"z.object({{\n{fields}\n  }})"


def _pairs_shape_literal(pairs: list[tuple[str, str]]) -> str:
    """Return an object literal suitable for Zod ``extend``.

    Args:
        pairs: Field name and Zod type pairs.

    Returns:
        A TypeScript object literal.
    """
    fields = "\n".join(f"    {name}: {zod_type}," for name, zod_type in pairs)
    return f"{{\n{fields}\n  }}"


def _zod_object_expr(schema: dict[str, Any], definitions: dict[str, Any]) -> str:
    """Return a Zod object expression without the strict modifier.

    Args:
        schema: JSON Schema object definition.
        definitions: Schema definitions for reference resolution.

    Returns:
        ``z.object({...})`` expression.
    """
    return _pairs_object_expr(_zod_field_pairs(schema, definitions))


def generate_zod_object_schema(schema: dict[str, Any], definitions: dict[str, Any]) -> str:
    """Generate Zod object schema from JSON Schema.

    Args:
        schema: JSON Schema object definition.
        definitions: Schema definitions for reference resolution.

    Returns:
        Zod object schema string.
    """
    return f"{_zod_object_expr(schema, definitions)}.strict()"


def _zod_ref_object_allof(schema: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    """Return a shared ``$ref`` and object body from a two-member ``allOf``.

    Args:
        schema: JSON Schema definition that may be an ``allOf`` composition.

    Returns:
        Reference name and the object member, or ``None`` for other shapes.
    """
    members = schema.get("allOf")
    if not isinstance(members, list) or len(members) != 2:
        return None
    ref_member, object_member = members
    if not isinstance(ref_member, dict) or not isinstance(object_member, dict):
        return None
    ref = ref_member.get("$ref")
    if not isinstance(ref, str) or object_member.get("type") != "object":
        return None
    return ref.rsplit("/", 1)[-1], object_member


def _zod_extend_binding(ref_name: str, shared_names: frozenset[str]) -> str:
    """Return the Zod value used for an allOf extend.

    Args:
        ref_name: Component name referenced by the first allOf member.
        shared_names: Components imported from the shared module. Their
            re-exports in the API file are cast, so ``.shape`` is read
            from the namespace instead of the local binding.

    Returns:
        ``sharedSchemas.{Name}Schema`` or ``{Name}Schema``.
    """
    if ref_name in shared_names:
        return f"{_SHARED_ZOD_NAMESPACE}.{ref_name}Schema"
    return f"{ref_name}Schema"


def _zod_definition_expr(
    name: str,
    schema: dict[str, Any],
    definitions: dict[str, Any],
    shared_names: frozenset[str] = frozenset(),
) -> str:
    """Return the Zod expression for one named schema.

    Args:
        name: Schema name.
        schema: JSON Schema definition.
        definitions: Schema definitions for reference resolution.
        shared_names: Components whose extend bindings are read from the
            shared namespace.

    Returns:
        Zod expression without a declaration keyword.
    """
    if name in _RECURSIVE_JSON_TYPES:
        if name == "JsonObject":
            return "z.record(z.string(), z.any())"
        return "z.unknown()"
    if schema.get("type") == "string" and "enum" in schema:
        enum_values = ", ".join(f"'{v}'" for v in schema["enum"])
        return f"z.enum([{enum_values}])"
    composed = _zod_ref_object_allof(schema)
    if composed is not None:
        ref_name, body = composed
        body_expr = _zod_object_expr(body, definitions)
        binding = _zod_extend_binding(ref_name, shared_names)
        return f"{body_expr}.extend({binding}.shape).strict()"
    if schema.get("type") == "object":
        return generate_zod_object_schema(schema, definitions)
    if schema.get("type") == "array":
        items = schema.get("items", {})
        item_type = json_type_to_zod(items, True, definitions)
        return f"z.array({item_type})"
    return json_type_to_zod(schema, True, definitions)


def generate_zod_schema_definition(
    name: str,
    schema: dict[str, Any],
    definitions: dict[str, Any],
    exported: bool = True,
    shared_names: frozenset[str] = frozenset(),
) -> str:
    """Generate Zod schema definition from JSON Schema.

    Args:
        name: Name of the schema to generate.
        schema: JSON Schema definition.
        definitions: Schema definitions for reference resolution.
        exported: When ``True``, emit ``export const {Name}Schema = ...``;
            when ``False``, emit ``const _{Name}RawSchema = ...`` so a
            downstream wrapper can re-cast the schema's inferred type
            before re-exporting under the original name. The REST API
            generator uses ``exported=False`` to align Zod's inferred
            output with openapi-typescript's exact-optional emission;
            the WebSocket generator keeps the default ``exported=True``.
        shared_names: Components whose extend bindings are read from the
            shared namespace.

    Returns:
        Zod schema definition statement.
    """
    decl_name = f"{name}Schema" if exported else f"_{name}RawSchema"
    decl_prefix = "export const " if exported else "const "
    expression = _zod_definition_expr(name, schema, definitions, shared_names)
    return f"{decl_prefix}{decl_name} = {expression}"


def _build_schema_deps(
    schemas: dict[str, Any],
    ref_prefix: str,
) -> dict[str, set[str]]:
    """Build a dependency graph from schema $ref references.

    Args:
        schemas: Dictionary of schema definitions.
        ref_prefix: Reference prefix to match in schema references.

    Returns:
        Mapping from schema name to its set of dependencies.
    """
    deps: dict[str, set[str]] = {}
    for name, schema in schemas.items():
        schema_str = json.dumps(schema)
        deps[name] = {
            other
            for other in schemas
            if other != name and f'"$ref": "{ref_prefix}{other}"' in schema_str
        }
    return deps


def topological_sort_schemas(
    schemas: dict[str, Any],
    ref_prefix: str,
    ignore_refs: frozenset[str] = frozenset(),
) -> list[str]:
    """Topological sort for Zod schema generation order.

    Args:
        schemas: Dictionary of schema definitions.
        ref_prefix: Reference prefix to match in schema references.
        ignore_refs: Reference names removed from the graph before sorting.
            ``PositionDisplayFields`` is ignored so adopting that shared
            component does not move payloads that previously had no deps.

    Returns:
        List of schema names in dependency order.
    """
    deps = _build_schema_deps(schemas, ref_prefix)
    for name in deps:
        deps[name] -= ignore_refs
    result: list[str] = []
    no_deps = [n for n, d in deps.items() if not d]
    while no_deps:
        name = no_deps.pop(0)
        result.append(name)
        for other, other_deps in deps.items():
            if name in other_deps:
                other_deps.remove(name)
                if not other_deps and other not in result:
                    no_deps.append(other)
    remaining = [n for n in schemas if n not in result]
    result.extend(remaining)
    return result


def _canonical_zod_object(schema: dict[str, Any]) -> dict[str, Any]:
    """Reduce a component to the keywords that affect Zod object emission.

    Args:
        schema: JSON Schema component.

    Returns:
        Object schema containing properties and, when present, required names.
    """
    properties = schema.get("properties")
    required = schema.get("required")
    canonical: dict[str, Any] = {
        "type": "object",
        "properties": properties if isinstance(properties, dict) else {},
    }
    if isinstance(required, list) and required:
        canonical["required"] = required
    return canonical


def _shared_zod_names(schemas: dict[str, Any]) -> list[str]:
    """Return allowlisted Zod components present in one schema document.

    Args:
        schemas: Named JSON Schema definitions.

    Returns:
        Allowlisted component names in document order. Used when only one
        of the WebSocket and OpenAPI documents is available.
    """
    return [name for name in schemas if name in _SHARED_ZOD_SCHEMA_NAMES]


def _load_json_object(path: Path) -> dict[str, Any] | None:
    """Return a JSON object from ``path`` when the file exists.

    Args:
        path: JSON file path.

    Returns:
        Parsed object, or ``None`` when the file is missing or not an object.
    """
    if not path.exists():
        return None
    with open(path, encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        return None
    return payload


def _ws_definitions(document: dict[str, Any]) -> dict[str, Any]:
    """Return WebSocket schema definitions from an exported document.

    Args:
        document: Parsed ``ws-schemas.json`` object.

    Returns:
        Named definitions, or an empty map when the document has none.
    """
    definitions = document.get("definitions", {})
    if not isinstance(definitions, dict):
        return {}
    return definitions


def _openapi_components(document: dict[str, Any]) -> dict[str, Any]:
    """Return OpenAPI component schemas from an exported document.

    Args:
        document: Parsed ``openapi.json`` object.

    Returns:
        Named component schemas, or an empty map when the document has none.
    """
    components = document.get("components")
    if not isinstance(components, dict):
        return {}
    schemas = components.get("schemas", {})
    if not isinstance(schemas, dict):
        return {}
    return schemas


def _paired_schema_documents(project_root: Path) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """Return WebSocket and OpenAPI schemas when both documents exist.

    Args:
        project_root: Repository root.

    Returns:
        Definition map and component map, or ``None`` when either document
        is missing or empty.
    """
    ws_document = _load_json_object(project_root / "build" / _WS_SCHEMAS_FILE)
    api_document = _load_json_object(project_root / "build" / _OPENAPI_FILE)
    if ws_document is None or api_document is None:
        return None
    ws_schemas = _ws_definitions(ws_document)
    api_schemas = _openapi_components(api_document)
    if not ws_schemas or not api_schemas:
        return None
    return ws_schemas, api_schemas


def _expression_matches(name: str, left: dict[str, Any], right: dict[str, Any]) -> bool:
    """Return whether two documents emit the same Zod expression for ``name``.

    Args:
        name: Component name.
        left: Schema map, usually the WebSocket definitions.
        right: Schema map, usually the OpenAPI components.

    Returns:
        ``True`` when both documents define ``name`` and the Zod text matches.
    """
    left_schema = left.get(name)
    right_schema = right.get(name)
    if not isinstance(left_schema, dict) or not isinstance(right_schema, dict):
        return False
    return _zod_definition_expr(name, left_schema, left) == _zod_definition_expr(
        name, right_schema, right
    )


def _collect_schema_ref_names(node: object, refs: set[str]) -> None:
    """Collect component names referenced by ``$ref`` values.

    Args:
        node: JSON Schema node.
        refs: Set that receives the last path segment of each ``$ref``.
    """
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str) and "/" in value:
                refs.add(value.rsplit("/", 1)[-1])
            else:
                _collect_schema_ref_names(value, refs)
        return
    if isinstance(node, list):
        for item in node:
            _collect_schema_ref_names(item, refs)


def _schema_ref_names(schema: dict[str, Any]) -> set[str]:
    """Return component names a schema references.

    Args:
        schema: JSON Schema definition.

    Returns:
        Referenced component names.
    """
    refs: set[str] = set()
    _collect_schema_ref_names(schema, refs)
    return refs


def _refs_stay_inside(schema: object, shared: set[str]) -> bool:
    """Return whether a schema's references are shared or inlined.

    Args:
        schema: JSON Schema definition.
        shared: Component names selected for the shared module.

    Returns:
        ``True`` when every ``$ref`` points at ``shared`` or at a recursive
        JSON type whose Zod form is inlined.
    """
    if not isinstance(schema, dict):
        return False
    external = _schema_ref_names(schema) - shared - _RECURSIVE_JSON_TYPES
    return not external


def _closed_shared_names(ws_schemas: dict[str, Any], api_schemas: dict[str, Any]) -> list[str]:
    """Return components both documents emit identically, refs included.

    Args:
        ws_schemas: WebSocket schema definitions.
        api_schemas: OpenAPI component schemas.

    Returns:
        Matching names in WebSocket document order. A match that references
        a component outside the match set is dropped, then the check repeats.
    """
    shared = {name for name in ws_schemas if _expression_matches(name, ws_schemas, api_schemas)}
    while True:
        retained = {name for name in shared if _refs_stay_inside(ws_schemas[name], shared)}
        if retained == shared:
            break
        shared = retained
    return [name for name in ws_schemas if name in shared]


def _ordered_shared_names(
    schemas: dict[str, Any],
    names: list[str],
    ref_prefix: str,
) -> list[str]:
    """Return shared names in dependency order.

    Args:
        schemas: Schema map that owns ``names``.
        names: Shared component names.
        ref_prefix: Reference prefix used by ``schemas``.

    Returns:
        ``names`` sorted so a component appears after the components it extends.
    """
    subset = {name: schemas[name] for name in names}
    return topological_sort_schemas(subset, ref_prefix)


def _shared_module_inputs(
    project_root: Path,
    local_schemas: dict[str, Any],
) -> tuple[list[str], dict[str, Any], bool]:
    """Choose the schemas written to the shared Zod module.

    Args:
        project_root: Repository root.
        local_schemas: Schemas owned by the generator that is writing.

    Returns:
        Names in emission order, the schema map to render, and ``True`` when
        only one document exists and object keywords must be canonicalized.
        When both documents exist the text is rendered from the WebSocket
        definitions so both generators write the same bytes.
    """
    paired = _paired_schema_documents(project_root)
    if paired is None:
        return _shared_zod_names(local_schemas), local_schemas, True
    ws_schemas, api_schemas = paired
    names = _closed_shared_names(ws_schemas, api_schemas)
    ordered = _ordered_shared_names(ws_schemas, names, _DEFS_REF_PREFIX)
    return ordered, ws_schemas, False


def _plain_object_pairs(
    schema: object,
    definitions: dict[str, Any],
) -> list[tuple[str, str]] | None:
    """Return field pairs for a plain object schema.

    Args:
        schema: JSON Schema value.
        definitions: Schema definitions for reference resolution.

    Returns:
        Field pairs, or ``None`` when ``schema`` is not a plain object.
        ``allOf`` compositions keep their extend form instead.
    """
    if not isinstance(schema, dict):
        return None
    if schema.get("type") != "object" or "properties" not in schema or "allOf" in schema:
        return None
    return _zod_field_pairs(schema, definitions)


def _longest_contiguous_match(
    left: list[tuple[str, str]],
    right: list[tuple[str, str]],
) -> tuple[tuple[str, str], ...]:
    """Return the longest identical run of fields shared by two objects.

    Args:
        left: Field pairs of the first object.
        right: Field pairs of the second object.

    Returns:
        The longest contiguous run. Factored placeholders are not part of a run.
    """
    best: tuple[tuple[str, str], ...] = ()
    for index, left_field in enumerate(left):
        if left_field[0] == _FACTOR_SENTINEL:
            continue
        for offset, right_field in enumerate(right):
            if left_field != right_field or right_field[0] == _FACTOR_SENTINEL:
                continue
            length = 1
            while (
                index + length < len(left)
                and offset + length < len(right)
                and left[index + length] == right[offset + length]
                and left[index + length][0] != _FACTOR_SENTINEL
            ):
                length += 1
            if length > len(best):
                best = tuple(left[index : index + length])
    return best


def _longest_repeated_span(
    field_map: dict[str, list[tuple[str, str]]],
) -> tuple[tuple[str, str], ...] | None:
    """Return a field run long enough to factor out of the shared module.

    Args:
        field_map: Object fields keyed by component name.

    Returns:
        The longest run of at least ``_MIN_FACTORED_FIELD_SPAN`` fields that
        two components share, or ``None`` when no run is that long.
    """
    best: tuple[tuple[str, str], ...] = ()
    names = list(field_map)
    for index, left_name in enumerate(names):
        left = field_map[left_name]
        for right_name in names[index + 1 :]:
            span = _longest_contiguous_match(left, field_map[right_name])
            if len(span) > len(best):
                best = span
    if len(best) < _MIN_FACTORED_FIELD_SPAN:
        return None
    return best


def _span_owners(
    field_map: dict[str, list[tuple[str, str]]],
    span: tuple[tuple[str, str], ...],
) -> list[str]:
    """Return components whose fields contain ``span`` contiguously.

    Args:
        field_map: Object fields keyed by component name.
        span: Field run to find.

    Returns:
        Component names in ``field_map`` order.
    """
    width = len(span)
    owners: list[str] = []
    for name, pairs in field_map.items():
        indexes = range(len(pairs) - width + 1)
        if any(tuple(pairs[index : index + width]) == span for index in indexes):
            owners.append(name)
    return owners


def _replace_span(
    pairs: list[tuple[str, str]],
    span: tuple[tuple[str, str], ...],
    helper: str,
) -> list[tuple[str, str]]:
    """Replace the first ``span`` in ``pairs`` with a helper placeholder.

    Args:
        pairs: Field pairs.
        span: Contiguous field run.
        helper: Const name that will hold ``span``.

    Returns:
        Updated pairs. Unchanged when ``span`` is absent.
    """
    width = len(span)
    for index in range(len(pairs) - width + 1):
        if tuple(pairs[index : index + width]) == span:
            return [*pairs[:index], (_FACTOR_SENTINEL, helper), *pairs[index + width :]]
    return list(pairs)


def _factor_helper_name(owners: list[str]) -> str:
    """Return a stable const name for a factored field run.

    Args:
        owners: Components that contain the run.

    Returns:
        A private TypeScript const name.
    """
    return f"_{''.join(sorted(owners))}FieldsSchema"


def _factor_repeated_fields(
    field_map: dict[str, list[tuple[str, str]]],
) -> tuple[dict[str, list[tuple[str, str]]], list[tuple[str, tuple[tuple[str, str], ...]]]]:
    """Factor repeated field runs so each run is declared once.

    Args:
        field_map: Object fields keyed by component name.

    Returns:
        Updated field maps, using a placeholder for each factored run, and
        the helper consts in discovery order.
    """
    updated = {name: list(pairs) for name, pairs in field_map.items()}
    helpers: list[tuple[str, tuple[tuple[str, str], ...]]] = []
    while True:
        span = _longest_repeated_span(updated)
        if span is None:
            break
        owners = _span_owners(updated, span)
        if len(owners) < 2:
            break
        helper = _factor_helper_name(owners)
        helpers.append((helper, span))
        for owner in owners:
            updated[owner] = _replace_span(updated[owner], span, helper)
    return updated, helpers


def _append_helper(expr: str, helper: str) -> str:
    """Extend ``expr`` with a factored object const.

    Args:
        expr: Zod expression accumulated so far. Empty at the start.
        helper: Const that holds the factored fields.

    Returns:
        Expression that includes the helper's fields.
    """
    if not expr:
        return helper
    return f"{expr}.extend({helper}.shape)"


def _append_field_pairs(expr: str, pairs: list[tuple[str, str]]) -> str:
    """Extend ``expr`` with concrete fields.

    Args:
        expr: Zod expression accumulated so far. Empty at the start.
        pairs: Field name and Zod type pairs.

    Returns:
        Expression that includes ``pairs``.
    """
    if not expr:
        return _pairs_object_expr(pairs)
    return f"{expr}.extend({_pairs_shape_literal(pairs)})"


def _expression_from_pairs(pairs: list[tuple[str, str]]) -> str:
    """Return a strict Zod object, extending factored helpers in place.

    Args:
        pairs: Field pairs. A placeholder ``(_FACTOR_SENTINEL, helper)``
            stands for one factored run.

    Returns:
        Zod expression ending in ``.strict()``.
    """
    expr = ""
    chunk: list[tuple[str, str]] = []
    for field, zod in (*pairs, (_FACTOR_SENTINEL, "")):
        if field != _FACTOR_SENTINEL:
            chunk.append((field, zod))
            continue
        if chunk:
            expr = _append_field_pairs(expr, chunk)
            chunk = []
        if zod:
            expr = _append_helper(expr, zod)
    return f"{expr}.strict()"


def _shared_zod_header() -> list[str]:
    """Return the banner and Zod import for the shared module.

    Returns:
        Leading source lines.
    """
    return [
        "/**",
        " * Generated Zod fragments shared by REST and WebSocket schemas.",
        " * DO NOT EDIT - regenerate with: make ui-gen-types",
        " */",
        "",
        "import { z } from 'zod/v4'",
        "",
    ]


def _with_unicode_length_import(lines: list[str], zod_import: str) -> list[str]:
    """Insert a ``./unicodeLength`` import after ``zod_import`` when referenced.

    Args:
        lines: Rendered TypeScript source lines for one generated Zod module.
        zod_import: Exact Zod import line after which the helper import belongs.

    Returns:
        Source lines with only the referenced unicode-length helpers imported,
        or unchanged when no string-length refinement is present.
    """
    body = "\n".join(lines)
    helpers = [
        name
        for name in ("hasAtLeastUnicodeCodePoints", "hasAtMostUnicodeCodePoints")
        if f"{name}(" in body
    ]
    if not helpers:
        return lines
    import_line = f"import {{ {', '.join(helpers)} }} from './unicodeLength'"
    insert_at = lines.index(zod_import) + 1
    return [*lines[:insert_at], import_line, *lines[insert_at:]]


def _render_factored_shared_module(schemas: dict[str, Any], names: list[str]) -> str:
    """Render shared components, declaring repeated field runs once.

    Args:
        schemas: WebSocket schema definitions.
        names: Shared component names in emission order.

    Returns:
        TypeScript source for the shared Zod module.
    """
    field_map: dict[str, list[tuple[str, str]]] = {}
    for name in names:
        pairs = _plain_object_pairs(schemas[name], schemas)
        if pairs is not None:
            field_map[name] = pairs
    factored, helpers = _factor_repeated_fields(field_map)
    helper_spans = dict(helpers)
    emitted: set[str] = set()
    lines = _shared_zod_header()
    for name in names:
        for field, helper in factored.get(name, []):
            if field == _FACTOR_SENTINEL and helper not in emitted:
                span_pairs = list(helper_spans[helper])
                lines.append(f"const {helper} = {_pairs_object_expr(span_pairs)}")
                lines.append("")
                emitted.add(helper)
        factored_pairs = factored.get(name)
        uses_helper = factored_pairs is not None and any(
            field == _FACTOR_SENTINEL for field, _zod in factored_pairs
        )
        if uses_helper and factored_pairs is not None:
            lines.append(f"export const {name}Schema = {_expression_from_pairs(factored_pairs)}")
        else:
            lines.append(generate_zod_schema_definition(name, schemas[name], schemas))
        lines.append("")
    return "\n".join(_with_unicode_length_import(lines, "import { z } from 'zod/v4'"))


def _render_shared_zod_module(
    schemas: dict[str, Any],
    names: list[str],
    *,
    canonical: bool,
) -> str:
    """Render the module that both Zod files import.

    Args:
        schemas: Named JSON Schema definitions.
        names: Shared component names to emit.
        canonical: When ``True``, drop keywords that do not affect Zod object
            text. Pair generation leaves this off so ``allOf`` compositions
            keep their extend form and repeated field runs are factored.

    Returns:
        TypeScript source for the shared Zod module.
    """
    if not canonical:
        return _render_factored_shared_module(schemas, names)
    lines = _shared_zod_header()
    for name in names:
        lines.append(
            generate_zod_schema_definition(name, _canonical_zod_object(schemas[name]), schemas)
        )
        lines.append("")
    return "\n".join(_with_unicode_length_import(lines, "import { z } from 'zod/v4'"))


def _write_shared_zod_module(project_root: Path, schemas: dict[str, Any]) -> list[str]:
    """Write shared Zod components once for REST and WebSocket imports.

    Args:
        project_root: Root directory of the project.
        schemas: Named JSON Schema definitions from one generator input.

    Returns:
        Shared component names written to the module. Empty when this
        document has none.
    """
    names, source, canonical = _shared_module_inputs(project_root, schemas)
    if not names:
        return []
    output = project_root / _SHARED_ZOD_PATH
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(_render_shared_zod_module(source, names, canonical=canonical))
    return names


def _namespace_import_lines(names: list[str]) -> list[str]:
    """Return the namespace import of the shared Zod module.

    Args:
        names: Shared component names.

    Returns:
        Import lines, or an empty list when there is nothing to import.
        One namespace import stays under the duplication threshold that a
        repeated named import of every shared component would cross.
    """
    if not names:
        return []
    return [f"import * as {_SHARED_ZOD_NAMESPACE} from './shared.generated.zod'", ""]


def _shared_alias_line(name: str, *, cast_to_components: bool) -> str:
    """Return one re-export of a shared Zod component.

    Args:
        name: Component name.
        cast_to_components: When ``True``, cast the binding to the
            openapi-typescript component type. The WebSocket file leaves
            the binding as a Zod object so ``.shape`` stays available.

    Returns:
        A single export statement.
    """
    binding = f"{_SHARED_ZOD_NAMESPACE}.{name}Schema"
    if not cast_to_components:
        return f"export const {name}Schema = {binding}"
    return (
        f"export const {name}Schema = {binding} as unknown as "
        f"z.ZodType<Components['schemas']['{name}']>"
    )


def _shared_alias_lines(names: list[str], *, cast_to_components: bool) -> list[str]:
    """Return local bindings for every shared Zod component.

    Args:
        names: Shared component names in emission order.
        cast_to_components: When ``True``, cast each binding to the
            openapi-typescript component type.

    Returns:
        Export lines. Callers that reference a shared component by name
        need these bindings because a namespace import does not define them.
    """
    lines: list[str] = []
    for name in names:
        lines.append(_shared_alias_line(name, cast_to_components=cast_to_components))
        lines.append("")
    return lines


def _prefix_extra(
    local_pairs: list[tuple[str, str]],
    shared_pairs: list[tuple[str, str]],
) -> list[str] | None:
    """Return the shared fields that follow a local prefix.

    Args:
        local_pairs: Fields of the schema being emitted.
        shared_pairs: Fields of one shared component.

    Returns:
        Extra shared field names when ``local_pairs`` is a proper prefix.
        ``None`` when the fields differ or the local schema is not shorter.
    """
    if len(local_pairs) >= len(shared_pairs):
        return None
    if shared_pairs[: len(local_pairs)] != local_pairs:
        return None
    return [field for field, _zod in shared_pairs[len(local_pairs) :]]


def _prefix_omit_expr(
    local_pairs: list[tuple[str, str]],
    shared_pairs: dict[str, list[tuple[str, str]]],
) -> str | None:
    """Return an ``omit`` expression for a long prefix of a shared object.

    Args:
        local_pairs: Fields of the schema being emitted.
        shared_pairs: Shared object fields keyed by component name.

    Returns:
        ``sharedSchemas.{Name}Schema.omit(...).strict()`` when the local
        object is a field-for-field prefix of at least
        ``_MIN_OMIT_PREFIX_FIELDS`` and the shared object has further fields.
        The shortest extra list wins so the closest component is reused.
        ``None`` when the object should stay inline.
    """
    if len(local_pairs) < _MIN_OMIT_PREFIX_FIELDS:
        return None
    best_name = ""
    best_extra: list[str] | None = None
    for name, shared in shared_pairs.items():
        extra = _prefix_extra(local_pairs, shared)
        if extra is None:
            continue
        if best_extra is None or (len(extra), name) < (len(best_extra), best_name):
            best_name = name
            best_extra = extra
    if best_extra is None:
        return None
    omitted = ", ".join(f"{field!r}: true" for field in best_extra)
    return f"{_SHARED_ZOD_NAMESPACE}.{best_name}Schema.omit({{ {omitted} }}).strict()"


def _shared_object_fields(project_root: Path) -> dict[str, list[tuple[str, str]]]:
    """Return field pairs for shared object components.

    Args:
        project_root: Repository root.

    Returns:
        Fields rendered from the WebSocket definitions, keyed by component
        name. Empty when either schema document is missing.
    """
    paired = _paired_schema_documents(project_root)
    if paired is None:
        return {}
    ws_schemas, api_schemas = paired
    fields: dict[str, list[tuple[str, str]]] = {}
    for name in _closed_shared_names(ws_schemas, api_schemas):
        pairs = _plain_object_pairs(ws_schemas[name], ws_schemas)
        if pairs is not None:
            fields[name] = pairs
    return fields


def _local_schema_expr(
    name: str,
    schema: dict[str, Any],
    definitions: dict[str, Any],
    shared_names: frozenset[str],
    shared_pairs: dict[str, list[tuple[str, str]]],
) -> str:
    """Return the Zod expression for one schema that stays in a local file.

    Args:
        name: Schema name.
        schema: JSON Schema definition.
        definitions: Schema definitions for reference resolution.
        shared_names: Components whose extend bindings use the namespace.
        shared_pairs: Shared object fields used to reuse a longer component.

    Returns:
        Zod expression without a declaration keyword.
    """
    pairs = _plain_object_pairs(schema, definitions)
    if pairs is not None:
        omitted = _prefix_omit_expr(pairs, shared_pairs)
        if omitted is not None:
            return omitted
    return _zod_definition_expr(name, schema, definitions, shared_names)


def _local_ws_schema_lines(
    sorted_names: list[str],
    definitions: dict[str, Any],
    shared_names: frozenset[str],
    shared_pairs: dict[str, list[tuple[str, str]]],
) -> list[str]:
    """Return WebSocket Zod declarations that stay in the WebSocket file.

    Args:
        sorted_names: Schema names in dependency order.
        definitions: WebSocket schema definitions.
        shared_names: Components emitted in the shared module.
        shared_pairs: Shared object fields used to reuse a longer component.

    Returns:
        Declaration lines. Extend bindings use the local alias, which is an
        uncast Zod object.
    """
    lines: list[str] = []
    for name in sorted_names:
        if name in shared_names:
            continue
        expr = _local_schema_expr(name, definitions[name], definitions, frozenset(), shared_pairs)
        lines.append(f"export const {name}Schema = {expr}")
        lines.append("")
    return lines


def _local_api_schema_lines(
    sorted_names: list[str],
    schemas: dict[str, Any],
    shared_names: frozenset[str],
    shared_pairs: dict[str, list[tuple[str, str]]],
) -> list[str]:
    """Return REST Zod declarations that stay in the API file.

    Args:
        sorted_names: Schema names in dependency order.
        schemas: OpenAPI component schemas.
        shared_names: Components emitted in the shared module. Extend
            bindings read ``.shape`` from that namespace because the cast
            re-export is no longer a Zod object.
        shared_pairs: Shared object fields used to reuse a longer component.

    Returns:
        Raw declaration and cast export lines.
    """
    profile_fields: dict[str, list[tuple[str, str]]] = {}
    for name in _USER_PROFILE_SCHEMAS:
        pairs = _plain_object_pairs(schemas.get(name), schemas)
        if pairs is not None:
            profile_fields[name] = pairs
    factored_profiles, profile_helpers = _factor_repeated_fields(profile_fields)

    lines: list[str] = []
    for name in sorted_names:
        if name in shared_names:
            continue
        if name in factored_profiles:
            for helper, span in profile_helpers:
                lines.extend([f"const {helper} = {_pairs_object_expr(list(span))}", ""])
            profile_helpers.clear()
            expr = _expression_from_pairs(factored_profiles[name])
        else:
            expr = _local_schema_expr(name, schemas[name], schemas, shared_names, shared_pairs)
        lines.extend(
            [
                f"const _{name}RawSchema = {expr}",
                "",
                (
                    f"export const {name}Schema = _{name}RawSchema as unknown as "
                    f"z.ZodType<Components['schemas']['{name}']>"
                ),
                "",
            ]
        )
    return lines


def generate_zod_ws(project_root: Path) -> None:
    """Generate Zod schemas for WebSocket messages.

    Args:
        project_root: Root directory of the project.
    """
    schema_file = project_root / "build" / _WS_SCHEMAS_FILE
    output_file = project_root / "frontend" / "src" / "lib" / "schemas" / "ws.generated.zod.ts"
    if not schema_file.exists():
        print(f"Error: {schema_file} not found. Run --export first.")
        return
    with open(schema_file, encoding="utf-8") as handle:
        schema = json.load(handle)
    definitions = schema.get("definitions", {})
    if not definitions:
        print("Error: No definitions found in build/ws-schemas.json")
        return
    sorted_names = topological_sort_schemas(definitions, _DEFS_REF_PREFIX, _ORDER_IGNORED_REFS)
    shared_names = _write_shared_zod_module(project_root, definitions)
    shared_fields = _shared_object_fields(project_root)
    lines = [
        "/**",
        " * Generated Zod schemas for WebSocket message validation.",
        " * DO NOT EDIT - regenerate with: make ui-gen-zod",
        " */",
        "",
        "import { z } from 'zod/v4'",
        "",
        *_namespace_import_lines(shared_names),
        *_shared_alias_lines(shared_names, cast_to_components=False),
        *_local_ws_schema_lines(sorted_names, definitions, frozenset(shared_names), shared_fields),
    ]
    lines = _with_unicode_length_import(lines, "import { z } from 'zod/v4'")
    output_file.parent.mkdir(parents=True, exist_ok=True)
    output_file.write_text("\n".join(lines))
    print(f"Generated {output_file}")
    print(f"  - {len(definitions)} schemas")


def generate_zod_api(project_root: Path) -> None:
    """Generate Zod schemas for REST API.

    Args:
        project_root: Root directory of the project.
    """
    openapi_path = project_root / "build" / _OPENAPI_FILE
    output_path = project_root / "frontend" / "src" / "lib" / "schemas" / "api.generated.zod.ts"
    if not openapi_path.exists():
        print(f"Error: {openapi_path} not found. Run --export first.")
        return
    with open(openapi_path, encoding="utf-8") as handle:
        openapi = json.load(handle)
    schemas = openapi.get("components", {}).get("schemas", {})
    if not schemas:
        print("Error: No schemas found in build/openapi.json")
        return
    sorted_names = topological_sort_schemas(schemas, _COMPONENTS_REF_PREFIX, _ORDER_IGNORED_REFS)
    shared_names = _write_shared_zod_module(project_root, schemas)
    shared_fields = _shared_object_fields(project_root)
    lines = [
        "/**",
        " * Generated Zod schemas for REST API validation.",
        " * DO NOT EDIT - regenerate with: make ui-gen-api-zod",
        " *",
        " * Each `NameSchema` export is cast to",
        " * `z.ZodType<Components['schemas'][Name]>` so the inferred output type",
        " * matches openapi-typescript's exact-optional emission (key-level `?:`",
        " * for nullable / default-None fields). Without the cast Zod's `.optional()`",
        " * would infer `T | undefined` at the value level and clash with the",
        " * OpenAPI-derived contract used everywhere else in the SPA under",
        " * `tsconfig.json` `exactOptionalPropertyTypes: true`.",
        " *",
        " * Each `Name` type export is sourced from `api.generated.ts` so the",
        " * SPA-facing type is exactly the openapi-typescript emission.",
        " */",
        "",
        "import { z } from 'zod'",
        "",
        *_namespace_import_lines(shared_names),
        "import type { Components } from '../../types/api.generated'",
        "",
        *_shared_alias_lines(shared_names, cast_to_components=True),
        *_local_api_schema_lines(sorted_names, schemas, frozenset(shared_names), shared_fields),
        "// Type exports",
    ]
    for name in sorted_names:
        lines.append(f"export type {name} = Components['schemas']['{name}']")
    lines = _with_unicode_length_import(lines, "import { z } from 'zod'")
    content = "\n".join(lines) + "\n"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(content)
    print(f"Generated {output_path}")
    print(f"  - {len(schemas)} schemas")


def snake_to_camel(name: str) -> str:
    """Convert snake_case to camelCase.

    Args:
        name: String in snake_case format.

    Returns:
        String converted to camelCase format.
    """
    parts = name.split("_")
    return parts[0] + "".join(p.capitalize() for p in parts[1:])


def camel_to_lower(name: str) -> str:
    """Convert CamelCase to lowerCamelCase.

    Args:
        name: String in CamelCase format.

    Returns:
        String converted to lowerCamelCase format.
    """
    if not name:
        return name
    return name[0].lower() + name[1:]


def _resolve_anyof_entity(
    types: list[dict[str, Any]],
    field_name: str,
    all_schemas: dict[str, Any] | None,
    _visited: set[str] | None = None,
) -> str:
    """Resolve anyOf union to a TypeScript type string.

    Args:
        types: List of type schemas from anyOf.
        field_name: Name of the field being converted.
        all_schemas: All schema definitions for reference resolution.
        _visited: Tracks visited $ref names to detect cycles.

    Returns:
        TypeScript union type string.
    """
    non_null = [t for t in types if t.get("type") != "null"]
    has_null = any(t.get("type") == "null" for t in types)
    if len(non_null) == 1:
        base = json_type_to_ts_entity(non_null[0], field_name, True, all_schemas, _visited)
    else:
        parts = [
            json_type_to_ts_entity(t, field_name, True, all_schemas, _visited) for t in non_null
        ]
        base = " | ".join(parts)
    return f"{base} | null" if has_null else base


_SIMPLE_TYPE_MAP: dict[str, str] = {
    "integer": "number",
    "number": "number",
    "boolean": "boolean",
    "null": "null",
}


def _resolve_primitive_type(
    prop: dict[str, Any],
    prop_type: str,
    field_name: str,
    all_schemas: dict[str, Any] | None,
    _visited: set[str] | None = None,
) -> str:
    """Resolve a primitive JSON Schema type to TypeScript.

    Args:
        prop: Property schema dict.
        prop_type: The JSON Schema type string.
        field_name: Name of the field.
        all_schemas: All schema definitions for reference resolution.
        _visited: Tracks visited $ref names to detect cycles.

    Returns:
        TypeScript type string.
    """
    if prop_type in _SIMPLE_TYPE_MAP:
        return _SIMPLE_TYPE_MAP[prop_type]
    if prop_type == "string":
        if "enum" in prop:
            return " | ".join(f"'{v}'" for v in prop["enum"])
        return "string"
    if prop_type == "array":
        items = prop.get("items", {})
        item_type = json_type_to_ts_entity(items, field_name, True, all_schemas, _visited)
        return f"{item_type}[]"
    if prop_type == "object":
        additional = prop.get("additionalProperties")
        if additional and isinstance(additional, dict):
            val_type = json_type_to_ts_entity(additional, field_name, True, all_schemas, _visited)
            return f"Record<string, {val_type}>"
        return _TS_RECORD_UNKNOWN
    return "unknown"


_RECURSIVE_JSON_TYPES = frozenset({"JsonValue", "JsonObject", "JsonArray", "JsonPrimitive"})
_TS_RECORD_UNKNOWN = "Record<string, unknown>"
_ZOD_JSON_RECORD = "z.record(z.string(), z.any())"


def json_type_to_ts_entity(
    prop: dict[str, Any],
    field_name: str,
    required: bool,
    all_schemas: dict[str, Any] | None = None,
    _visited: set[str] | None = None,
) -> str:
    """Convert JSON Schema type to TypeScript type for entities.

    Args:
        prop: Property schema from JSON Schema.
        field_name: Name of the field being converted.
        required: Whether the field is required.
        all_schemas: All schema definitions for reference resolution.
        _visited: Tracks visited $ref names to detect cycles.

    Returns:
        TypeScript type string representation.
    """
    if _visited is None:
        _visited = set()

    if "$ref" in prop and all_schemas:
        ref_name = prop["$ref"].split("/")[-1]
        if ref_name in _RECURSIVE_JSON_TYPES:
            return _TS_RECORD_UNKNOWN if ref_name == "JsonObject" else "unknown"
        if ref_name in _visited:
            return "unknown"
        _visited.add(ref_name)
        return json_type_to_ts_entity(
            all_schemas.get(ref_name, {}), field_name, required, all_schemas, _visited
        )

    if "anyOf" in prop:
        return _resolve_anyof_entity(prop["anyOf"], field_name, all_schemas, _visited)

    if "allOf" in prop:
        return json_type_to_ts_entity(prop["allOf"][0], field_name, required, all_schemas, _visited)

    prop_type: str = prop.get("type", "")
    if prop_type == "string" and prop.get("format") == "date-time":
        return "Date"

    if field_name in ENTITY_UNION_ID_FIELDS:
        return "string | number"

    return _resolve_primitive_type(prop, prop_type, field_name, all_schemas, _visited)


_ENTITY_UNION_THRESHOLD = 3
_UNION_LINE_RE = re.compile(r"^(\s+\w+\??:\s+)((?:'[\w]+' \| )*'[\w]+')(?:\s*\|\s*null)?\s*$")
"""Match a field whose type is an inline string-literal union.

The optional trailing ``| null`` is tolerated but deliberately excluded from
group 2: a nullable field carries the same semantic union as its non-null
siblings, so both must count toward the extraction threshold and share one
alias. Replacement substitutes only the captured union, leaving ``| null`` in
place. Without this an entire nullable family stays inline and Sonar flags the
duplication, which is how the hand-edited alias got into the generated file.
"""

_KNOWN_UNION_ALIASES: dict[str, str] = {
    "'kraken' | 'walutomat' | 'polygon'": "MarketDataExchange",
    "'paper' | 'kraken' | 'walutomat'": "OrderExchange",
    "'buy' | 'sell'": "TradeSide",
    "'market' | 'limit' | 'stop' | 'stop_limit'": "OrderType",
    "'filled' | 'partial'": "FillStatus",
}


def extract_repeated_unions(lines: list[str]) -> list[str]:
    """Extract repeated inline string-literal unions as type aliases.

    Scans generated TypeScript interface lines for inline union types
    that appear at least ``_ENTITY_UNION_THRESHOLD`` times and replaces
    them with type alias references.

    Args:
        lines: Generated TypeScript code lines.

    Returns:
        Modified lines with type aliases extracted.
    """
    repeated = _find_repeated_entity_unions(lines)
    if not repeated:
        return lines

    alias_map = _build_entity_union_alias_map(repeated)
    result = _replace_entity_union_occurrences(lines, repeated, alias_map)
    insert_idx = _find_entity_union_alias_insert_index(result)
    alias_lines = _build_entity_union_alias_lines(alias_map)
    return _insert_entity_union_alias_lines(result, insert_idx, alias_lines)


def _find_repeated_entity_unions(lines: list[str]) -> dict[str, list[tuple[int, str]]]:
    """Return union occurrences that meet the extraction threshold.

    Args:
        lines: Generated TypeScript code lines.

    Returns:
        Mapping of union-string to list of (line_index, field_name) occurrences.
    """
    union_occurrences: dict[str, list[tuple[int, str]]] = {}
    for idx, line in enumerate(lines):
        match = _UNION_LINE_RE.match(line)
        if not match:
            continue
        union_str = match.group(2)
        prefix = match.group(1).strip()
        field_name = prefix.split(":")[0].rstrip("?").strip()
        union_occurrences.setdefault(union_str, []).append((idx, field_name))

    return {
        union_str: occurrences
        for union_str, occurrences in union_occurrences.items()
        if len(occurrences) >= _ENTITY_UNION_THRESHOLD
    }


def _build_entity_union_alias_map(
    repeated: dict[str, list[tuple[int, str]]],
) -> dict[str, str]:
    """Build union-string to alias name mapping.

    Uses _KNOWN_UNION_ALIASES for semantic names that match the Python
    source type (e.g., MarketDataExchange, OrderExchange). Falls back
    to PascalCase field name with numeric collision suffix.

    Args:
        repeated: Mapping of repeated union-string occurrences.

    Returns:
        Mapping from union string to alias name.
    """
    alias_map: dict[str, str] = {}
    used_names: set[str] = set()
    for union_str, occurrences in repeated.items():
        known = _KNOWN_UNION_ALIASES.get(union_str)
        if known:
            name = known
        else:
            camel = snake_to_camel(occurrences[0][1])
            base_name = camel[0].upper() + camel[1:]
            name = base_name
            counter = 2
            while name in used_names:
                name = f"{base_name}{counter}"
                counter += 1
        alias_map[union_str] = name
        used_names.add(name)
    return alias_map


def _replace_entity_union_occurrences(
    lines: list[str],
    repeated: dict[str, list[tuple[int, str]]],
    alias_map: dict[str, str],
) -> list[str]:
    """Replace inline unions with alias names.

    Args:
        lines: Original TypeScript lines.
        repeated: Repeated union occurrences.
        alias_map: Union-string to alias mapping.

    Returns:
        New list of lines with replacements applied.
    """
    result = list(lines)
    for union_str, occurrences in repeated.items():
        alias = alias_map[union_str]
        for idx, _ in occurrences:
            result[idx] = result[idx].replace(union_str, alias)
    return result


def _find_entity_union_alias_insert_index(lines: list[str]) -> int:
    """Find insertion index for alias declarations.

    Args:
        lines: TypeScript code lines.

    Returns:
        Index where type aliases should be inserted.
    """
    for i, line in enumerate(lines):
        if not line.startswith("export interface"):
            continue
        insert_idx = i
        while insert_idx > 0 and lines[insert_idx - 1].startswith((" *", "/**")):
            insert_idx -= 1
        return insert_idx
    return 0


def _build_entity_union_alias_lines(alias_map: dict[str, str]) -> list[str]:
    """Build TypeScript alias declaration lines.

    Args:
        alias_map: Union-string to alias mapping.

    Returns:
        TypeScript lines for alias declarations.
    """
    alias_lines = [f"type {alias} = {union_str}" for union_str, alias in alias_map.items()]
    alias_lines.append("")
    return alias_lines


def _insert_entity_union_alias_lines(
    lines: list[str],
    insert_idx: int,
    alias_lines: list[str],
) -> list[str]:
    """Insert alias lines into the TypeScript output.

    Args:
        lines: TypeScript code lines.
        insert_idx: Index to insert at.
        alias_lines: Alias declaration lines.

    Returns:
        New list of lines with alias declarations inserted.
    """
    result = list(lines)
    for offset, decl_line in enumerate(alias_lines):
        result.insert(insert_idx + offset, decl_line)
    return result


def generate_entity_interface(
    entity_name: str,
    schema: dict[str, Any],
    doc_comment: str | None = None,
    all_schemas: dict[str, Any] | None = None,
) -> list[str]:
    """Generate TypeScript interface for an entity.

    ``allOf`` compositions are flattened so a shared component contributes
    fields on the same interface instead of replacing the payload.

    Args:
        entity_name: Name of the interface to generate.
        schema: JSON Schema definition for the entity.
        doc_comment: Optional documentation comment for the interface.
        all_schemas: All schema definitions for reference resolution.

    Returns:
        List of TypeScript code lines for the interface.
    """
    lines: list[str] = []
    definitions = all_schemas if all_schemas is not None else {}
    schema = _flatten_schema_allof(schema, definitions)

    if doc_comment:
        lines.append("/**")
        for line in doc_comment.split("\n"):
            lines.append(f" * {line}" if line else " *")
        lines.append(" */")

    lines.append(f"export interface {entity_name} {{")

    properties = schema.get("properties", {})
    required_fields = set(schema.get("required", []))

    for field_name, prop in properties.items():
        if field_name in ENTITY_EXCLUDE_FIELDS:
            continue

        camel_name = snake_to_camel(field_name)
        is_required = field_name in required_fields
        ts_type = json_type_to_ts_entity(prop, field_name, is_required, all_schemas)

        optional_marker = "" if is_required else "?"
        lines.append(f"  {camel_name}{optional_marker}: {ts_type}")

    lines.append("}")
    return lines


def derive_entity_name(schema_name: str, suffix: str) -> str:
    """Derive entity name from schema name by removing suffix and applying renames.

    Args:
        schema_name: Original schema name with suffix.
        suffix: Suffix to remove from the schema name.

    Returns:
        Derived entity name after suffix removal and rename mapping.
    """
    base_name = schema_name.removesuffix(suffix)
    return ENTITY_RENAMES.get(base_name, base_name)


def generate_entities(project_root: Path) -> None:
    """Generate TypeScript entity interfaces with Date types.

    Args:
        project_root: Root directory of the project.
    """
    ws_schema_path = project_root / "build" / _WS_SCHEMAS_FILE
    api_schema_path = project_root / "build" / _OPENAPI_FILE
    output_path = project_root / "frontend" / "src" / "types" / "entities.generated.ts"

    if not ws_schema_path.exists():
        print(f"Error: {ws_schema_path} not found. Run --export first.")
        return
    if not api_schema_path.exists():
        print(f"Error: {api_schema_path} not found. Run --openapi first.")
        return

    with open(ws_schema_path, encoding="utf-8") as f:
        ws_schemas = json.load(f).get("definitions", {})

    with open(api_schema_path, encoding="utf-8") as f:
        api_schemas = json.load(f).get("components", {}).get("schemas", {})

    all_schemas = {**ws_schemas, **api_schemas}

    lines = [
        "/**",
        " * Generated entity types with Date objects instead of ISO strings.",
        " * DO NOT EDIT - regenerate with: make ui-gen-entities",
        " *",
        " * These are canonical entity types for use in the application.",
        " * They differ from raw API/WS types by using Date instead of string",
        " * for datetime fields and camelCase for field names.",
        " */",
        "",
        "import type { HeartbeatData } from './ws.generated'",
        "",
        "export type { Side as TradeSide, OrderType } from './ws.generated'",
        "export type HeartbeatStatus = HeartbeatData['status']",
        "",
    ]

    generated_entities: set[str] = set()

    data_count = 0
    for schema_name, schema in ws_schemas.items():
        if not schema_name.endswith(DATA_SUFFIX):
            continue
        entity_name = derive_entity_name(schema_name, DATA_SUFFIX)
        generated_entities.add(entity_name)
        doc = f"Canonical {entity_name} entity.\nFrom WebSocket {schema_name}."
        interface_lines = generate_entity_interface(entity_name, schema, doc, all_schemas)
        lines.extend(interface_lines)
        lines.append("")
        data_count += 1

    snapshot_count = 0
    for schema_name, schema in api_schemas.items():
        if not schema_name.endswith(SNAPSHOT_SUFFIX):
            continue
        entity_name = derive_entity_name(schema_name, SNAPSHOT_SUFFIX)
        if entity_name in generated_entities:
            continue
        generated_entities.add(entity_name)
        doc = f"Canonical {entity_name} entity.\nFrom REST API {schema_name}."
        interface_lines = generate_entity_interface(entity_name, schema, doc, all_schemas)
        lines.extend(interface_lines)
        lines.append("")
        snapshot_count += 1

    lines.append("")

    request_count = 0
    for schema_name, schema in api_schemas.items():
        if not schema_name.endswith(REQUEST_SUFFIX):
            continue
        entity_name = derive_entity_name(schema_name, REQUEST_SUFFIX)
        doc = f"{entity_name} request entity.\nUse with {camel_to_lower(entity_name)}ToAPI() transform."
        interface_lines = generate_entity_interface(entity_name, schema, doc, all_schemas)
        lines.extend(interface_lines)
        lines.append("")
        request_count += 1

    lines = extract_repeated_unions(lines)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines))
    print(f"Generated {output_path}")
    print(f"  - {data_count} WS data entities")
    print(f"  - {snapshot_count} API snapshot entities")
    print(f"  - {request_count} request entities")


_PERMISSIONS_TARGET = Path("frontend") / "src" / "types" / "permissions.generated.ts"
_IOS_PERMISSIONS_TARGET = Path("ios") / "Snapper" / "Models" / "Generated" / "Permissions.swift"


def generate_permissions(project_root: Path) -> None:
    """Generate TypeScript permissions constants from backend source of truth.

    Reads the ``Permission`` enum, ``ROLE_PERMISSIONS`` mapping, and resource
    permission alternatives from the backend auth domain. The generated module
    preserves role sets for token/display use while resource decisions consume
    permission requirements directly.

    Args:
        project_root: Root directory of the project.
    """
    output_path = project_root / _PERMISSIONS_TARGET

    permission_entries: list[str] = []
    for perm in Permission:
        const_name = perm.name
        permission_entries.append(f"  {const_name}: '{perm.value}',")

    role_entries: list[str] = []
    for role in UserRole:
        perms = sorted(p.value for p in BACKEND_ROLE_PERMISSIONS[role])
        perm_list = ", ".join(f"'{p}'" for p in perms)
        role_entries.append(f"  {role.value}: [{perm_list}],")

    resource_entries: list[str] = []
    for resource, required_permissions in BACKEND_RESOURCE_PERMISSIONS.items():
        permissions = sorted(required_permissions, key=lambda permission: permission.value)
        permission_list = ", ".join(f"'{permission.value}'" for permission in permissions)
        resource_entries.append(f"  '{resource}': [{permission_list}],")

    lines = [
        "/**",
        " * Generated permission types from backend source of truth.",
        " * DO NOT EDIT - regenerate with: make ui-gen-permissions",
        " */",
        "",
        "export const Permission = {",
        *permission_entries,
        _TS_CONST_OBJECT_CLOSE,
        "",
        "export type Permission = (typeof Permission)[keyof typeof Permission]",
        "",
        f"type UserRole = {' | '.join(repr(r.value) for r in UserRole)}",
        "",
        "export const ROLE_PERMISSIONS: Record<UserRole, readonly Permission[]> = {",
        *role_entries,
        _TS_CONST_OBJECT_CLOSE,
        "",
        "export const RESOURCE_PERMISSIONS: Record<string, readonly Permission[]> = {",
        *resource_entries,
        _TS_CONST_OBJECT_CLOSE,
        "",
    ]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines))
    print(f"Generated {output_path}")
    print(f"  - {len(list(Permission))} permissions")
    print(f"  - {len(list(UserRole))} roles")
    print(f"  - {len(BACKEND_RESOURCE_PERMISSIONS)} resources")


def _perm_name_to_swift_case(name: str) -> str:
    """Convert UPPER_SNAKE_CASE permission name to Swift camelCase.

    Args:
        name: Permission name in UPPER_SNAKE_CASE, e.g. ``READ_MARKET_DATA``.

    Returns:
        Swift-safe camelCase identifier, e.g. ``readMarketData``.
    """
    parts = name.lower().split("_")
    return parts[0] + "".join(p.capitalize() for p in parts[1:])


def _role_value_to_swift_case(value: str) -> str:
    """Return the Swift value constant name for a role string value.

    Applies the same transformation pipeline used when ``UserRole`` is emitted
    in ``APITypes.swift``: snake_case values like ``"ai_delegate"`` become
    camelCase (``"aiDelegate"``), then ``SWIFT_KEYWORD_RENAMES`` maps reserved
    words (e.g. ``"operator"`` → ``"operatorRole"``). Without the snake→camel
    step, the generated ``rolePermissions`` dictionary would reference constants
    that do not exist.

    Args:
        value: Raw role string value, e.g. ``"operator"`` or ``"ai_delegate"``.

    Returns:
        Swift-safe case name, e.g. ``"operatorRole"`` or ``"aiDelegate"``.
    """
    swift_case = snake_to_camel(value) if "_" in value else value
    return SWIFT_KEYWORD_RENAMES.get(swift_case, swift_case)


def generate_ios_permissions(project_root: Path) -> None:
    """Generate Swift permissions constants from backend source of truth.

    Produces ``Permissions.swift`` in ``ios/Snapper/Models/Generated/`` with a
    forward-compatible ``Permission`` value type, ``rolePermissions``
    dictionary, and permission-based ``resourceRequirements`` dictionary that
    mirror the frontend contract. ``Permission`` preserves unknown strings so
    a newer backend capability cannot invalidate an otherwise usable response.
    ``UserRole`` is deliberately omitted because it is already emitted by the
    API schema generator in ``APITypes.swift``.

    Args:
        project_root: Root directory of the project.
    """
    output_path = project_root / _IOS_PERMISSIONS_TARGET

    perm_constants: list[str] = []
    all_case_entries: list[str] = []
    for perm in Permission:
        case_name = _perm_name_to_swift_case(perm.name)
        perm_constants.append(f'    static let {case_name} = Permission(rawValue: "{perm.value}")')
        all_case_entries.append(f"        .{case_name},")

    role_perm_entries: list[str] = []
    for role in UserRole:
        swift_role = _role_value_to_swift_case(role.value)
        perms = sorted(BACKEND_ROLE_PERMISSIONS[role], key=lambda p: p.value)
        perm_list = ", ".join(f".{_perm_name_to_swift_case(p.name)}" for p in perms)
        role_perm_entries.append(f"    .{swift_role}: [{perm_list}],")

    resource_entries: list[str] = []
    for resource, required_permissions in BACKEND_RESOURCE_PERMISSIONS.items():
        if not required_permissions:
            requirement = ".authenticated"
        else:
            permissions = sorted(required_permissions, key=lambda permission: permission.value)
            permission_list = ", ".join(
                f".{_perm_name_to_swift_case(permission.name)}" for permission in permissions
            )
            requirement = f".anyPermission([{permission_list}])"
        resource_entries.append(f'    "{resource}": {requirement},')

    lines = [
        *_SWIFT_HEADER_LINES,
        "struct Permission: RawRepresentable, Hashable, Codable, CaseIterable, Sendable {",
        "    let rawValue: String",
        "",
        "    init(rawValue: String) {",
        "        self.rawValue = rawValue",
        "    }",
        "",
        *perm_constants,
        "",
        "    static let allCases: [Permission] = [",
        *all_case_entries,
        "    ]",
        "",
        "    init(from decoder: Decoder) throws {",
        "        let container = try decoder.singleValueContainer()",
        "        rawValue = try container.decode(String.self)",
        "    }",
        "",
        "    func encode(to encoder: Encoder) throws {",
        "        var container = encoder.singleValueContainer()",
        "        try container.encode(rawValue)",
        "    }",
        "}",
        "",
        "enum ResourceRequirement: Sendable {",
        "    case authenticated",
        "    case anyPermission([Permission])",
        "}",
        "",
        "let rolePermissions: [UserRole: [Permission]] = [",
        *role_perm_entries,
        "]",
        "",
        "let resourceRequirements: [String: ResourceRequirement] = [",
        *resource_entries,
        "]",
        "",
    ]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines))
    print(f"Generated {output_path}")
    print(f"  - {len(list(Permission))} permissions")
    print(f"  - {len(list(UserRole))} roles")
    print(f"  - {len(BACKEND_RESOURCE_PERMISSIONS)} resources")


_BRIDGE_OUTPUT_DEFAULT = (
    Path("integrations") / "snapper-mcp" / "src" / "generated" / "wire-contract.ts"
)

_BRIDGE_HEADER = (
    "// AUTOGENERATED — DO NOT EDIT MANUALLY.\n"
    "// Regenerated from Snapper backend message schemas.\n"
    "//\n"
    "// Re-run the type generator after editing the source schemas;\n"
    "// this file is overwritten on every regeneration.\n"
)


def _bridge_allowlist() -> list[tuple[str, type[BaseModel]]]:
    """Return the alphabetised allow-list of Pydantic classes the bridge consumes.

    Defaults closed: new schemas added to the backend do not leak into
    the bridge OSS bundle until they are explicitly added here.
    Alphabetical ordering produces deterministic generator output and
    minimises diff churn when the list grows.

    Returns:
        Pairs of ``(class_name, model_class)`` ready for the emitter.
    """
    classes: list[type[BaseModel]] = [
        AiResearchRequestFrameData,
        AiReviewCapsViolationFrameData,
        AiReviewDecisionAckFrameData,
        AiReviewRequestFrameData,
        OrderEventData,
        SignalData,
        WSAuthCompleteResponse,
        WSAuthExpiredResponse,
        WSAuthFailedResponse,
        WSAuthOkResponse,
        WSAuthRequiredResponse,
        WSAuthenticateRequest,
        WSErrorResponse,
        WSPingRequest,
        WSPongResponse,
        WSReauthOkResponse,
        WSReauthRequest,
        WSReauthRequiredResponse,
        WSSubscribeRequest,
        WSSubscriptionSuccessResponse,
    ]
    return sorted(((cls.__name__, cls) for cls in classes), key=lambda pair: pair[0])


def _bridge_resolve_ref(ref: str, defs: dict[str, Any]) -> dict[str, Any]:
    """Resolve a ``#/$defs/<Name>`` JSON-Schema ref against the supplied defs.

    Args:
        ref: JSON-Schema reference string.
        defs: ``$defs`` map from the parent schema.

    Returns:
        The referenced definition.

    Raises:
        ValueError: When the ref cannot be resolved or has an unsupported shape.
    """
    if not ref.startswith(_DEFS_REF_PREFIX) and not ref.startswith(_LEGACY_DEFS_REF_PREFIX):
        raise ValueError(f"Bridge emitter cannot resolve non-local ref: {ref}")
    name = ref.rsplit("/", 1)[-1]
    if name not in defs:
        raise ValueError(f"Bridge emitter missing $defs entry for {name}")
    resolved: dict[str, Any] = defs[name]
    return resolved


def _bridge_render_any_of(members: object, defs: dict[str, Any], prop: dict[str, Any]) -> str:
    """Render a nullable anyOf union with one non-null member."""
    if not isinstance(members, list) or not all(isinstance(member, dict) for member in members):
        raise ValueError(f"Bridge emitter cannot map malformed anyOf: {prop}")
    non_null = [member for member in members if member.get("type") != "null"]
    has_null = any(member.get("type") == "null" for member in members)
    if len(non_null) != 1:
        raise ValueError(
            f"Bridge emitter cannot map anyOf with {len(non_null)} non-null members: {prop}"
        )
    rendered = _bridge_render_type(non_null[0], defs)
    return f"{rendered} | null" if has_null else rendered


def _bridge_render_const(const_value: object, prop: dict[str, Any]) -> str:
    """Render a string JSON-Schema const as a TypeScript string literal."""
    if isinstance(const_value, str):
        return f'"{const_value}"'
    raise ValueError(f"Bridge emitter only supports string const values: {prop}")


def _bridge_render_enum(members: object, prop: dict[str, Any]) -> str:
    """Render a string enum as a TypeScript string-literal union."""
    if not isinstance(members, list) or not all(isinstance(member, str) for member in members):
        raise ValueError(f"Bridge emitter only supports string enums: {prop}")
    return " | ".join(f'"{member}"' for member in members)


def _bridge_render_array(prop: dict[str, Any], defs: dict[str, Any]) -> str:
    """Render an array schema whose items are another supported property schema."""
    items = prop.get("items")
    if not isinstance(items, dict):
        raise ValueError(f"Bridge emitter requires items dict on array: {prop}")
    return f"readonly {_bridge_render_type(items, defs)}[]"


def _bridge_render_type(prop: dict[str, Any], defs: dict[str, Any]) -> str:
    """Render a Pydantic-derived JSON-Schema property as a TypeScript type expression.

    The bridge emitter only needs to handle the property shapes that
    the allow-listed Pydantic classes actually produce. Anything more
    exotic raises so the schema author has to make a deliberate
    decision about how to expose the field on the bridge.

    Args:
        prop: JSON Schema fragment for a single property (already de-titled).
        defs: ``$defs`` map for ref resolution.

    Returns:
        TypeScript type expression (without ``readonly`` or trailing semicolon).
    """
    if "$ref" in prop:
        resolved = _bridge_resolve_ref(prop["$ref"], defs)
        return _bridge_render_type(resolved, defs)

    if "anyOf" in prop:
        return _bridge_render_any_of(prop["anyOf"], defs, prop)

    if "const" in prop:
        return _bridge_render_const(prop["const"], prop)

    if "enum" in prop:
        return _bridge_render_enum(prop["enum"], prop)

    schema_type = prop.get("type")
    if schema_type == "string":
        return "string"
    if schema_type in ("integer", "number"):
        return "number"
    if schema_type == "boolean":
        return "boolean"
    if schema_type == "array":
        return _bridge_render_array(prop, defs)
    if schema_type == "object":
        return "Readonly<Record<string, unknown>>"

    raise ValueError(f"Bridge emitter cannot render property: {prop}")


def _bridge_render_field(name: str, prop: dict[str, Any], defs: dict[str, Any]) -> str:
    """Render a single ``readonly <name>: <type>;`` line for an interface body.

    The ``type`` discriminator emits as a string-literal type rather
    than a generic string so consumers can switch on ``frame.type``
    with full narrowing.

    Args:
        name: Field name.
        prop: JSON Schema property fragment.
        defs: ``$defs`` map for ref resolution.

    Returns:
        Single TypeScript field line including the trailing newline.
    """
    if name == "type" and "const" in prop:
        return f'  readonly type: "{prop["const"]}";\n'
    rendered = _bridge_render_type(prop, defs)
    return f"  readonly {name}: {rendered};\n"


def _bridge_envelope_spec() -> tuple[frozenset[str], str]:
    """Derive the bridge ``FrameEnvelope`` shape from ``StrictDataSchema``.

    The bridge envelope mirrors whichever provenance fields the
    ``StrictDataSchema`` base currently declares (excluding the
    per-subclass ``type`` discriminator). That includes fields such
    as ``session_id``, ``sequence_id``, ``public_id``, ``timestamp``,
    and ``topic`` whenever they are present on the base schema.

    Returns:
        A pair of:

        - ``frozenset`` of field names to skip when emitting per-class
          interface bodies (these live on ``FrameEnvelope`` instead).
        - The full ``export interface FrameEnvelope { ... }`` block
          ready to drop into the generated TS file. Field order
          mirrors the Pydantic schema declaration order.
    """
    schema = StrictDataSchema.model_json_schema(mode="serialization")
    properties: dict[str, Any] = schema.get("properties", {})
    defs: dict[str, Any] = schema.get(_DEFS_KEY, {})
    field_names: list[str] = []
    field_lines: list[str] = []
    for name, prop in properties.items():
        if name == "type":
            continue
        field_names.append(name)
        rendered = _bridge_render_type(prop, defs)
        field_lines.append(f"  readonly {name}: {rendered};\n")
    declaration = "export interface FrameEnvelope {\n" + "".join(field_lines) + "}\n"
    return (frozenset(field_names), declaration)


def _bridge_render_class(
    name: str,
    model: type[BaseModel],
    envelope_fields: frozenset[str],
) -> str:
    """Render a single ``export interface <Name> extends FrameEnvelope { ... }`` block.

    Envelope fields are excluded from the per-class body because they
    live on the shared ``FrameEnvelope`` parent. The set is supplied
    by the caller so a single derivation from ``StrictDataSchema``
    covers both the FrameEnvelope declaration and the per-class
    body's skip-list — the two cannot drift.

    Args:
        name: Backend Pydantic class name (preserved verbatim on the bridge side).
        model: The Pydantic class itself.
        envelope_fields: Field names that live on the shared
            ``FrameEnvelope`` parent and must NOT be re-emitted per
            class.

    Returns:
        Multi-line TypeScript interface declaration with trailing blank line separator
        prepared for joining.
    """
    schema: dict[str, Any] = model.model_json_schema(mode="serialization")
    defs: dict[str, Any] = schema.get(_DEFS_KEY, {})
    properties: dict[str, Any] = schema.get("properties", {})
    omittable_fields = {
        field.serialization_alias or field_name
        for field_name, field in model.model_fields.items()
        if field.exclude_if is not None
    }

    lines: list[str] = [f"export interface {name} extends FrameEnvelope {{\n"]
    for field_name, prop in properties.items():
        if field_name in envelope_fields:
            continue
        key = f"{field_name}?" if field_name in omittable_fields else field_name
        lines.append(_bridge_render_field(key, prop, defs))
    lines.append("}\n")
    return "".join(lines)


def generate_bridge_wire_contract(output_path: Path, allowed_root: Path) -> str:
    """Generate the bridge wire-contract TypeScript file.

    Emits a header-only TS module containing a shared ``FrameEnvelope``
    interface plus one ``export interface`` per allow-listed Pydantic
    class. The output is deterministic: classes are emitted in
    alphabetical order, fields preserve their Pydantic dataclass-field
    declaration order, and no per-interface JSDoc is emitted (the
    output stays free of internal Snapper jargon by construction).

    Args:
        output_path: Absolute path to the generated TS file. The
            parent directory is created if missing. The file is
            overwritten unconditionally.
        allowed_root: Existing directory that bounds the generated artifact.

    Returns:
        The generated content (also written to disk).
    """
    safe_output_path = resolve_path_within_root(
        output_path,
        allowed_root,
        must_exist=False,
    )
    envelope_fields, envelope_declaration = _bridge_envelope_spec()
    blocks: list[str] = [_BRIDGE_HEADER, "", envelope_declaration]
    for name, model in _bridge_allowlist():
        blocks.append("")
        blocks.append(_bridge_render_class(name, model, envelope_fields))
    content = "\n".join(blocks)
    safe_output_path.parent.mkdir(parents=True, exist_ok=True)
    safe_output_path = resolve_path_within_root(
        safe_output_path,
        allowed_root,
        must_exist=False,
    )
    safe_output_path.write_text(content, encoding="utf-8", newline="\n")
    print(f"Generated {safe_output_path}")
    print(f"  - {len(_bridge_allowlist())} bridge interfaces")
    return content


class GenerateTypesArgs(argparse.Namespace):
    """Typed CLI arguments for the type generator."""

    openapi: bool
    export: bool
    frontend: bool
    frontend_ws: bool
    frontend_api: bool
    entities: bool
    permissions: bool
    ios: bool
    bridge: bool
    bridge_output: str | None
    strip_eslint_disable: bool
    postprocess_openapi_types: bool
    all: bool


def _strip_jsdoc_blocks(content: str, keep_first: bool = True) -> str:
    """Strip JSDoc ``/** ... */`` comment blocks from generated TypeScript.

    The openapi-typescript + json-schema-to-typescript generators emit a JSDoc
    block for every operation / schema / field carrying the backend's Python
    docstring. Those descriptions duplicate the Python source of truth and
    balloon the generated file by ~50%. Stripping them shrinks Sonar's
    analyzed-code surface dramatically without changing any type.

    When ``keep_first`` is True (default), the first JSDoc block is preserved
    because generators emit it as the "do not hand-edit" file header.
    """
    lines = content.splitlines(keepends=True)
    result: list[str] = []
    in_skip = False
    seen_first = False

    for line in lines:
        stripped = line.lstrip()
        if in_skip:
            if "*/" in line:
                in_skip = False
            continue
        if stripped.startswith("/**"):
            if keep_first and not seen_first:
                seen_first = True
                result.append(line)
                continue
            if "*/" in line[line.index("/**") + 3 :]:
                continue
            in_skip = True
            continue
        result.append(line)
    return "".join(result)


_OPENAPI_UNION_LINE_RE = re.compile(r'^(\s+\w+\??:\s+)("[\w]+"(?: \| "[\w]+")+)(;?)\s*$')
"""Match an openapi-typescript field typed as an inline string-literal union."""

_OPENAPI_UNION_THRESHOLD = 3
"""Occurrences of one union before it is worth naming.

Below this a shared alias costs more indirection than the duplication it
removes; at or above it Sonar reports the repetition, which is what previously
forced a hand-edited alias into a generated file.
"""

_KNOWN_OPENAPI_UNION_ALIASES: dict[str, str] = {
    '"kraken" | "kraken_futures" | "kraken_equities" | "walutomat" | "polygon"': (
        "MarketDataExchange"
    ),
}
"""Semantic names for unions whose generated field name would read poorly."""


def _hoist_openapi_literal_unions(content: str) -> str:
    """Name every literal union repeated often enough to be worth an alias.

    openapi-typescript inlines an enum at each use site, so one backend Literal
    becomes many identical unions and static analysis reports the duplication.
    Naming them here keeps the generated file the single source of truth: an
    alias added by hand survives only until the next regeneration.

    Args:
        content: Post-rename openapi-typescript output.

    Returns:
        The same file with repeated unions replaced by declared aliases.
    """
    lines = content.split("\n")
    occurrences: dict[str, list[int]] = {}
    names: dict[str, str] = {}
    for index, line in enumerate(lines):
        match = _OPENAPI_UNION_LINE_RE.match(line)
        if match is None:
            continue
        union = match.group(2)
        occurrences.setdefault(union, []).append(index)
        names.setdefault(union, match.group(1).strip().split(":")[0].rstrip("?").strip())
    repeated = {
        union: indexes
        for union, indexes in occurrences.items()
        if len(indexes) >= _OPENAPI_UNION_THRESHOLD
    }
    if not repeated:
        return content
    aliases: dict[str, str] = {}
    used: set[str] = set()
    for union in sorted(repeated):
        known = _KNOWN_OPENAPI_UNION_ALIASES.get(union)
        if known is not None:
            alias = known
        else:
            camel = snake_to_camel(names[union])
            base = camel[0].upper() + camel[1:]
            alias = base
            suffix = 2
            while alias in used:
                alias = f"{base}{suffix}"
                suffix += 1
        aliases[union] = alias
        used.add(alias)
        for index in repeated[union]:
            lines[index] = lines[index].replace(union, alias)
    declarations = [f"type {aliases[union]} = {union};" for union in sorted(repeated)]
    insert_at = next(
        (index for index, line in enumerate(lines) if line.startswith("export ")),
        len(lines),
    )
    return "\n".join(lines[:insert_at] + declarations + [""] + lines[insert_at:])


_OPENAPI_METHODS = frozenset({"get", "put", "post", "delete", "options", "head", "patch", "trace"})
_OPENAPI_PATH_ENTRY = re.compile(
    r'^(    "(?:[^"\\]|\\.)+": )\{\n'
    r"        parameters: \{\n(?P<parameters>.*?)^        \};\n"
    r"(?P<methods>.*?)^    \};$",
    re.MULTILINE | re.DOTALL,
)
_OPENAPI_PATH_METHOD = re.compile(
    r"        (?P<method>\w+)(?P<optional>\?): never;"
    r'|        (?P<required>\w+): (?P<operation>Operations\["(?:[^"\\]|\\.)+"\]);'
)
_OPENAPI_EMPTY_PARAMETERS = """            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
"""
_OPENAPI_PATH_HELPER = """type OpenApiPathItem<T, P = {
    query?: never;
    header?: never;
    path?: never;
    cookie?: never;
}> = { parameters: P } & T & {
    [M in Exclude<"get" | "put" | "post" | "delete" | "options" | "head" | "patch" | "trace", keyof T>]?: never;
};

"""


def _openapi_path_operations(methods: str) -> list[str] | None:
    """Accept only the complete generated method inventory without losing modifiers.

    Args:
        methods: Generated method property lines for one path.

    Returns:
        Required operation properties, or None for an unfamiliar or incomplete shape.
    """
    seen: set[str] = set()
    required: list[str] = []
    for line in methods.splitlines():
        match = _OPENAPI_PATH_METHOD.fullmatch(line)
        if match is None:
            return None
        method = match.group("method") or match.group("required")
        if method not in _OPENAPI_METHODS or method in seen:
            return None
        seen.add(method)
        if match.group("required") is not None:
            required.append(line)
    return required if seen == _OPENAPI_METHODS else None


def _openapi_operation_alias(operation_id: str) -> str:
    """Derive one meaningful PascalCase alias from a validated operation identifier.

    Args:
        operation_id: Nonempty generated operation identifier.

    Returns:
        Stable PascalCase alias using the generator's existing naming convention.
    """
    name = snake_to_camel(operation_id)
    return "OpenApiOperation" + name[0].upper() + name[1:]


def _openapi_operation_collisions(paths: str) -> set[str]:
    """Reserve every ambiguous normalized alias before rewriting any path.

    Args:
        paths: Original Paths declaration.

    Returns:
        Alias names shared by distinct operation identifiers.
    """
    aliases: dict[str, set[str]] = {}
    for identifier in re.findall(r'Operations\["(_*[A-Za-z][A-Za-z0-9_]*)"\]', paths):
        alias = _openapi_operation_alias(identifier)
        aliases.setdefault(alias, set()).add(identifier)
    return {alias for alias, identifiers in aliases.items() if len(identifiers) > 1}


def _openapi_aliased_operations(
    operations: list[str], occupied: set[str]
) -> tuple[list[str], dict[str, str]] | None:
    """Name operation references by their stable IDs without colliding with source names.

    Args:
        operations: Required operation properties of one recognized path.
        occupied: Identifier spellings already present in the original generated source.

    Returns:
        Rewritten properties and alias declarations, or None for unsafe identifiers.
    """
    rewritten: list[str] = []
    pending: dict[str, str] = {}
    for line in operations:
        operation = re.search(r'Operations\["(_*[A-Za-z][A-Za-z0-9_]*)"\]', line)
        if operation is None:
            return None
        alias = _openapi_operation_alias(operation.group(1))
        if alias in occupied:
            return None
        pending[alias] = operation.group(0)
        rewritten.append(line.replace(operation.group(0), alias))
    return rewritten, pending


def _hoist_openapi_path_items(content: str) -> str:
    """Share path boilerplate while preserving required operations and parameter shapes.

    Args:
        content: Renamed and comment-stripped openapi-typescript source.

    Returns:
        Source with recognized Paths entries represented by a structural mapped helper.
    """
    if "OpenApiPathItem" in content:
        return content
    root = re.search(
        r"^export (?:interface Paths|type Paths =) \{\n.*?^\};?",
        content,
        re.MULTILINE | re.DOTALL,
    )
    if root is None:
        return content

    aliases: dict[str, str] = {}
    occupied = set(re.findall(r"[A-Za-z_$][A-Za-z0-9_$]*", content))
    occupied.update(_openapi_operation_collisions(root.group(0)))

    def replace(entry: re.Match[str]) -> str:
        """Retain unfamiliar entries verbatim instead of widening their public type."""
        operations = _openapi_path_operations(entry.group("methods"))
        if operations is None:
            return entry.group(0)
        aliased = _openapi_aliased_operations(operations, occupied)
        if aliased is None:
            return entry.group(0)
        operations, pending = aliased
        aliases.update(pending)
        parameters = entry.group("parameters")
        suffix = "" if parameters == _OPENAPI_EMPTY_PARAMETERS else ", {\n" + parameters + "    }"
        return (
            entry.group(1)
            + "OpenApiPathItem<{\n"
            + "\n".join(operations)
            + "\n    }"
            + suffix
            + ">;"
        )

    original = root.group(0)
    updated = _OPENAPI_PATH_ENTRY.sub(replace, original)
    if updated == original:
        return content
    declarations = "\n".join(
        f"type {name} = {expression};" for name, expression in sorted(aliases.items())
    )
    return (
        content[: root.start()]
        + declarations
        + "\n\n"
        + _OPENAPI_PATH_HELPER
        + updated
        + content[root.end() :]
    )


_OPENAPI_USER_PROFILE_BLOCK = re.compile(
    r"^        (?P<name>UserDirectoryProfile|UserProfile): \{\n"
    r"(?P<shared>(?:            \S[^\n]*;\n)+)"
    r"(?P<own>            (?:delegate_public_id|has_active_delegate_registration)\??:[^\n]+;\n)"
    r"        \};$",
    re.MULTILINE,
)


def _hoist_user_profile_fields(content: str) -> str:
    """Share identical profile fields while keeping each profile's final field separate.

    Args:
        content: OpenAPI TypeScript after normalizing types and stripping comments.

    Returns:
        TypeScript with shared profile fields declared once when both profiles match.
    """
    matches = list(_OPENAPI_USER_PROFILE_BLOCK.finditer(content))
    if len(matches) != 2 or {match["name"] for match in matches} != set(_USER_PROFILE_SCHEMAS):
        return content
    shared = matches[0]["shared"]
    if shared != matches[1]["shared"]:
        return content
    fields = "\n".join(line[8:] for line in shared.splitlines())
    updated = _OPENAPI_USER_PROFILE_BLOCK.sub(
        r"        \g<name>: UserProfileFields & {\n\g<own>        };", content
    )
    prefix, keyword, exports = updated.partition("export ")
    return f"{prefix}type UserProfileFields = {{\n{fields}\n}};\n\n{keyword}{exports}"


def postprocess_openapi_typescript_file(
    file_path: Path, *, openapi_spec_path: Path | None = None
) -> None:
    """Normalize openapi-typescript root export naming + strip JSDoc noise.

    This repository enforces naming conventions that prefer PascalCase for
    exported types. The `openapi-typescript` generator emits root exports named
    `paths`, `components`, and `operations`. This function renames those exports
    to `Paths`, `Components`, and `Operations` and updates intra-file references.

    Also strips JSDoc blocks (duplicate Python docstrings) to shrink the file
    footprint for static analysis tools.

    Args:
        file_path: Path to the generated `api.generated.ts` file.
        openapi_spec_path: Path to the source OpenAPI JSON. When provided,
            the response-side widening pass uses the spec's ``requestBody``
            references (transitively closed) to identify request-side schemas
            that must NOT be widened, instead of falling back to a name-suffix
            heuristic. Pass None to skip the widening entirely.
    """
    if not file_path.is_file():
        return

    content = file_path.read_text(encoding="utf-8")
    updated = content

    updated = re.sub(r"\bexport\s+interface\s+paths\b", "export interface Paths", updated)
    updated = re.sub(r"\bexport\s+interface\s+components\b", "export interface Components", updated)
    updated = re.sub(r"\bexport\s+interface\s+operations\b", "export interface Operations", updated)

    updated = re.sub(r"\bexport\s+type\s+paths\s*=", "export type Paths =", updated)
    updated = re.sub(r"\bexport\s+type\s+components\s*=", "export type Components =", updated)
    updated = re.sub(r"\bexport\s+type\s+operations\s*=", "export type Operations =", updated)

    updated = updated.replace("paths[", "Paths[")
    updated = updated.replace("components[", "Components[")
    updated = updated.replace("operations[", "Operations[")

    _json_type_replacements = {
        'Components["schemas"]["JsonValue"]': _TS_RECORD_UNKNOWN,
        'Components["schemas"]["JsonObject"]': _TS_RECORD_UNKNOWN,
        'Components["schemas"]["JsonPrimitive"]': "string | number | boolean | null",
        'Components["schemas"]["JsonArray"]': "unknown[]",
    }
    for old, new in _json_type_replacements.items():
        updated = updated.replace(old, new)

    if openapi_spec_path is not None and openapi_spec_path.is_file():
        request_schema_names = _request_schema_names_from_openapi(openapi_spec_path)
    else:
        request_schema_names = frozenset()
    updated = _widen_optional_nullable_to_undefined(updated, request_schema_names)
    updated = _strip_jsdoc_blocks(updated)
    updated = _hoist_openapi_literal_unions(updated)
    updated = _hoist_openapi_path_items(updated)
    updated = _hoist_user_profile_fields(updated)

    if updated != content:
        file_path.write_text(updated, encoding="utf-8")


_SCHEMA_BLOCK_OPEN = re.compile(r"^\s+(?P<name>[A-Za-z](?a:\w*)):\s*\{\s*$")
_OPENAPI_REF_PATTERN = re.compile(r"#/components/schemas/(\w+)")


def _widen_optional_nullable_segment(segment: str) -> str:
    """Widen one semicolon-delimited optional nullable type segment.

    Args:
        segment: TypeScript source before a semicolon.

    Returns:
        Segment with undefined appended when it ends in an optional null union.
    """
    if "?:" not in segment or not segment.endswith("null"):
        return segment
    before_null = segment[: -len("null")]
    if not before_null.rstrip().endswith("|"):
        return segment
    return f"{segment} | undefined"


def _widen_optional_nullable_line(line: str) -> str:
    """Widen every optional nullable property on one TypeScript line.

    Args:
        line: One generated TypeScript source line.

    Returns:
        Line with qualifying semicolon-delimited segments widened.
    """
    return ";".join(_widen_optional_nullable_segment(part) for part in line.split(";"))


def _widen_optional_nullable_to_undefined(
    content: str, request_schema_names: frozenset[str]
) -> str:
    """Widen ``key?: T | null;`` to ``key?: T | null | undefined;``.

    Reconciles ``openapi-typescript`` output (which omits ``| undefined`` on
    optional properties) with Zod-inferred response shapes (Zod's
    ``.nullable().optional()`` returns ``T | null | undefined``). Without this
    widening, ``exactOptionalPropertyTypes: true`` rejects the assignment of
    Zod's parse output to the OpenAPI type because the optional property's
    value type does not include ``undefined``.

    The patch is idempotent: a property already widened to
    ``key?: T | null | undefined;`` will not match the regex (the trailing
    ``| null`` capture requires a semicolon immediately after).

    Scope rules:

    1. Only ``key?: T | null;`` (trailing ``| null`` + semicolon) is widened.
       Plain ``key?: T;`` patterns are mostly request-body framework or
       discrimination (``?: never``); leaving them alone is safe.
    2. **Request-side schemas are excluded.** ``request_schema_names`` is the
       transitively-closed set of schema names reachable from any
       ``requestBody.$ref`` in the OpenAPI spec. Those types are JS→server
       inputs whose contract is "absent OR null, never explicit
       ``undefined``"; widening them would let callers pass literal
       ``undefined``, weakening the input contract.

    Args:
        content: Generated TypeScript source.
        request_schema_names: Schemas reachable from request bodies (including
            payload sub-schemas). Pass an empty frozenset to widen everything.

    Returns:
        Source with response-side optional nullable properties widened.
    """
    out_lines: list[str] = []
    block_stack: list[str | None] = []

    for line in content.splitlines(keepends=True):
        stripped_open = _SCHEMA_BLOCK_OPEN.match(line)
        if stripped_open:
            block_stack.append(stripped_open.group("name"))
        elif line.lstrip().startswith("};") or line.lstrip().startswith("}"):
            if block_stack:
                block_stack.pop()

        innermost_named_block = next(
            (name for name in reversed(block_stack) if name is not None),
            None,
        )
        is_request_block = (
            innermost_named_block is not None and innermost_named_block in request_schema_names
        )

        if is_request_block:
            out_lines.append(line)
            continue

        out_lines.append(_widen_optional_nullable_line(line))

    return "".join(out_lines)


def _request_schema_roots(paths: dict[str, Any]) -> set[str]:
    """Collect schema references used directly by request bodies.

    Args:
        paths: OpenAPI paths object.

    Returns:
        Names referenced from request-body definitions.
    """
    roots: set[str] = set()
    for path_item in paths.values():
        if not isinstance(path_item, dict):
            continue
        for operation in path_item.values():
            if not isinstance(operation, dict):
                continue
            request_body = operation.get("requestBody")
            if isinstance(request_body, dict):
                _collect_refs(request_body, roots)
    return roots


def _transitive_schema_refs(request_roots: set[str], schemas: dict[str, Any]) -> frozenset[str]:
    """Close request schema names over component-schema references.

    Args:
        request_roots: Schema names referenced directly by request bodies.
        schemas: OpenAPI component schemas object.

    Returns:
        Direct and transitively referenced request schema names.
    """
    seen: set[str] = set()
    pending = set(request_roots)
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        schema = schemas.get(name)
        if schema is None:
            continue
        sub_refs: set[str] = set()
        _collect_refs(schema, sub_refs)
        pending |= sub_refs - seen
    return frozenset(seen)


def _request_schema_names_from_openapi(openapi_spec_path: Path) -> frozenset[str]:
    """Transitively close schemas reachable from any ``requestBody`` in the spec.

    Returns the canonical "do-not-widen" set: every schema that's reachable
    by walking ``$ref`` links starting from each operation's
    ``requestBody.content.*.schema``. Includes inner payload schemas wrapped
    in request envelopes (e.g. ``RefreshTokenPayload`` referenced via
    ``RefreshTokenRequest.payload``).

    Args:
        openapi_spec_path: Path to the OpenAPI JSON spec.

    Returns:
        Schema names that participate in any request body.
    """
    spec = json.loads(openapi_spec_path.read_text(encoding="utf-8"))
    schemas = spec.get("components", {}).get("schemas", {})
    request_roots = _request_schema_roots(spec.get("paths", {}))
    return _transitive_schema_refs(request_roots, schemas)


def _collect_refs(node: object, refs: set[str]) -> None:
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                match = _OPENAPI_REF_PATTERN.match(value)
                if match:
                    refs.add(match.group(1))
            else:
                _collect_refs(value, refs)
    elif isinstance(node, list):
        for item in node:
            _collect_refs(item, refs)


def main() -> int:
    """Main entry point.

    Returns:
        Exit code (0 for success)
    """
    parser = argparse.ArgumentParser(
        description="Unified type generator for frontend and iOS",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    python scripts/generate_types.py --openapi       # Export OpenAPI spec from FastAPI
    python scripts/generate_types.py --export        # Export JSON schemas only
    python scripts/generate_types.py --frontend      # Generate all Zod schemas
    python scripts/generate_types.py --frontend-ws   # Generate WS Zod schemas only
    python scripts/generate_types.py --frontend-api  # Generate API Zod schemas only
    python scripts/generate_types.py --entities      # Generate entity interfaces
    python scripts/generate_types.py --permissions   # Generate permissions types
    python scripts/generate_types.py --ios           # Generate Swift types
    python scripts/generate_types.py --all           # Everything (default)
        """,
    )
    parser.add_argument("--openapi", action="store_true", help="Export OpenAPI spec from FastAPI")
    parser.add_argument("--export", action="store_true", help="Export JSON schemas")
    parser.add_argument("--frontend", action="store_true", help="Generate all frontend Zod schemas")
    parser.add_argument("--frontend-ws", action="store_true", help="Generate WS Zod schemas only")
    parser.add_argument("--frontend-api", action="store_true", help="Generate API Zod schemas only")
    parser.add_argument("--entities", action="store_true", help="Generate entity interfaces")
    parser.add_argument(
        "--permissions", action="store_true", help="Generate frontend permissions types"
    )
    parser.add_argument("--ios", action="store_true", help="Generate iOS Swift types")
    parser.add_argument(
        "--bridge",
        action="store_true",
        help="Generate the snapper-mcp bridge wire-contract TypeScript file",
    )
    parser.add_argument(
        "--bridge-output",
        default=None,
        help=(
            "Override the bridge wire-contract output path "
            "(default: integrations/snapper-mcp/src/generated/wire-contract.ts)"
        ),
    )
    parser.add_argument(
        "--strip-eslint-disable",
        action="store_true",
        help="Strip eslint-disable comment from frontend ws.generated.ts",
    )
    parser.add_argument(
        "--postprocess-openapi-types",
        action="store_true",
        help="Post-process frontend api.generated.ts to use PascalCase root exports",
    )
    parser.add_argument("--all", action="store_true", help="All of the above (default)")
    args: GenerateTypesArgs = parser.parse_args(namespace=GenerateTypesArgs())

    project_root = Path(__file__).parent.parent

    if not _args_has_specific_targets(args):
        args.all = True

    _run_openapi_export(args, project_root)
    _run_schema_exports(args, project_root)
    _run_frontend_generators(args, project_root)
    _run_entity_generator(args, project_root)
    _run_permissions_generator(args, project_root)
    _run_ios_generator(args, project_root)
    _run_bridge_generator(args, project_root)
    _run_strip_eslint_disable(args, project_root)
    _run_openapi_typescript_postprocess(args, project_root)

    return 0


def _args_has_specific_targets(args: GenerateTypesArgs) -> bool:
    """Return True when at least one explicit generator target is requested.

    Args:
        args: Parsed CLI arguments.

    Returns:
        True when any target flag is set, False otherwise.
    """
    return any(
        [
            args.openapi,
            args.export,
            args.frontend,
            args.frontend_ws,
            args.frontend_api,
            args.entities,
            args.permissions,
            args.ios,
            args.bridge,
            bool(args.strip_eslint_disable),
            bool(args.postprocess_openapi_types),
        ]
    )


def _run_openapi_export(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run OpenAPI export when requested."""
    if args.openapi or args.all:
        print("=== Exporting OpenAPI Spec ===")
        export_openapi_spec(project_root)


def _run_schema_exports(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run schema exports when requested."""
    if args.export or args.all:
        print("=== Exporting JSON Schemas ===")
        export_ws_schemas(project_root)
        export_openapi_schemas(project_root)


def _run_frontend_generators(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run frontend type generation depending on flags."""
    if args.frontend or args.all:
        print("\n=== Generating Frontend Types (Zod) ===")
        generate_zod_ws(project_root)
        generate_zod_api(project_root)
        return

    if args.frontend_ws:
        generate_zod_ws(project_root)
        return

    if args.frontend_api:
        generate_zod_api(project_root)


def _run_entity_generator(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run entity interface generation when requested."""
    if args.entities or args.all:
        print("\n=== Generating Entity Interfaces ===")
        generate_entities(project_root)


def _run_permissions_generator(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run permissions type generation when requested."""
    if args.permissions or args.all:
        print("\n=== Generating Permissions Types ===")
        generate_permissions(project_root)


def _run_ios_generator(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run iOS type generation when requested."""
    if args.ios or args.all:
        print("\n=== Generating iOS Types (Swift) ===")
        generate_ios_types(project_root)


def _run_bridge_generator(args: GenerateTypesArgs, project_root: Path) -> None:
    """Run bridge wire-contract generation when requested.

    The bridge target is intentionally excluded from ``--all``: regen
    crosses a submodule boundary, and the bridge stack typecheck is
    not part of the main repo's default quality gate. Developers run
    ``make ts-bridge`` (or ``make bridge-regen``) to opt in.
    """
    if not args.bridge:
        return
    print("\n=== Generating Bridge Wire-Contract ===")
    safe_root = canonical_directory(project_root)
    if args.bridge_output is not None:
        output_path = Path(args.bridge_output)
        if not output_path.is_absolute():
            output_path = safe_root / output_path
    else:
        output_path = safe_root / _BRIDGE_OUTPUT_DEFAULT
    safe_output_path = resolve_path_within_root(
        output_path,
        safe_root,
        must_exist=False,
    )
    generate_bridge_wire_contract(safe_output_path, safe_root)


def strip_eslint_disable_file(file_path: Path, allowed_root: Path) -> None:
    """Remove the eslint-disable header + JSDoc noise from a generated TS file.

    Args:
        file_path: Path to the generated file.
        allowed_root: Existing directory that bounds the generated artifact.
    """
    safe_file_path = resolve_path_within_root(
        file_path,
        allowed_root,
        must_exist=False,
    )
    if not safe_file_path.is_file():
        return

    content = safe_file_path.read_text(encoding="utf-8")
    updated = content.replace("/* eslint-disable */\n", "")
    updated = _strip_jsdoc_blocks(updated)

    if updated != content:
        with safe_file_path.open("w", encoding="utf-8") as stream:
            stream.write(updated)


def _run_strip_eslint_disable(args: GenerateTypesArgs, project_root: Path) -> None:
    """Strip eslint-disable header from the generated frontend file when requested."""
    if not args.strip_eslint_disable:
        return

    safe_root = canonical_directory(project_root)
    file_path = resolve_path_within_root(
        _STRIP_ESLINT_DISABLE_TARGET,
        safe_root,
        must_exist=False,
    )
    strip_eslint_disable_file(file_path, safe_root)


def _run_openapi_typescript_postprocess(args: GenerateTypesArgs, project_root: Path) -> None:
    """Post-process openapi-typescript output when requested."""
    if not args.postprocess_openapi_types:
        return

    file_path = project_root.resolve() / _OPENAPI_TYPESCRIPT_TARGET
    openapi_spec_path = project_root.resolve() / "build" / "openapi.json"
    postprocess_openapi_typescript_file(file_path, openapi_spec_path=openapi_spec_path)


if __name__ == "__main__":
    raise SystemExit(main())
