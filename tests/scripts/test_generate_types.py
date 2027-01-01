"""Tests for scripts/generate_types.py."""

import builtins
import json
import sys
from collections.abc import Iterable
from collections.abc import Set
from pathlib import Path
from typing import Any
from typing import Self
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

import scripts.generate_types as generate_types
from scripts.generate_types import ENTITY_EXCLUDE_FIELDS
from scripts.generate_types import ENTITY_UNION_ID_FIELDS
from scripts.generate_types import SWIFT_KEYWORD_RENAMES
from scripts.generate_types import _collect_refs
from scripts.generate_types import _register_openapi_schema
from scripts.generate_types import _request_schema_names_from_openapi
from scripts.generate_types import _strip_jsdoc_blocks
from scripts.generate_types import _widen_optional_nullable_to_undefined
from scripts.generate_types import _with_unicode_length_import
from scripts.generate_types import camel_to_lower
from scripts.generate_types import derive_entity_name
from scripts.generate_types import discover_ws_schemas
from scripts.generate_types import export_openapi_schemas
from scripts.generate_types import export_openapi_spec
from scripts.generate_types import export_ws_schemas
from scripts.generate_types import extract_repeated_unions
from scripts.generate_types import fix_refs_openapi
from scripts.generate_types import fix_refs_pydantic
from scripts.generate_types import generate_entities
from scripts.generate_types import generate_entity_interface
from scripts.generate_types import generate_ios_permissions
from scripts.generate_types import generate_ios_types
from scripts.generate_types import generate_permissions
from scripts.generate_types import generate_swift_enum
from scripts.generate_types import generate_swift_struct
from scripts.generate_types import generate_swift_types
from scripts.generate_types import generate_zod_api
from scripts.generate_types import generate_zod_object_schema
from scripts.generate_types import generate_zod_schema_definition
from scripts.generate_types import generate_zod_ws
from scripts.generate_types import get_any_codable_helper
from scripts.generate_types import json_type_to_swift
from scripts.generate_types import json_type_to_ts_entity
from scripts.generate_types import json_type_to_zod
from scripts.generate_types import main
from scripts.generate_types import make_const_fields_required
from scripts.generate_types import postprocess_openapi_typescript_file
from scripts.generate_types import snake_to_camel
from scripts.generate_types import strip_eslint_disable_file
from scripts.generate_types import strip_primitive_titles
from scripts.generate_types import to_camel_case
from scripts.generate_types import topological_sort_schemas
from snapper.auth.domain.permissions import RESOURCE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.core.json_types import JsonObject


def _order_openapi_fixture() -> JsonObject:
    """Builds a minimal OpenAPI fixture with transitive request-body refs."""
    return {
        "components": {
            "schemas": {
                "OrderRequest": {
                    "type": "object",
                    "properties": {
                        "payload": {"$ref": "#/components/schemas/OrderBody"},
                    },
                },
                "OrderBody": {
                    "type": "object",
                    "properties": {
                        "side": {"$ref": "#/components/schemas/OrderSide"},
                    },
                },
                "OrderSide": {"type": "string", "enum": ["buy", "sell"]},
                "OrderResponse": {
                    "type": "object",
                    "properties": {
                        "topic": {"type": "string", "nullable": True},
                    },
                },
            },
        },
        "paths": {
            "/ignored": "not a path item",
            "/orders": {
                "parameters": [],
                "post": {
                    "requestBody": {
                        "content": {
                            "application/json": {
                                "schema": {
                                    "$ref": "#/components/schemas/OrderRequest",
                                },
                            },
                        },
                    },
                },
                "put": {"requestBody": "not a request body object"},
            },
        },
    }


class TestFixRefsPydantic:
    """Tests for fix_refs_pydantic function."""

    def test_fixes_defs_to_definitions(self) -> None:
        """Converts $defs to definitions."""
        obj: dict[str, Any] = {"$ref": "#/$defs/SomeType"}
        result = fix_refs_pydantic(obj)
        assert result == {"$ref": "#/definitions/SomeType"}

    def test_preserves_non_defs_refs(self) -> None:
        """Keeps non-$defs refs unchanged."""
        obj: dict[str, Any] = {"$ref": "#/other/path"}
        result = fix_refs_pydantic(obj)
        assert result == {"$ref": "#/other/path"}

    def test_processes_nested_dicts(self) -> None:
        """Processes nested dictionaries."""
        obj: dict[str, Any] = {"properties": {"field": {"$ref": "#/$defs/FieldType"}}}
        result = fix_refs_pydantic(obj)
        expected: dict[str, Any] = {"properties": {"field": {"$ref": "#/definitions/FieldType"}}}
        assert result == expected

    def test_processes_lists(self) -> None:
        """Processes list items."""
        obj: list[Any] = [{"$ref": "#/$defs/Type1"}, {"$ref": "#/$defs/Type2"}]
        result = fix_refs_pydantic(obj)
        assert result == [
            {"$ref": "#/definitions/Type1"},
            {"$ref": "#/definitions/Type2"},
        ]

    def test_returns_primitives_unchanged(self) -> None:
        """Returns primitives unchanged."""
        assert fix_refs_pydantic("string") == "string"
        assert fix_refs_pydantic(123) == 123
        assert fix_refs_pydantic(True) is True
        assert fix_refs_pydantic(None) is None


class TestFixRefsOpenapi:
    """Tests for fix_refs_openapi function."""

    def test_fixes_components_schemas_to_definitions(self) -> None:
        """Converts components/schemas to definitions."""
        obj: dict[str, Any] = {"$ref": "#/components/schemas/SomeType"}
        result = fix_refs_openapi(obj)
        assert result == {"$ref": "#/definitions/SomeType"}

    def test_preserves_other_refs(self) -> None:
        """Keeps non-components refs unchanged."""
        obj: dict[str, Any] = {"$ref": "#/other/path"}
        result = fix_refs_openapi(obj)
        assert result == {"$ref": "#/other/path"}

    def test_processes_nested_structures(self) -> None:
        """Processes nested dictionaries."""
        obj: dict[str, Any] = {"items": {"$ref": "#/components/schemas/Item"}}
        result = fix_refs_openapi(obj)
        assert result == {"items": {"$ref": "#/definitions/Item"}}

    def test_processes_lists(self) -> None:
        """Processes list items."""
        obj: list[Any] = [
            {"$ref": "#/components/schemas/A"},
            {"$ref": "#/components/schemas/B"},
        ]
        result = fix_refs_openapi(obj)
        assert result == [
            {"$ref": "#/definitions/A"},
            {"$ref": "#/definitions/B"},
        ]

    def test_returns_primitives_unchanged(self) -> None:
        """Returns primitives unchanged."""
        assert fix_refs_openapi("string") == "string"
        assert fix_refs_openapi(42) == 42


class TestMakeConstFieldsRequired:
    """Tests for make_const_fields_required function."""

    def test_adds_const_fields_to_required(self) -> None:
        """Adds const fields to required list."""
        schema: dict[str, Any] = {
            "properties": {
                "type": {"const": "event"},
                "data": {"type": "object"},
            },
            "required": ["data"],
        }
        result = make_const_fields_required(schema)
        required = result.get("required", [])
        assert isinstance(required, list)
        assert "type" in required
        assert "data" in required

    def test_handles_missing_required_field(self) -> None:
        """Creates required list if missing."""
        schema: dict[str, Any] = {
            "properties": {
                "type": {"const": "event"},
            }
        }
        result = make_const_fields_required(schema)
        required = result.get("required", [])
        assert isinstance(required, list)
        assert "type" in required

    def test_removes_default_from_const_fields(self) -> None:
        """Removes default from const fields."""
        schema: dict[str, Any] = {
            "properties": {
                "type": {"const": "event", "default": "event"},
            }
        }
        result = make_const_fields_required(schema)
        assert isinstance(result, dict)
        props = result.get("properties", {})
        assert isinstance(props, dict)
        type_schema = props.get("type", {})
        assert isinstance(type_schema, dict)
        assert "default" not in type_schema

    def test_returns_non_dict_unchanged(self) -> None:
        """Returns non-dict unchanged."""
        not_dict: Any = "not a dict"
        result = make_const_fields_required(not_dict)
        assert result == "not a dict"

    def test_processes_nested_definitions(self) -> None:
        """Processes nested definitions."""
        schema: dict[str, Any] = {
            "definitions": {
                "SubType": {
                    "properties": {
                        "kind": {"const": "sub"},
                    }
                }
            }
        }
        result = make_const_fields_required(schema)
        assert "definitions" in result

    def test_processes_lists_in_schema(self) -> None:
        """Processes lists containing objects."""
        schema: dict[str, Any] = {
            "oneOf": [
                {"properties": {"type": {"const": "a"}}},
                {"properties": {"type": {"const": "b"}}},
            ]
        }
        result = make_const_fields_required(schema)
        assert "oneOf" in result

    def test_handles_non_dict_property_schema(self) -> None:
        """Handles non-dict property schema."""
        schema: dict[str, Any] = {
            "properties": {
                "field": "not_a_dict",
            }
        }
        result = make_const_fields_required(schema)
        assert isinstance(result, dict)
        props = result["properties"]
        assert isinstance(props, dict)
        assert props["field"] == "not_a_dict"

    def test_const_field_already_in_required(self) -> None:
        """Does not duplicate const field in required."""
        schema: dict[str, Any] = {
            "properties": {
                "type": {"const": "event"},
            },
            "required": ["type"],
        }
        result = make_const_fields_required(schema)
        required = result.get("required", [])
        assert isinstance(required, list)
        assert required.count("type") == 1

    def test_required_not_a_list(self) -> None:
        """Handles required not being a list."""
        schema: dict[str, Any] = {
            "properties": {
                "type": {"const": "event"},
            },
            "required": "invalid",
        }
        result = make_const_fields_required(schema)
        assert result["required"] == "invalid"


class TestPostprocessOpenapiTypescriptFile:
    """Tests for postprocess_openapi_typescript_file function."""

    @pytest.mark.parametrize(
        ("session_name", "session_field", "shared"),
        [
            ("UserProfile", "username: string;", True),
            ("UserProfile", "username?: string;", False),
            ("UserDirectoryProfile", "username: string;", False),
        ],
    )
    def test_shares_only_identical_user_profile_fields(
        self, tmp_path: Path, session_name: str, session_field: str, shared: bool
    ) -> None:
        """Share matching fields and retain each profile's distinct field.

        Given: Directory and session declarations with distinct trailing fields.
        When: Postprocessing compares their common fields.
        Then: A shared type replaces identical fields only for the two different profiles.
        """
        path = tmp_path / "api.generated.ts"
        source = (
            "export type Components = {\n"
            "    schemas: {\n"
            "        UserDirectoryProfile: {\n"
            "            username: string;\n"
            "            has_active_delegate_registration: boolean;\n"
            "        };\n"
            f"        {session_name}: {{\n"
            f"            {session_field}\n"
            "            delegate_public_id?: string;\n"
            "        };\n"
            "    };\n"
            "};\n"
        )
        path.write_text(source)

        postprocess_openapi_typescript_file(path)

        result = path.read_text()
        if shared:
            assert result.count("username: string;") == 1
            assert "UserDirectoryProfile: UserProfileFields & {\n" in result
            assert "UserProfile: UserProfileFields & {\n" in result
            assert "has_active_delegate_registration: boolean;" in result
            assert "delegate_public_id?: string;" in result
        else:
            assert result == source

    def test_renames_root_exports_and_references(self, tmp_path: Path) -> None:
        """Renames paths/components/operations to PascalCase exports."""
        file_path = tmp_path / "api.generated.ts"
        file_path.write_text(
            "\n".join(
                [
                    "export interface paths {",
                    "  '/api/test': { post: operations['op']; }",
                    "}",
                    "export interface components {",
                    "  schemas: { X: string }",
                    "}",
                    "export interface operations {",
                    "  op: { responses: { 200: components['schemas']['X'] } }",
                    "}",
                    "",
                ]
            ),
            encoding="utf-8",
        )

        postprocess_openapi_typescript_file(file_path)
        updated = file_path.read_text(encoding="utf-8")
        assert "export interface Paths" in updated
        assert "export interface Components" in updated
        assert "export interface Operations" in updated
        assert "post: Operations['op']" in updated
        assert "components['schemas']" not in updated
        assert "Components['schemas']" in updated

    def test_noop_for_missing_file(self, tmp_path: Path) -> None:
        """Returns without error when the target file does not exist."""
        missing = tmp_path / "missing.ts"
        postprocess_openapi_typescript_file(missing)

    def test_idempotent_when_already_postprocessed(self, tmp_path: Path) -> None:
        """Does not modify content that already uses PascalCase exports."""
        file_path = tmp_path / "api.generated.ts"
        content = "\n".join(
            [
                "export type Paths = { '/api/test': { post: Operations['op'] } }",
                "export type Operations = { op: { responses: { 200: Components['schemas']['X'] } } }",
                "export type Components = { schemas: { X: string } }",
                "",
            ]
        )
        file_path.write_text(content, encoding="utf-8")

        postprocess_openapi_typescript_file(file_path)
        updated = file_path.read_text(encoding="utf-8")
        assert updated == content

    def test_handles_type_alias_exports(self, tmp_path: Path) -> None:
        """Supports openapi-typescript --export-type output."""
        file_path = tmp_path / "api.generated.ts"
        file_path.write_text(
            "\n".join(
                [
                    "export type paths = { '/api/test': { post: operations['op'] } }",
                    "export type operations = { op: { responses: { 200: components['schemas']['X'] } } }",
                    "export type components = { schemas: { X: string } }",
                ]
            ),
            encoding="utf-8",
        )

        postprocess_openapi_typescript_file(file_path)
        updated = file_path.read_text(encoding="utf-8")
        assert "export type Paths" in updated
        assert "export type Components" in updated
        assert "export type Operations" in updated
        assert "operations['op']" not in updated
        assert "Operations['op']" in updated

    def test_widens_optional_nullable_properties(self) -> None:
        """Adds undefined to optional nullable properties."""
        ts_source = "\n".join(
            [
                "export interface Components {",
                "  schemas: {",
                "    OrderBody: {",
                '      side?: "buy" | "sell" | null;',
                "      note?: string;",
                "      only?: null;",
                "      already?: string | null | undefined;",
                "    };",
                "    OrderResponse: {",
                "      topic?: string | null;",
                "    };",
                "  };",
                "}",
                "",
            ]
        )
        expected = "\n".join(
            [
                "export interface Components {",
                "  schemas: {",
                "    OrderBody: {",
                '      side?: "buy" | "sell" | null | undefined;',
                "      note?: string;",
                "      only?: null;",
                "      already?: string | null | undefined;",
                "    };",
                "    OrderResponse: {",
                "      topic?: string | null | undefined;",
                "    };",
                "  };",
                "}",
                "",
            ]
        )

        updated = _widen_optional_nullable_to_undefined(ts_source, frozenset())
        assert updated == expected
        assert _widen_optional_nullable_to_undefined(updated, frozenset()) == updated

    def test_widens_multiple_optional_nullable_segments_on_one_line(self) -> None:
        """Widen every qualifying segment without crossing semicolons."""
        source = "first?: string | null; second?: number | null; required: string | null;"

        assert _widen_optional_nullable_to_undefined(source, frozenset()) == (
            "first?: string | null | undefined;"
            " second?: number | null | undefined; required: string | null;"
        )

    def test_widening_skips_request_schema_blocks(self) -> None:
        """Leaves request-side schema blocks unchanged."""
        ts_source = "\n".join(
            [
                "export interface Components {",
                "  schemas: {",
                "    OrderBody: {",
                '      side?: "buy" | "sell" | null;',
                "    };",
                "    OrderResponse: {",
                "      topic?: string | null;",
                "    };",
                "  };",
                "}",
                "",
            ]
        )

        updated = _widen_optional_nullable_to_undefined(
            ts_source,
            frozenset({"OrderBody"}),
        )
        assert 'side?: "buy" | "sell" | null;' in updated
        assert 'side?: "buy" | "sell" | null | undefined;' not in updated
        assert "topic?: string | null | undefined;" in updated

    def test_postprocess_uses_openapi_spec_request_schema_exclusions(self, tmp_path: Path) -> None:
        """Uses the OpenAPI spec to avoid widening request schemas."""
        file_path = tmp_path / "api.generated.ts"
        spec_path = tmp_path / "openapi.json"
        spec_path.write_text(json.dumps(_order_openapi_fixture()), encoding="utf-8")
        file_path.write_text(
            "\n".join(
                [
                    "export interface paths {",
                    "  '/orders': {",
                    "    post: {",
                    "      requestBody: {",
                    "        content: {",
                    "          'application/json': components['schemas']['OrderRequest'];",
                    "        };",
                    "      };",
                    "      responses: {",
                    "        200: { content: { 'application/json': components['schemas']['OrderResponse'] } };",
                    "      };",
                    "    };",
                    "  };",
                    "}",
                    "export interface components {",
                    "  schemas: {",
                    "    OrderRequest: {",
                    "      payload?: components['schemas']['OrderBody'] | null;",
                    "    };",
                    "    OrderBody: {",
                    "      side?: components['schemas']['OrderSide'] | null;",
                    "    };",
                    "    OrderSide: 'buy' | 'sell';",
                    "    OrderResponse: {",
                    "      topic?: string | null;",
                    '      metadata?: components["schemas"]["JsonObject"] | null;',
                    "    };",
                    "  };",
                    "}",
                    "",
                ]
            ),
            encoding="utf-8",
        )

        postprocess_openapi_typescript_file(file_path, openapi_spec_path=spec_path)

        updated = file_path.read_text(encoding="utf-8")
        assert "export interface Paths" in updated
        assert "export interface Components" in updated
        assert "components[" not in updated
        assert "payload?: Components['schemas']['OrderBody'] | null;" in updated
        assert "payload?: Components['schemas']['OrderBody'] | null | undefined;" not in updated
        assert "side?: Components['schemas']['OrderSide'] | null;" in updated
        assert "side?: Components['schemas']['OrderSide'] | null | undefined;" not in updated
        assert "topic?: string | null | undefined;" in updated
        assert "metadata?: Record<string, unknown> | null | undefined;" in updated


class TestOpenapiRequestSchemaHelpers:
    """Tests for OpenAPI request schema postprocess helpers."""

    def test_collect_refs_recurses_through_dicts_and_lists(self) -> None:
        """Collects component refs from nested dictionaries and lists."""
        node: JsonObject = {
            "$ref": "#/components/schemas/Foo",
            "x": [
                {"$ref": "#/components/schemas/Bar"},
                {"$ref": "#/other/Baz"},
                {"$ref": 123},
                {"nested": [{"$ref": "#/components/schemas/Foo"}]},
            ],
        }
        refs: set[str] = set()

        _collect_refs(node, refs)

        assert refs == {"Foo", "Bar"}

    def test_request_schema_names_from_openapi_closes_transitive_refs(
        self,
        tmp_path: Path,
    ) -> None:
        """Returns request body schemas plus transitive payload refs."""
        spec_path = tmp_path / "openapi.json"
        spec_path.write_text(json.dumps(_order_openapi_fixture()), encoding="utf-8")

        result = _request_schema_names_from_openapi(spec_path)

        assert result == frozenset({"OrderRequest", "OrderBody", "OrderSide"})

    def test_request_schema_names_keeps_dangling_request_ref(self, tmp_path: Path) -> None:
        """Keeps request roots even when the schema is missing."""
        spec: JsonObject = {
            "components": {"schemas": {}},
            "paths": {
                "/orders": {
                    "post": {
                        "requestBody": {
                            "$ref": "#/components/schemas/MissingRequest",
                        },
                    },
                },
            },
        }
        spec_path = tmp_path / "openapi.json"
        spec_path.write_text(json.dumps(spec), encoding="utf-8")

        result = _request_schema_names_from_openapi(spec_path)

        assert result == frozenset({"MissingRequest"})

    def test_request_schema_names_ignores_already_seen_pending_schema(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Exercises the defensive already-seen pending guard."""

        class PendingSet(set[str]):
            """Re-adds the first popped schema name once."""

            def __init__(self, values: Iterable[str]) -> None:
                super().__init__(values)
                self._name_to_readd: str | None = None

            def pop(self) -> str:
                value = super().pop()
                self._name_to_readd = value
                return value

            def __ior__(self, values: Set[str]) -> Self:
                super().__ior__(values)
                if self._name_to_readd is not None:
                    self.add(self._name_to_readd)
                    self._name_to_readd = None
                return self

        def defensive_set_factory(values: Iterable[str] = ()) -> set[str]:
            if isinstance(values, builtins.set) and values == {"OrderRequest"}:
                return PendingSet(values)
            return builtins.set(values)

        spec: JsonObject = {
            "components": {
                "schemas": {
                    "OrderRequest": {
                        "type": "object",
                        "properties": {},
                    },
                },
            },
            "paths": {
                "/orders": {
                    "post": {
                        "requestBody": {
                            "$ref": "#/components/schemas/OrderRequest",
                        },
                    },
                },
            },
        }
        spec_path = tmp_path / "openapi.json"
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        monkeypatch.setattr(generate_types, "set", defensive_set_factory, raising=False)

        result = _request_schema_names_from_openapi(spec_path)

        assert result == frozenset({"OrderRequest"})


class TestRunOpenapiTypescriptPostprocess:
    """Tests for internal runner that targets the default generated file path."""

    def test_skips_when_flag_not_set(self, tmp_path: Path) -> None:
        """Does nothing when the CLI flag is not enabled."""
        args = generate_types.GenerateTypesArgs()
        args.postprocess_openapi_types = False
        generate_types._run_openapi_typescript_postprocess(args, tmp_path)

    def test_processes_default_target_when_flag_set(self, tmp_path: Path) -> None:
        """Processes the default api.generated.ts location under project root."""
        args = generate_types.GenerateTypesArgs()
        args.postprocess_openapi_types = True

        target = tmp_path / "frontend" / "src" / "types" / "api.generated.ts"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            "export type paths = { '/api/test': { post: operations['op'] } }\n",
            encoding="utf-8",
        )

        generate_types._run_openapi_typescript_postprocess(args, tmp_path)
        updated = target.read_text(encoding="utf-8")
        assert "export type Paths" in updated
        assert "Operations['op']" in updated


class TestStripEslintDisableFile:
    """Tests for strip_eslint_disable_file function."""

    def test_strips_header_when_present(self, tmp_path: Path) -> None:
        """Removes eslint-disable header from a file that starts with it."""
        target = tmp_path / "ws.generated.ts"
        target.write_text("/* eslint-disable */\nexport const x = 1;\n", encoding="utf-8")
        strip_eslint_disable_file(target, tmp_path)
        assert target.read_text(encoding="utf-8") == "export const x = 1;\n"

    def test_leaves_file_without_header(self, tmp_path: Path) -> None:
        """Leaves a file unchanged when no eslint-disable header is present."""
        target = tmp_path / "ws.generated.ts"
        original = "export const x = 1;\n"
        target.write_text(original, encoding="utf-8")
        strip_eslint_disable_file(target, tmp_path)
        assert target.read_text(encoding="utf-8") == original

    def test_skips_missing_file(self, tmp_path: Path) -> None:
        """Does nothing when the file does not exist."""
        strip_eslint_disable_file(tmp_path / "nonexistent.ts", tmp_path)

    def test_refuses_file_outside_allowed_root(self, tmp_path: Path) -> None:
        """The postprocessor cannot rewrite a generated file outside its root."""
        allowed_root = tmp_path / "root"
        allowed_root.mkdir()
        outside = tmp_path / "ws.generated.ts"
        outside.write_text("/* eslint-disable */\n", encoding="utf-8")
        with pytest.raises(ValueError, match="escapes trusted directory"):
            strip_eslint_disable_file(outside, allowed_root)
        assert outside.read_text(encoding="utf-8") == "/* eslint-disable */\n"


class TestRunStripEslintDisable:
    """Tests for internal runner that strips eslint-disable from the default generated file."""

    def test_skips_when_flag_not_set(self, tmp_path: Path) -> None:
        """Does nothing when the CLI flag is not enabled."""
        args = generate_types.GenerateTypesArgs()
        args.strip_eslint_disable = False
        generate_types._run_strip_eslint_disable(args, tmp_path)


class TestStripPrimitiveTitles:
    """Tests for strip_primitive_titles function."""

    def test_strips_title_from_bare_string(self) -> None:
        """Strips title from a property that is just a string."""
        schema: dict[str, Any] = {"title": "Instrument", "type": "string"}
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert "title" not in result
        assert result == {"type": "string"}

    def test_strips_title_from_bare_number(self) -> None:
        """Strips title from a property that is just a number."""
        schema: dict[str, Any] = {"title": "Open", "type": "number"}
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert "title" not in result
        assert result == {"type": "number"}

    def test_preserves_title_with_const(self) -> None:
        """Preserves title when const is present."""
        schema: dict[str, Any] = {"title": "Type", "type": "string", "const": "candle"}
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert result["title"] == "Type"

    def test_preserves_title_with_enum(self) -> None:
        """Preserves title when enum is present."""
        schema: dict[str, Any] = {"title": "Side", "type": "string", "enum": ["buy", "sell"]}
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert result["title"] == "Side"

    def test_preserves_title_on_object_type(self) -> None:
        """Does not strip title from object type definitions."""
        schema: dict[str, Any] = {
            "title": "CandleData",
            "type": "object",
            "properties": {"open": {"title": "Open", "type": "number"}},
        }
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert result["title"] == "CandleData"
        props = result["properties"]
        assert isinstance(props, dict)
        assert "title" not in props["open"]

    def test_recurses_into_lists(self) -> None:
        """Recurses into list items."""
        schema: list[Any] = [{"title": "X", "type": "string"}]
        result = strip_primitive_titles(schema)
        assert isinstance(result, list)
        assert "title" not in result[0]

    def test_passes_through_scalars(self) -> None:
        """Returns scalar values unchanged."""
        assert strip_primitive_titles("hello") == "hello"
        assert strip_primitive_titles(42) == 42
        assert strip_primitive_titles(None) is None

    def test_handles_non_string_type_value(self) -> None:
        """Handles type values that are not strings."""
        schema: dict[str, Any] = {"title": "Mixed", "type": {"nested": True}}
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert result["title"] == "Mixed"

    def test_strips_title_with_format(self) -> None:
        """Strips title from datetime properties since json2ts ignores format."""
        schema: dict[str, Any] = {
            "title": "Timestamp",
            "type": "string",
            "format": "date-time",
        }
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert "title" not in result
        assert result == {"type": "string", "format": "date-time"}

    def test_strips_title_with_min_max(self) -> None:
        """Strips title from properties with min/max constraints."""
        schema: dict[str, Any] = {
            "title": "Strength",
            "type": "number",
            "minimum": 0.0,
            "maximum": 1.0,
        }
        result = strip_primitive_titles(schema)
        assert isinstance(result, dict)
        assert "title" not in result


class TestToCamelCase:
    """Tests for to_camel_case function."""

    def test_converts_snake_case(self) -> None:
        """Converts snake_case to camelCase."""
        assert to_camel_case("hello_world") == "helloWorld"

    def test_handles_single_word(self) -> None:
        """Handles single word."""
        assert to_camel_case("hello") == "hello"

    def test_handles_multiple_underscores(self) -> None:
        """Handles multiple underscores."""
        assert to_camel_case("hello_world_foo_bar") == "helloWorldFooBar"


class TestSnakeToCamel:
    """Tests for snake_to_camel function."""

    def test_converts_snake_case(self) -> None:
        """Converts snake_case to camelCase."""
        assert snake_to_camel("order_id") == "orderId"

    def test_handles_single_word(self) -> None:
        """Handles single word."""
        assert snake_to_camel("id") == "id"


class TestCamelToLower:
    """Tests for camel_to_lower function."""

    def test_converts_to_lower_camel(self) -> None:
        """Converts CamelCase to lowerCamelCase."""
        assert camel_to_lower("OrderCreate") == "orderCreate"

    def test_handles_empty_string(self) -> None:
        """Handles empty string."""
        assert camel_to_lower("") == ""


class TestJsonTypeToSwift:
    """Tests for json_type_to_swift function."""

    def test_handles_ref(self) -> None:
        """Handles $ref."""
        prop = {"$ref": "#/definitions/SomeType"}
        result = json_type_to_swift(prop, {})
        assert result == "SomeType?"

    def test_ref_to_object_definition_keeps_name(self) -> None:
        """A $ref targeting an object definition keeps the generated name."""
        prop = {"$ref": "#/definitions/SomeType"}
        definitions = {"SomeType": {"type": "object", "properties": {}}}
        result = json_type_to_swift(prop, definitions)
        assert result == "SomeType?"

    def test_ref_to_anyof_union_resolves_to_anycodable(self) -> None:
        """A $ref targeting an anyOf union resolves to AnyCodable, not a dangling name.

        Union definitions are never emitted as named Swift types, so referring to
        them by name would break Codable conformance of the enclosing struct.
        """
        prop = {"$ref": "#/definitions/MarkerUnion"}
        definitions = {
            "MarkerUnion": {
                "anyOf": [
                    {"$ref": "#/definitions/A"},
                    {"$ref": "#/definitions/B"},
                ]
            }
        }
        result = json_type_to_swift(prop, definitions, optional=False)
        assert result == "AnyCodable"

    def test_ref_to_oneof_union_resolves_to_anycodable(self) -> None:
        """A $ref targeting a oneOf union also resolves to AnyCodable."""
        prop = {"$ref": "#/definitions/OneOfUnion"}
        definitions = {"OneOfUnion": {"oneOf": [{"type": "string"}, {"type": "integer"}]}}
        result = json_type_to_swift(prop, definitions)
        assert result == "AnyCodable?"

    def test_handles_anyof_single_non_null(self) -> None:
        """Handles anyOf with single non-null type."""
        prop = {"anyOf": [{"type": "string"}, {"type": "null"}]}
        result = json_type_to_swift(prop, {})
        assert result == "String?"

    def test_handles_anyof_multiple_types(self) -> None:
        """Handles anyOf with multiple types -> AnyCodable."""
        prop = {"anyOf": [{"type": "string"}, {"type": "integer"}]}
        result = json_type_to_swift(prop, {})
        assert result == "AnyCodable?"

    def test_handles_allof(self) -> None:
        """Handles allOf."""
        prop = {"allOf": [{"type": "string"}]}
        result = json_type_to_swift(prop, {})
        assert result == "String?"

    def test_handles_datetime(self) -> None:
        """Handles date-time format."""
        prop = {"type": "string", "format": "date-time"}
        result = json_type_to_swift(prop, {})
        assert result == "Date?"

    def test_handles_string(self) -> None:
        """Handles string type."""
        prop = {"type": "string"}
        result = json_type_to_swift(prop, {})
        assert result == "String?"

    def test_handles_integer(self) -> None:
        """Handles integer type."""
        prop = {"type": "integer"}
        result = json_type_to_swift(prop, {})
        assert result == "Int?"

    def test_handles_number(self) -> None:
        """Handles number type."""
        prop = {"type": "number"}
        result = json_type_to_swift(prop, {})
        assert result == "Double?"

    def test_handles_boolean(self) -> None:
        """Handles boolean type."""
        prop = {"type": "boolean"}
        result = json_type_to_swift(prop, {})
        assert result == "Bool?"

    def test_handles_array(self) -> None:
        """Handles array type."""
        prop = {"type": "array", "items": {"type": "string"}}
        result = json_type_to_swift(prop, {})
        assert result == "[String]?"

    def test_handles_object_with_additional_properties(self) -> None:
        """Handles object with additionalProperties."""
        prop = {"type": "object", "additionalProperties": {"type": "string"}}
        result = json_type_to_swift(prop, {})
        assert result == "[String: String]?"

    def test_handles_object_with_true_additional(self) -> None:
        """Handles object with additionalProperties=true."""
        prop = {"type": "object", "additionalProperties": True}
        result = json_type_to_swift(prop, {})
        assert result == "[String: AnyCodable]?"

    def test_handles_plain_object(self) -> None:
        """Handles plain object type."""
        prop = {"type": "object"}
        result = json_type_to_swift(prop, {})
        assert result == "[String: AnyCodable]?"

    def test_handles_unknown_type(self) -> None:
        """Handles unknown type."""
        prop = {"type": "unknown"}
        result = json_type_to_swift(prop, {})
        assert result == "AnyCodable?"

    def test_non_optional(self) -> None:
        """Handles required fields."""
        prop = {"type": "string"}
        result = json_type_to_swift(prop, {}, optional=False)
        assert result == "String"


class TestGenerateSwiftStruct:
    """Tests for generate_swift_struct function."""

    def test_generates_struct(self) -> None:
        """Generates Swift struct."""
        schema = {
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
            },
            "required": ["id"],
        }
        lines = generate_swift_struct("User", schema, {})
        result = "\n".join(lines)
        assert "struct User: Codable, Sendable" in result
        assert "let id: Int" in result
        assert "let name: String?" in result
        assert "    init(" not in result

    def test_generates_coding_keys(self) -> None:
        """Generates CodingKeys for snake_case fields."""
        schema = {
            "properties": {
                "user_id": {"type": "integer"},
            },
            "required": ["user_id"],
        }
        lines = generate_swift_struct("User", schema, {})
        result = "\n".join(lines)
        assert "CodingKeys" in result
        assert 'case userId = "user_id"' in result

    def test_omits_description_comments(self) -> None:
        """Description metadata is not emitted as Swift doc comments."""
        schema = {
            "properties": {
                "id": {"type": "integer", "description": "The user ID"},
            },
        }
        lines = generate_swift_struct("User", schema, {})
        result = "\n".join(lines)
        assert "///" not in result
        assert "let id: Int?" in result

    def test_required_nullable_field_has_no_default(self) -> None:
        """Required nullable fields stay explicit in the synthesized initializer."""
        schema = {
            "properties": {
                "name": {
                    "anyOf": [
                        {"type": "string"},
                        {"type": "null"},
                    ],
                },
            },
            "required": ["name"],
        }
        result = "\n".join(generate_swift_struct("User", schema, {}))
        assert "let name: String?" in result
        assert "name: String? = nil" not in result

    def test_empty_struct_omits_initializer(self) -> None:
        """Empty schemas rely on Swift's synthesized initializer."""
        result = "\n".join(generate_swift_struct("Empty", {}, {}))
        assert result == "struct Empty: Codable, Sendable {\n}"

    def test_no_coding_keys_when_camelcase_matches(self) -> None:
        """No CodingKeys when property names match camelCase."""
        schema = {
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
            },
            "required": ["id", "name"],
        }
        lines = generate_swift_struct("User", schema, {})
        result = "\n".join(lines)
        assert "CodingKeys" not in result

    def test_coding_keys_with_mixed_names(self) -> None:
        """CodingKeys with both snake_case and camelCase names."""
        schema = {
            "properties": {
                "id": {"type": "integer"},
                "user_name": {"type": "string"},
            },
            "required": ["id", "user_name"],
        }
        lines = generate_swift_struct("User", schema, {})
        result = "\n".join(lines)
        assert "CodingKeys" in result
        assert "case id" in result
        assert 'case userName = "user_name"' in result

    def test_flattens_allof_with_shared_fields_last(self) -> None:
        """AllOf refs become flat stored properties after the payload fields.

        Given: a payload allOf a shared component and its own properties,
        When: the Swift struct is generated,
        Then: both sets of fields are stored and the shared fields come last.
        """
        schema = {
            "allOf": [
                {"$ref": "#/definitions/PositionDisplayFields"},
                {
                    "type": "object",
                    "properties": {"quantity": {"type": "number"}},
                    "required": ["quantity"],
                },
                "skip-me",
            ]
        }
        definitions = {
            "PositionDisplayFields": {
                "type": "object",
                "properties": {"is_dust": {"type": "boolean"}},
            },
            "Missing": {"$ref": "#/definitions/Absent"},
        }
        result = "\n".join(generate_swift_struct("PositionData", schema, definitions))
        assert result.index("let quantity: Double") < result.index("let isDust: Bool?")
        unresolved = {"allOf": [{"$ref": "#/definitions/Absent"}]}
        assert "\n".join(generate_swift_struct("EmptyRef", unresolved, {})) == (
            "struct EmptyRef: Codable, Sendable {\n}"
        )

    def test_collects_structs_and_enums_from_allof(self, tmp_path: Path) -> None:
        """AllOf payloads still emit their struct and inline enums.

        Given: an API schema whose payload is an allOf composition,
        When: Swift types are generated,
        Then: the struct and its inline enum exist.
        """
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "PositionDisplayFields": {
                            "type": "object",
                            "properties": {"is_dust": {"type": "boolean"}},
                        },
                        "PositionData": {
                            "allOf": [
                                {"$ref": "#/definitions/PositionDisplayFields"},
                                {
                                    "type": "object",
                                    "properties": {
                                        "exchange": {
                                            "type": "string",
                                            "enum": ["kraken"],
                                        }
                                    },
                                    "required": ["exchange"],
                                },
                            ]
                        },
                    }
                }
            )
        )
        output = tmp_path / "APITypes.swift"
        generate_swift_types(tmp_path, schema_path, output, include_any_codable=False)
        content = output.read_text()
        assert "struct PositionData: Codable, Sendable" in content
        assert "struct PositionDisplayFields: Codable, Sendable" in content
        assert "enum PositionDataExchange" in content
        assert generate_types._is_swift_struct_schema({"type": "string"}) is False


class TestGenerateSwiftEnum:
    """Tests for generate_swift_enum function."""

    def test_generates_enum(self) -> None:
        """Generates Swift enum."""
        lines = generate_swift_enum("Status", ["active", "inactive"])
        result = "\n".join(lines)
        assert "enum Status: String, Codable, Sendable" in result
        assert "case active" in result
        assert "case inactive" in result

    def test_handles_snake_case_values(self) -> None:
        """Handles snake_case enum values."""
        lines = generate_swift_enum("Status", ["in_progress"])
        result = "\n".join(lines)
        assert 'case inProgress = "in_progress"' in result

    def test_renames_swift_keywords(self) -> None:
        """Renames Swift keywords to safe identifiers with raw values."""
        lines = generate_swift_enum("Type", ["class", "default"])
        result = "\n".join(lines)
        assert 'case classValue = "class"' in result
        assert 'case defaultValue = "default"' in result

    def test_handles_scope_colon_values(self) -> None:
        """Colon-scoped values map to camelCase identifiers keeping raw values.

        Guards the regression where ``read:market_data`` was emitted as the
        invalid identifier ``read:marketData`` because only ``_`` was treated as
        a word separator.
        """
        lines = generate_swift_enum(
            "Permission",
            ["read:market_data", "read:signals", "impersonate:operator"],
        )
        result = "\n".join(lines)
        assert 'case readMarketData = "read:market_data"' in result
        assert 'case readSignals = "read:signals"' in result
        assert 'case impersonateOperator = "impersonate:operator"' in result
        assert "case read:" not in result

    def test_handles_hyphenated_contract_values(self) -> None:
        """Hyphenated contract literals map to valid lowerCamelCase Swift cases.

        Given: Hyphenated uppercase and kebab-case enum string literals.
        When: generate_swift_enum renders the Swift enum declaration.
        Then: Each case uses a valid lowerCamelCase identifier preserving the wire raw value.
        """
        lines = generate_swift_enum(
            "KeeperContract",
            ["BTC-USD-PERP", "ETH-USD-PERP", "reduce-only"],
        )
        result = "\n".join(lines)
        assert 'case btcUsdPerp = "BTC-USD-PERP"' in result
        assert 'case ethUsdPerp = "ETH-USD-PERP"' in result
        assert 'case reduceOnly = "reduce-only"' in result
        assert "case BTC-" not in result


class TestGetAnyCodableHelper:
    """Tests for get_any_codable_helper function."""

    def test_returns_helper_code(self) -> None:
        """Returns AnyCodable helper code."""
        lines = get_any_codable_helper()
        result = "\n".join(lines)
        assert "struct AnyCodable" in result
        assert "Codable, @unchecked Sendable" in result


class TestGenerateSwiftTypes:
    """Tests for generate_swift_types function."""

    def test_generates_swift_file(self, tmp_path: Path) -> None:
        """Generate typed Swift records and preserve the keeper contract wire literal.

        Given: Enum, literal contract, plain text, and record definitions.
        When: The Swift generator builds their API types.
        Then: The hard-coded contract produces a Swift case and the plain text has no enum.
        """
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "Status": {"type": "string", "enum": ["active"]},
                        "KeeperContract": {"type": "string", "const": "BTC-USD-PERP"},
                        "KeeperReceiptKey": {"type": "string"},
                        "User": {
                            "type": "object",
                            "properties": {"id": {"type": "integer"}},
                        },
                    }
                }
            )
        )
        output_path = tmp_path / "Types.swift"

        generate_swift_types(tmp_path, schema_path, output_path)

        content = output_path.read_text()
        assert "enum Status" in content
        assert "struct User" in content
        assert 'case btcUsdPerp = "BTC-USD-PERP"' in content
        assert "enum KeeperReceiptKey" not in content

    def test_generates_nested_enum(self, tmp_path: Path) -> None:
        """Generates enum from object property."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "Order": {
                            "type": "object",
                            "properties": {
                                "status": {"type": "string", "enum": ["pending", "done"]}
                            },
                        },
                    }
                }
            )
        )
        output_path = tmp_path / "Types.swift"

        generate_swift_types(tmp_path, schema_path, output_path)

        content = output_path.read_text()
        assert "enum OrderStatus" in content

    def test_skips_duplicate_nested_enum(self, tmp_path: Path) -> None:
        """Skips duplicate nested enum generation."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "OrderStatus": {"type": "string", "enum": ["pending", "done"]},
                        "Order": {
                            "type": "object",
                            "properties": {
                                "status": {"type": "string", "enum": ["pending", "done"]}
                            },
                        },
                    }
                }
            )
        )
        output_path = tmp_path / "Types.swift"

        generate_swift_types(tmp_path, schema_path, output_path)

        content = output_path.read_text()
        assert content.count("enum OrderStatus") == 1

    def test_returns_generated_enum_names(self, tmp_path: Path) -> None:
        """Returns set of enum names that were generated."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "Status": {"type": "string", "enum": ["active"]},
                        "User": {
                            "type": "object",
                            "properties": {"id": {"type": "integer"}},
                        },
                    }
                }
            )
        )
        output_path = tmp_path / "Types.swift"

        result = generate_swift_types(tmp_path, schema_path, output_path)

        assert result == ({"Status"}, {"User"})

    def test_generated_swift_file_omits_doc_comments(self, tmp_path: Path) -> None:
        """Generated Swift files stay free of property doc comments."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "User": {
                            "type": "object",
                            "properties": {
                                "id": {"type": "integer", "description": "The user ID"},
                            },
                        },
                    }
                }
            ),
            encoding="utf-8",
        )
        output_path = tmp_path / "Types.swift"

        generate_swift_types(tmp_path, schema_path, output_path)

        content = output_path.read_text(encoding="utf-8")
        assert "///" not in content

    def test_writes_swift_output_as_utf8(self, tmp_path: Path) -> None:
        """Swift output is always written with UTF-8 encoding."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "Status": {"type": "string", "enum": ["zazolc_gesla", "zażółć_gęślą"]},
                    }
                }
            ),
            encoding="utf-8",
        )
        output_path = tmp_path / "Types.swift"

        generate_swift_types(tmp_path, schema_path, output_path)

        content = output_path.read_text(encoding="utf-8")
        assert '"zażółć_gęślą"' in content
        assert "zażółć_gęślą".encode() in output_path.read_bytes()

    def test_exclude_enums_skips_duplicates(self, tmp_path: Path) -> None:
        """Excludes enums already emitted in another file."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "UserRole": {"type": "string", "enum": ["viewer", "admin"]},
                        "Profile": {
                            "type": "object",
                            "properties": {"role": {"$ref": "#/definitions/UserRole"}},
                        },
                    }
                }
            )
        )
        output_path = tmp_path / "Types.swift"

        result = generate_swift_types(
            tmp_path, schema_path, output_path, exclude_enums={"UserRole"}
        )

        content = output_path.read_text()
        assert "enum UserRole" not in content
        assert "struct Profile" in content
        assert result == (set(), {"Profile"})

    def test_exclude_structs_skips_duplicates(self, tmp_path: Path) -> None:
        """Excludes structs already emitted in another file."""
        schema_path = tmp_path / "schema.json"
        schema_path.write_text(
            json.dumps(
                {
                    "definitions": {
                        "OrderData": {
                            "type": "object",
                            "properties": {"instrument": {"type": "string"}},
                        },
                        "UserProfile": {
                            "type": "object",
                            "properties": {"username": {"type": "string"}},
                        },
                    }
                }
            )
        )
        output_path = tmp_path / "Types.swift"

        result = generate_swift_types(
            tmp_path, schema_path, output_path, exclude_structs={"OrderData"}
        )

        content = output_path.read_text()
        assert "struct OrderData" not in content
        assert "struct UserProfile" in content
        assert result == (set(), {"UserProfile"})


class TestGenerateIosTypes:
    """Tests for generate_ios_types function."""

    def test_generates_ios_files(self, tmp_path: Path) -> None:
        """Generates iOS type files."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(json.dumps({"definitions": {}}))
        (build_dir / "openapi-schemas.json").write_text(json.dumps({"definitions": {}}))

        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        assert (ios_dir / "WSMessages.swift").exists()
        assert (ios_dir / "APITypes.swift").exists()

    def test_skips_missing_schema_files(self, tmp_path: Path) -> None:
        """Skips if schema files do not exist."""
        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        assert not (ios_dir / "WSMessages.swift").exists()
        assert not (ios_dir / "APITypes.swift").exists()

    def test_generates_only_ws_when_api_missing(self, tmp_path: Path) -> None:
        """Generates only WS types when API schema missing."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(json.dumps({"definitions": {}}))

        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        assert (ios_dir / "WSMessages.swift").exists()
        assert not (ios_dir / "APITypes.swift").exists()

    def test_deduplicates_shared_enums_across_files(self, tmp_path: Path) -> None:
        """Shared enums between WS and API schemas appear only in APITypes."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "UserRole": {"type": "string", "enum": ["viewer", "admin"]},
                    }
                }
            )
        )
        (build_dir / "openapi-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "UserRole": {"type": "string", "enum": ["viewer", "admin"]},
                        "UserProfile": {
                            "type": "object",
                            "properties": {
                                "role": {"$ref": "#/definitions/UserRole"},
                            },
                        },
                    }
                }
            )
        )
        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        ws_content = (ios_dir / "WSMessages.swift").read_text()
        api_content = (ios_dir / "APITypes.swift").read_text()
        assert "struct UserRole: RawRepresentable" in api_content
        assert "struct UserRole" not in ws_content
        assert "struct UserProfile" in api_content

    def test_generates_open_user_role_struct(self) -> None:
        """UserRole emits an open value type preserving unknown backend roles.

        Given: Role values including snake_case and a Swift reserved keyword.
        When: generate_swift_enum generates UserRole.
        Then: It emits a RawRepresentable Codable struct with allCases and isKnown.
        """
        rendered = "\n".join(generate_swift_enum("UserRole", ["ai_delegate", "operator", "viewer"]))

        assert (
            "struct UserRole: RawRepresentable, Hashable, Codable, CaseIterable, Sendable {"
            in rendered
        )
        assert 'static let aiDelegate = UserRole(rawValue: "ai_delegate")' in rendered
        assert 'static let operatorRole = UserRole(rawValue: "operator")' in rendered
        assert 'static let viewer = UserRole(rawValue: "viewer")' in rendered
        assert "static let allCases: [UserRole] = [" in rendered
        assert "var isKnown: Bool {" in rendered
        assert "Self.allCases.contains(self)" in rendered
        assert "rawValue = try container.decode(String.self)" in rendered
        assert "enum UserRole" not in rendered

    def test_deduplicates_shared_structs_across_files(self, tmp_path: Path) -> None:
        """Shared structs between WS and API schemas appear only in APITypes."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "OrderData": {
                            "type": "object",
                            "properties": {"instrument": {"type": "string"}},
                        },
                    }
                }
            )
        )
        (build_dir / "openapi-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "OrderData": {
                            "type": "object",
                            "properties": {"instrument": {"type": "string"}},
                        },
                        "SystemStatus": {
                            "type": "object",
                            "properties": {"status": {"type": "string"}},
                        },
                    }
                }
            )
        )
        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        ws_content = (ios_dir / "WSMessages.swift").read_text()
        api_content = (ios_dir / "APITypes.swift").read_text()
        assert "struct OrderData" in api_content
        assert "struct OrderData" not in ws_content
        assert "struct SystemStatus" in api_content

    def test_permission_type_owned_by_permissions_file_only(self, tmp_path: Path) -> None:
        """Permission stays in Permissions.swift only, never in APITypes/WSMessages.

        The OpenAPI schema exposes ``Permission`` as a top-level enum whose
        colon-scoped values are invalid Swift identifiers; ``Permissions.swift``
        is its authoritative source, so re-emitting it here would both duplicate
        the declaration and break the build.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        permission_schema = {
            "definitions": {
                "Permission": {
                    "type": "string",
                    "enum": ["read:market_data", "read:signals"],
                },
            }
        }
        (build_dir / "openapi-schemas.json").write_text(json.dumps(permission_schema))
        (build_dir / "ws-schemas.json").write_text(json.dumps(permission_schema))
        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        api_content = (ios_dir / "APITypes.swift").read_text()
        ws_content = (ios_dir / "WSMessages.swift").read_text()
        permissions_content = (ios_dir / "Permissions.swift").read_text()
        assert "enum Permission" not in api_content
        assert "struct Permission" not in api_content
        assert "read:market_data" not in api_content
        assert "enum Permission" not in ws_content
        assert "struct Permission" not in ws_content
        assert "struct Permission" in permissions_content


class TestGenerateIosPermissions:
    """Tests for generate_ios_permissions function."""

    def test_generates_permissions_file(self, tmp_path: Path, capsys: Any) -> None:
        """Generates Permissions.swift from backend source of truth.

        Given: A project root directory,
        When: generate_ios_permissions is called,
        Then: Permissions.swift is created with the Permission value type and dictionaries.
        """
        generate_ios_permissions(tmp_path)

        output = tmp_path / "ios" / "Snapper" / "Models" / "Generated" / "Permissions.swift"
        assert output.exists()
        content = output.read_text()
        assert "struct Permission:" in content
        assert "enum ResourceRequirement: Sendable" in content
        assert "rolePermissions" in content
        assert "resourceRequirements" in content
        assert "resourceAccess" not in content
        assert "[String: [UserRole]]" not in content
        assert "read:market_data" in content
        assert "manage:users" in content
        captured = capsys.readouterr()
        assert "Generated" in captured.out
        assert f"{len(list(Permission))} permissions" in captured.out
        assert f"{len(list(UserRole))} roles" in captured.out
        assert f"{len(RESOURCE_PERMISSIONS)} resources" in captured.out

    def test_includes_all_roles(self, tmp_path: Path) -> None:
        """Generated file includes every service and human role.

        Given: Backend ROLE_PERMISSIONS,
        When: generate_ios_permissions is called,
        Then: all six role case names appear in rolePermissions.
        """
        generate_ios_permissions(tmp_path)

        output = tmp_path / "ios" / "Snapper" / "Models" / "Generated" / "Permissions.swift"
        content = output.read_text()
        assert ".aiResearcher:" in content
        assert ".aiReviewer:" in content
        assert ".aiDelegate:" in content
        assert ".viewer:" in content
        assert ".operatorRole:" in content
        assert ".admin:" in content

    def test_resource_requirements_cover_backend_permission_alternatives(
        self, tmp_path: Path
    ) -> None:
        """Every backend resource emits its authenticated or any-permission requirement.

        Given: Backend RESOURCE_PERMISSIONS with empty, singleton, and composite sets,
        When: generate_ios_permissions is called,
        Then: Every resource is emitted without materializing role arrays.
        """
        generate_ios_permissions(tmp_path)

        output = tmp_path / "ios" / "Snapper" / "Models" / "Generated" / "Permissions.swift"
        content = output.read_text()
        for resource, requirements in RESOURCE_PERMISSIONS.items():
            if not requirements:
                expected = f'    "{resource}": .authenticated,'
            else:
                cases = ", ".join(
                    f".{generate_types._perm_name_to_swift_case(permission.name)}"
                    for permission in sorted(requirements, key=lambda item: item.value)
                )
                expected = f'    "{resource}": .anyPermission([{cases}]),'
            assert expected in content
        assert '"overview": .authenticated' in content
        assert '"market": .anyPermission([.readMarketData])' in content
        assert '"ai-reviews": .anyPermission([.readAiReviews, .submitAiReviewDecision])' in content
        assert "resourceAccess" not in content
        assert "[String: [UserRole]]" not in content

    def test_user_role_not_redeclared(self, tmp_path: Path) -> None:
        """UserRole enum is not redeclared since WSMessages.swift already defines it.

        Given: The generated Permissions.swift,
        When: content is inspected,
        Then: no UserRole enum declaration appears.
        """
        generate_ios_permissions(tmp_path)

        output = tmp_path / "ios" / "Snapper" / "Models" / "Generated" / "Permissions.swift"
        content = output.read_text()
        assert "enum UserRole" not in content

    def test_permission_constants_use_camel_case(self, tmp_path: Path) -> None:
        """Permission constants are camelCase, not UPPER_SNAKE_CASE.

        Given: Backend permission values,
        When: the Swift file is generated,
        Then: constants like readMarketData and manageUsers appear.
        """
        generate_ios_permissions(tmp_path)

        output = tmp_path / "ios" / "Snapper" / "Models" / "Generated" / "Permissions.swift"
        content = output.read_text()
        assert 'static let readMarketData = Permission(rawValue: "read:market_data")' in content
        assert 'static let manageUsers = Permission(rawValue: "manage:users")' in content
        assert "READ_MARKET_DATA" not in content

    def test_permission_contract_preserves_unknown_raw_values(self, tmp_path: Path) -> None:
        """Generated permissions decode future strings while enumerating known values.

        Given: The backend's current permission source of truth,
        When: Permissions.swift is generated,
        Then: Permission stores and round-trips any string while allCases contains
        exactly the statically known permissions.
        """
        generate_ios_permissions(tmp_path)

        output = tmp_path / "ios" / "Snapper" / "Models" / "Generated" / "Permissions.swift"
        content = output.read_text()
        assert (
            "struct Permission: RawRepresentable, Hashable, Codable, CaseIterable, Sendable {"
            in content
        )
        assert "    let rawValue: String" in content
        expected_raw_initializer = "\n".join(
            ["    init(rawValue: String) {", "        self.rawValue = rawValue", "    }"]
        )
        assert expected_raw_initializer in content
        assert (
            "    init(from decoder: Decoder) throws {\n"
            "        let container = try decoder.singleValueContainer()\n"
            "        rawValue = try container.decode(String.self)\n"
            "    }"
        ) in content
        assert (
            "    func encode(to encoder: Encoder) throws {\n"
            "        var container = encoder.singleValueContainer()\n"
            "        try container.encode(rawValue)\n"
            "    }"
        ) in content
        expected_all_cases = "\n".join(
            [
                "    static let allCases: [Permission] = [",
                *[
                    f"        .{generate_types._perm_name_to_swift_case(permission.name)},"
                    for permission in Permission
                ],
                "    ]",
            ]
        )
        assert expected_all_cases in content
        assert "enum Permission:" not in content

    def test_ios_types_generates_permissions(self, tmp_path: Path) -> None:
        """generate_ios_types also produces the Permissions.swift file.

        Given: build schemas are present,
        When: generate_ios_types is called,
        Then: Permissions.swift is present alongside other generated files.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(json.dumps({"definitions": {}}))
        (build_dir / "openapi-schemas.json").write_text(json.dumps({"definitions": {}}))
        ios_dir = tmp_path / "ios" / "Snapper" / "Models" / "Generated"
        ios_dir.mkdir(parents=True)

        generate_ios_types(tmp_path)

        assert (ios_dir / "Permissions.swift").exists()


class TestJsonTypeToZod:
    """Tests for json_type_to_zod function."""

    def test_handles_ref(self) -> None:
        """Handles $ref."""
        prop = {"$ref": "#/definitions/SomeType"}
        result = json_type_to_zod(prop, True, {})
        assert result == "SomeTypeSchema"

    def test_handles_anyof_nullable(self) -> None:
        """Handles anyOf with null."""
        prop = {"anyOf": [{"type": "string"}, {"type": "null"}]}
        result = json_type_to_zod(prop, True, {})
        assert ".nullable()" in result

    def test_handles_anyof_union(self) -> None:
        """Handles anyOf union."""
        prop = {"anyOf": [{"type": "string"}, {"type": "integer"}]}
        result = json_type_to_zod(prop, True, {})
        assert "z.union" in result

    def test_handles_anyof_nullable_union(self) -> None:
        """Handles anyOf union with null."""
        prop = {"anyOf": [{"type": "string"}, {"type": "integer"}, {"type": "null"}]}
        result = json_type_to_zod(prop, True, {})
        assert "z.union" in result
        assert ".nullable()" in result

    def test_handles_allof(self) -> None:
        """Handles allOf."""
        prop = {"allOf": [{"type": "string"}]}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.string()"

    def test_handles_const(self) -> None:
        """Handles const."""
        prop = {"type": "string", "const": "event"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.literal('event')"

    def test_handles_datetime(self) -> None:
        """Handles date-time format."""
        prop = {"type": "string", "format": "date-time"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.iso.datetime()"

    def test_handles_uuid(self) -> None:
        """Handles uuid format."""
        prop = {"type": "string", "format": "uuid"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.string().uuid()"

    def test_handles_email(self) -> None:
        """Handles email format."""
        prop = {"type": "string", "format": "email"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.string().email()"

    def test_handles_enum(self) -> None:
        """Handles enum."""
        prop = {"type": "string", "enum": ["a", "b"]}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.enum(['a', 'b'])"

    def test_handles_string_with_length(self) -> None:
        """Validate string minLength and maxLength in Unicode code points.

        Given: A JSON Schema string property with both ``minLength`` and
            ``maxLength``.
        When: ``json_type_to_zod`` renders the schema expression.
        Then: It emits ``hasAtLeastUnicodeCodePoints`` and
            ``hasAtMostUnicodeCodePoints`` refinements instead of ``.min()``
            or ``.max()``.
        """
        prop = {"type": "string", "minLength": 1, "maxLength": 10}
        result = json_type_to_zod(prop, True, {})
        assert ".refine(hasAtLeastUnicodeCodePoints(1))" in result
        assert ".refine(hasAtMostUnicodeCodePoints(10))" in result
        assert ".min(" not in result
        assert ".max(" not in result

    def test_handles_string_with_only_min(self) -> None:
        """Validate string minLength in Unicode code points when maxLength is absent.

        Given: A JSON Schema string property with only ``minLength``.
        When: ``json_type_to_zod`` renders the schema expression.
        Then: It emits only ``hasAtLeastUnicodeCodePoints`` and omits
            ``hasAtMostUnicodeCodePoints`` and ``.min()``.
        """
        prop = {"type": "string", "minLength": 1}
        result = json_type_to_zod(prop, True, {})
        assert ".refine(hasAtLeastUnicodeCodePoints(1))" in result
        assert "hasAtMostUnicodeCodePoints" not in result
        assert ".min(" not in result
        assert ".max(" not in result

    def test_handles_string_with_only_max(self) -> None:
        """Validate string maxLength in Unicode code points when minLength is absent.

        Given: A JSON Schema string property with only ``maxLength``.
        When: ``json_type_to_zod`` renders the schema expression.
        Then: It emits only ``hasAtMostUnicodeCodePoints`` and omits
            ``hasAtLeastUnicodeCodePoints`` and ``.max()``.
        """
        prop = {"type": "string", "maxLength": 10}
        result = json_type_to_zod(prop, True, {})
        assert ".refine(hasAtMostUnicodeCodePoints(10))" in result
        assert "hasAtLeastUnicodeCodePoints" not in result
        assert ".min(" not in result
        assert ".max(" not in result

    def test_imports_only_referenced_unicode_length_helpers(self) -> None:
        """Import ``./unicodeLength`` helpers only when emitted schemas reference them.

        Given: Rendered Zod module lines with no bounds, only minimum, only
            maximum, and both bounds.
        When: ``_with_unicode_length_import`` post-processes each line list.
        Then: Unused modules stay untouched and used modules import only the
            helpers actually referenced right after the Zod import line.
        """
        zod_import = "import { z } from 'zod/v4'"
        plain = [zod_import, "", "export const A = z.string()"]
        assert _with_unicode_length_import(plain, zod_import) == plain

        min_only = [
            zod_import,
            "",
            "export const B = z.string().refine(hasAtLeastUnicodeCodePoints(1))",
        ]
        assert _with_unicode_length_import(min_only, zod_import)[1] == (
            "import { hasAtLeastUnicodeCodePoints } from './unicodeLength'"
        )

        max_only = [
            zod_import,
            "",
            "export const C = z.string().refine(hasAtMostUnicodeCodePoints(10))",
        ]
        assert _with_unicode_length_import(max_only, zod_import)[1] == (
            "import { hasAtMostUnicodeCodePoints } from './unicodeLength'"
        )

        both = [
            zod_import,
            "",
            (
                "export const D = z.string().refine(hasAtLeastUnicodeCodePoints(1))"
                ".refine(hasAtMostUnicodeCodePoints(10))"
            ),
        ]
        assert _with_unicode_length_import(both, zod_import)[1] == (
            "import { hasAtLeastUnicodeCodePoints, hasAtMostUnicodeCodePoints } "
            "from './unicodeLength'"
        )

    def test_handles_integer(self) -> None:
        """Handles integer type."""
        prop = {"type": "integer"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.number().int()"

    def test_handles_number(self) -> None:
        """Handles number type."""
        prop = {"type": "number"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.number()"

    def test_handles_boolean(self) -> None:
        """Handles boolean type."""
        prop = {"type": "boolean"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.boolean()"

    def test_handles_null(self) -> None:
        """Handles null type."""
        prop = {"type": "null"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.null()"

    def test_handles_array(self) -> None:
        """Handles array type."""
        prop = {"type": "array", "items": {"type": "string"}}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.array(z.string())"

    def test_handles_array_with_prefix_items(self) -> None:
        """Handles JSON Schema ``prefixItems`` as a fixed-length tuple."""
        prop = {
            "type": "array",
            "prefixItems": [{"type": "string"}, {"type": "integer"}],
        }
        result = json_type_to_zod(prop, True, {})
        assert result == "z.tuple([z.string(), z.number().int()])"

    def test_handles_object_with_properties(self) -> None:
        """Handles object with properties."""
        prop = {"type": "object", "properties": {"id": {"type": "integer"}}}
        result = json_type_to_zod(prop, True, {})
        assert "z.object" in result

    def test_handles_record_with_unknown(self) -> None:
        """Handles object with additionalProperties=true."""
        prop = {"type": "object", "additionalProperties": True}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.record(z.string(), z.unknown())"

    def test_handles_record_with_type(self) -> None:
        """Handles object with additionalProperties type."""
        prop = {"type": "object", "additionalProperties": {"type": "string"}}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.record(z.string(), z.string())"

    def test_handles_plain_object(self) -> None:
        """Handles plain object type."""
        prop = {"type": "object"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.record(z.string(), z.unknown())"

    def test_handles_unknown_type(self) -> None:
        """Handles unknown type."""
        prop: dict[str, Any] = {}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.unknown()"

    def test_handles_anyof_single_non_null_only(self) -> None:
        """Handles anyOf with single non-null without null present."""
        prop = {"anyOf": [{"type": "string"}]}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.string()"

    def test_recursive_json_object_ref_returns_record(self) -> None:
        """Recursive $ref to JsonObject emits z.record(z.string(), z.any())."""
        prop = {"$ref": "#/$defs/JsonObject"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.record(z.string(), z.any())"

    def test_recursive_json_value_ref_returns_unknown(self) -> None:
        """Recursive $ref to JsonValue emits z.unknown()."""
        prop = {"$ref": "#/$defs/JsonValue"}
        result = json_type_to_zod(prop, True, {})
        assert result == "z.unknown()"


class TestGenerateZodObjectSchema:
    """Tests for generate_zod_object_schema function."""

    def test_generates_object_schema(self) -> None:
        """Generates Zod object schema."""
        schema = {
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
            },
            "required": ["id"],
        }
        result = generate_zod_object_schema(schema, {})
        assert "id: z.number().int()," in result
        assert "name: z.string().optional()," in result
        assert ".strict()" in result

    def test_handles_default_as_required(self) -> None:
        """Treats fields with default as required."""
        schema = {
            "properties": {
                "count": {"type": "integer", "default": 0},
            },
        }
        result = generate_zod_object_schema(schema, {})
        assert ".optional()" not in result or "count: z.number().int()," in result


def _object_schema(
    leading: list[str],
    shared: list[str],
    *,
    const: str = "",
    suffix: JsonObject | None = None,
) -> JsonObject:
    """Build an object schema from ordered string fields.

    Args:
        leading: Field names emitted before ``shared``.
        shared: Field names shared with another component.
        const: Literal stored on each leading field. Empty keeps a string.
        suffix: Extra properties appended after ``shared``.

    Returns:
        A JSON Schema object whose property order follows the arguments.
    """
    properties: JsonObject = {}
    for name in leading:
        if const:
            properties[name] = {"type": "string", "const": const}
        else:
            properties[name] = {"type": "string"}
    for name in shared:
        properties[name] = {"type": "string"}
    if suffix:
        properties.update(suffix)
    return {"type": "object", "properties": properties, "required": list(properties)}


def _tiny_schema(label: str) -> JsonObject:
    """Build a one-field object that should not be factored.

    Args:
        label: Const value that keeps the schema distinct.

    Returns:
        A JSON Schema object.
    """
    return {
        "type": "object",
        "properties": {"label": {"type": "string", "const": label}},
        "required": ["label"],
    }


def _write_zod_documents(
    tmp_path: Path,
    schemas: dict[str, JsonObject],
    *,
    api_names: set[str] | None = None,
) -> None:
    """Write WebSocket and OpenAPI documents for Zod generation.

    Args:
        tmp_path: Test directory.
        schemas: Named JSON Schema components for the WebSocket document.
        api_names: Subset copied into OpenAPI. ``None`` copies every schema.
    """
    selected = schemas if api_names is None else {key: schemas[key] for key in api_names}
    build_dir = tmp_path / "build"
    build_dir.mkdir()
    (build_dir / "ws-schemas.json").write_text(json.dumps({"definitions": schemas}))
    (build_dir / "openapi.json").write_text(json.dumps({"components": {"schemas": selected}}))
    (tmp_path / "frontend" / "src" / "lib" / "schemas").mkdir(parents=True)


def _read_generated_schema(tmp_path: Path, name: str) -> str:
    """Return one generated Zod file.

    Args:
        tmp_path: Test directory.
        name: File name under ``src/lib/schemas``.

    Returns:
        The generated source.
    """
    return (tmp_path / "frontend" / "src" / "lib" / "schemas" / name).read_text()


class TestZodAllOfComposition:
    """Tests for shared display-field Zod composition."""

    def test_extends_a_shared_ref_object(self) -> None:
        """A ref plus an object becomes one extend expression.

        Given: an allOf schema of a component ref and the payload fields,
        When: the Zod definition is generated,
        Then: the payload object extends the shared schema and stays strict.
        """
        schema = {
            "allOf": [
                {"$ref": "#/components/schemas/PositionDisplayFields"},
                {
                    "type": "object",
                    "properties": {"quantity": {"type": "number"}},
                    "required": ["quantity"],
                },
            ]
        }
        result = generate_zod_schema_definition("PositionData", schema, {})
        assert result == (
            "export const PositionDataSchema = "
            "z.object({\n    quantity: z.number(),\n  })"
            ".extend(PositionDisplayFieldsSchema.shape).strict()"
        )

    def test_rejects_allof_shapes_that_are_not_one_ref_plus_one_object(self) -> None:
        """Other allOf shapes keep the historical first-member fallback.

        Given: allOf values that are not a two-member ref and object,
        When: each shape is classified,
        Then: none of them select the shared extend form.
        """
        rejected = [
            {},
            {"allOf": "nope"},
            {"allOf": [{"$ref": "#/definitions/Only"}]},
            {"allOf": ["ref", {"type": "object"}]},
            {"allOf": [{"$ref": "#/definitions/A"}, "object"]},
            {"allOf": [{"type": "object"}, {"type": "object"}]},
            {
                "allOf": [
                    {"$ref": "#/definitions/A"},
                    {"type": "string"},
                ]
            },
        ]
        for schema in rejected:
            assert generate_types._zod_ref_object_allof(schema) is None

    def test_writes_shared_fragment_once_for_websocket_schemas(self, tmp_path: Path) -> None:
        """WebSocket generation imports the shared display schema.

        Given: a display component and a payload that references it,
        When: WebSocket Zod schemas are generated,
        Then: the three fields are declared only in the shared module.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "PositionDisplayFields": {
                            "type": "object",
                            "properties": {
                                "is_dust": {"type": "boolean"},
                                "quantity_decimals": {"type": "integer"},
                            },
                        },
                        "PositionData": {
                            "allOf": [
                                {"$ref": "#/definitions/PositionDisplayFields"},
                                {
                                    "type": "object",
                                    "properties": {"quantity": {"type": "number"}},
                                    "required": ["quantity"],
                                },
                            ]
                        },
                    }
                }
            )
        )
        (tmp_path / "frontend" / "src" / "lib" / "schemas").mkdir(parents=True)

        generate_zod_ws(tmp_path)

        shared = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "shared.generated.zod.ts"
        ).read_text()
        websocket = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "ws.generated.zod.ts"
        ).read_text()
        assert "is_dust: z.boolean().optional()," in shared
        assert "export const PositionDisplayFieldsSchema" in shared
        assert "is_dust:" not in websocket
        assert "import * as sharedSchemas from './shared.generated.zod'" in websocket
        assert (
            "export const PositionDisplayFieldsSchema = sharedSchemas.PositionDisplayFieldsSchema"
        ) in websocket
        assert ".extend(PositionDisplayFieldsSchema.shape).strict()" in websocket

    def test_writes_shared_fragment_once_for_api_schemas(self, tmp_path: Path) -> None:
        """REST generation imports the shared display schema.

        Given: an OpenAPI document with the display component and a payload,
        When: API Zod schemas are generated,
        Then: the component is imported and its fields are not repeated.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "PositionDisplayFields": {
                                "properties": {
                                    "is_dust": {"type": "boolean"},
                                }
                            },
                            "PositionData": {
                                "allOf": [
                                    {"$ref": "#/components/schemas/PositionDisplayFields"},
                                    {
                                        "type": "object",
                                        "properties": {"quantity": {"type": "number"}},
                                        "required": ["quantity"],
                                    },
                                ]
                            },
                        }
                    }
                }
            )
        )
        (tmp_path / "frontend" / "src" / "lib" / "schemas").mkdir(parents=True)

        generate_zod_api(tmp_path)

        shared = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "shared.generated.zod.ts"
        ).read_text()
        api = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "api.generated.zod.ts"
        ).read_text()
        assert "is_dust: z.boolean().optional()," in shared
        assert "const _PositionDisplayFieldsRawSchema" not in api
        assert "import * as sharedSchemas from './shared.generated.zod'" in api
        assert (
            "export const PositionDisplayFieldsSchema = "
            "sharedSchemas.PositionDisplayFieldsSchema as unknown as "
            "z.ZodType<Components['schemas']['PositionDisplayFields']>"
        ) in api
        assert "export type PositionDisplayFields = " in api
        assert ".extend(sharedSchemas.PositionDisplayFieldsSchema.shape).strict()" in api

    def test_extend_reads_shape_from_the_shared_namespace(self) -> None:
        """API casts erase ``.shape``, so extend uses the namespace.

        Given: an allOf payload whose parent is a shared component,
        When: the raw API declaration is generated with that parent shared,
        Then: the extend expression reads ``sharedSchemas.{Name}Schema.shape``.
        """
        schema = {
            "allOf": [
                {"$ref": "#/components/schemas/PositionDisplayFields"},
                {
                    "type": "object",
                    "properties": {"quantity": {"type": "number"}},
                    "required": ["quantity"],
                },
            ]
        }
        result = generate_zod_schema_definition(
            "PositionCycleData",
            schema,
            {},
            exported=False,
            shared_names=frozenset({"PositionDisplayFields"}),
        )
        assert result == (
            "const _PositionCycleDataRawSchema = "
            "z.object({\n    quantity: z.number(),\n  })"
            ".extend(sharedSchemas.PositionDisplayFieldsSchema.shape).strict()"
        )

    def test_shares_identical_components_and_keeps_one_sided_schemas(self, tmp_path: Path) -> None:
        """Both documents share one expression and keep schemas that differ.

        Given: a component emitted identically, one component whose fields
        differ, and a component that exists on only one side,
        When: both Zod generators run,
        Then: only the identical component is declared in the shared module
        and re-exported from each file.
        """
        candle = {
            "type": "object",
            "properties": {"close": {"type": "number"}},
            "required": ["close"],
        }
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "CandleData": candle,
                        "WsOnly": {
                            "type": "object",
                            "properties": {"channel": {"type": "string"}},
                        },
                        "Drifted": {
                            "type": "object",
                            "properties": {"close": {"type": "number"}},
                        },
                    }
                }
            )
        )
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "CandleData": candle,
                            "ApiOnly": {
                                "type": "object",
                                "properties": {"status": {"type": "string"}},
                            },
                            "Drifted": {
                                "type": "object",
                                "properties": {"open": {"type": "number"}},
                            },
                        }
                    }
                }
            )
        )
        (tmp_path / "frontend" / "src" / "lib" / "schemas").mkdir(parents=True)

        generate_zod_ws(tmp_path)
        generate_zod_api(tmp_path)

        shared = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "shared.generated.zod.ts"
        ).read_text()
        websocket = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "ws.generated.zod.ts"
        ).read_text()
        api = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "api.generated.zod.ts"
        ).read_text()
        assert shared.count("export const CandleDataSchema") == 1
        assert "close: z.number()," in shared
        assert "close: z.number()," not in websocket
        assert "close: z.number()," not in api
        assert "export const CandleDataSchema = sharedSchemas.CandleDataSchema\n" in websocket
        assert (
            "export const CandleDataSchema = sharedSchemas.CandleDataSchema as unknown as "
            "z.ZodType<Components['schemas']['CandleData']>"
        ) in api
        assert "channel: z.string().optional()," in websocket
        assert "status: z.string().optional()," in api
        assert "open: z.number().optional()," in api
        assert "export const DriftedSchema = z.object" in websocket
        assert "const _DriftedRawSchema" in api

    def test_does_not_share_a_component_that_references_a_local_schema(
        self, tmp_path: Path
    ) -> None:
        """A matching wrapper stays local when its child schemas differ.

        Given: two documents whose wrapper text matches but whose child
        component does not,
        When: both Zod generators run,
        Then: the wrapper is not moved into the shared module.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "LocalOnly": {
                            "type": "object",
                            "properties": {"left": {"type": "string"}},
                        },
                        "Wrapper": {
                            "type": "object",
                            "properties": {"child": {"$ref": "#/definitions/LocalOnly"}},
                        },
                    }
                }
            )
        )
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "LocalOnly": {
                                "type": "object",
                                "properties": {"right": {"type": "string"}},
                            },
                            "Wrapper": {
                                "type": "object",
                                "properties": {"child": {"$ref": "#/components/schemas/LocalOnly"}},
                            },
                        }
                    }
                }
            )
        )
        (tmp_path / "frontend" / "src" / "lib" / "schemas").mkdir(parents=True)

        generate_zod_ws(tmp_path)
        generate_zod_api(tmp_path)

        shared_path = tmp_path / "frontend" / "src" / "lib" / "schemas" / "shared.generated.zod.ts"
        assert not shared_path.exists()
        websocket = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "ws.generated.zod.ts"
        ).read_text()
        assert "export const WrapperSchema" in websocket
        assert "child: LocalOnlySchema" in websocket

    def test_display_ref_does_not_move_later_websocket_schemas(self, tmp_path: Path) -> None:
        """Ignoring the display ref keeps a payload ahead of later schemas.

        Given: a payload that only references the display component, defined
        before an unrelated schema,
        When: WebSocket Zod schemas are generated,
        Then: the payload is still emitted before the later schema.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "PositionData": {
                            "allOf": [
                                {"$ref": "#/definitions/PositionDisplayFields"},
                                {
                                    "type": "object",
                                    "properties": {"quantity": {"type": "number"}},
                                    "required": ["quantity"],
                                },
                            ]
                        },
                        "LaterMarker": {"type": "string"},
                        "PositionDisplayFields": {
                            "type": "object",
                            "properties": {"is_dust": {"type": "boolean"}},
                        },
                    }
                }
            )
        )
        (tmp_path / "frontend" / "src" / "lib" / "schemas").mkdir(parents=True)

        generate_zod_ws(tmp_path)

        websocket = (
            tmp_path / "frontend" / "src" / "lib" / "schemas" / "ws.generated.zod.ts"
        ).read_text()
        assert websocket.index("export const PositionDataSchema") < websocket.index(
            "export const LaterMarkerSchema"
        )

    def test_factors_a_repeated_field_run_once(self, tmp_path: Path) -> None:
        """Identical field runs are declared once in the shared module.

        Given: two components that share ten fields and differ at both ends,
        When: both Zod generators run,
        Then: the shared run is one private const and each component extends it.
        """
        alpha = _object_schema(["kind"], [f"f{i}" for i in range(10)], const="alpha")
        beta = _object_schema(
            ["kind"],
            [f"f{i}" for i in range(10)],
            const="beta",
            suffix={"flag": {"type": "boolean"}},
        )
        _write_zod_documents(
            tmp_path,
            {
                "Alpha": alpha,
                "Beta": beta,
                "Gamma": _tiny_schema("Gamma"),
                "Role": {"type": "string", "enum": ["a", "b"]},
            },
        )

        generate_zod_ws(tmp_path)
        generate_zod_api(tmp_path)

        shared = _read_generated_schema(tmp_path, "shared.generated.zod.ts")
        assert shared.count("f0: z.string(),") == 1
        assert "const _AlphaBetaFieldsSchema = z.object({" in shared
        assert shared.count(".extend(_AlphaBetaFieldsSchema.shape)") == 2
        assert "flag: z.boolean()," in shared
        assert "export const GammaSchema = z.object" in shared

    def test_leaves_a_short_repeated_run_inline(self, tmp_path: Path) -> None:
        """Runs shorter than the factor threshold stay in each component.

        Given: two components that share nine fields,
        When: both Zod generators run,
        Then: each component still declares those fields.
        """
        alpha = _object_schema(["kind"], [f"f{i}" for i in range(9)], const="alpha")
        beta = _object_schema(["kind"], [f"f{i}" for i in range(9)], const="beta")
        _write_zod_documents(tmp_path, {"Alpha": alpha, "Beta": beta})

        generate_zod_ws(tmp_path)

        shared = _read_generated_schema(tmp_path, "shared.generated.zod.ts")
        assert shared.count("f0: z.string(),") == 2
        assert "FieldsSchema" not in shared

    def test_omits_extra_fields_from_a_long_shared_prefix(self, tmp_path: Path) -> None:
        """A long local prefix reuses the shared object.

        Given: a shared object of eleven fields and WebSocket objects that
        copy its first nine and its first eight,
        When: WebSocket Zod schemas are generated,
        Then: the nine-field object omits the tail and the eight-field object
        stays inline.
        """
        fields = [f"f{i}" for i in range(11)]
        long = _object_schema([], fields)
        nine = _object_schema([], fields[:9])
        eight = _object_schema([], fields[:8])
        _write_zod_documents(
            tmp_path,
            {"Long": long, "Nine": nine, "Eight": eight},
            api_names={"Long"},
        )

        generate_zod_ws(tmp_path)
        generate_zod_api(tmp_path)

        websocket = _read_generated_schema(tmp_path, "ws.generated.zod.ts")
        shared = _read_generated_schema(tmp_path, "shared.generated.zod.ts")
        assert (
            "export const NineSchema = sharedSchemas.LongSchema.omit("
            "{ 'f9': true, 'f10': true }).strict()"
        ) in websocket
        assert "export const EightSchema = z.object" in websocket
        assert shared.count("f0: z.string(),") == 1

    def test_canonical_object_drops_non_object_keywords(self) -> None:
        """Shared fragments ignore titles and empty required lists.

        Given: a component without properties and one with no required names,
        When: the object is canonicalized for Zod,
        Then: only an object schema remains.
        """
        without_properties = generate_types._canonical_zod_object({"title": "Ignored"})
        assert without_properties == {"type": "object", "properties": {}}
        without_required = generate_types._canonical_zod_object(
            {"properties": {"is_dust": {"type": "boolean"}}, "required": []}
        )
        assert "required" not in without_required
        with_required = generate_types._canonical_zod_object(
            {"properties": {"id": {"type": "integer"}}, "required": ["id"]}
        )
        assert with_required["required"] == ["id"]


class TestSharedZodFieldReuse:
    """Tests for field-run factoring and prefix omit."""

    def test_prefix_omit_picks_the_closest_component(self) -> None:
        """The shared object with the fewest extra fields is reused.

        Given: a local prefix of two shared objects,
        When: the omit expression is chosen,
        Then: the object with one extra field wins, and short or different
        objects stay inline.
        """
        local = [(f"f{index}", "z.string()") for index in range(9)]
        long = [*local, ("tail", "z.number()"), ("extra", "z.number()")]
        tight = [*local, ("tail", "z.number()")]
        assert generate_types._prefix_omit_expr(local, {"Tight": tight, "Long": long}) == (
            "sharedSchemas.TightSchema.omit({ 'tail': true }).strict()"
        )
        assert generate_types._prefix_omit_expr(local[:8], {"Long": long}) is None
        assert generate_types._prefix_omit_expr(local, {"Same": list(local)}) is None
        drifted = [*local[:-1], ("f8", "z.number()")]
        assert generate_types._prefix_omit_expr(drifted, {"Long": long}) is None

    def test_plain_object_pairs_reject_other_shapes(self) -> None:
        """Only plain objects expose field pairs.

        Given: a string, an object without properties, and an allOf object,
        When: each is classified,
        Then: none of them produce field pairs.
        """
        assert generate_types._plain_object_pairs("nope", {}) is None
        assert generate_types._plain_object_pairs({"type": "object"}, {}) is None
        allof = {"allOf": [], "type": "object", "properties": {}}
        assert generate_types._plain_object_pairs(allof, {}) is None

    def test_expression_from_pairs_extends_a_helper(self) -> None:
        """Factored runs keep surrounding fields in order.

        Given: a helper placeholder with fields before it and after it,
        When: the expression is rendered,
        Then: the object extends the helper and stays strict.
        """
        expr = generate_types._expression_from_pairs(
            [
                ("kind", "z.literal('a')"),
                (generate_types._FACTOR_SENTINEL, "_Core"),
                ("flag", "z.boolean()"),
            ]
        )
        assert expr.startswith("z.object({")
        assert ".extend(_Core.shape)" in expr
        assert "flag: z.boolean()" in expr
        assert expr.endswith(".strict()")
        helper_first = generate_types._expression_from_pairs(
            [(generate_types._FACTOR_SENTINEL, "_Core"), ("flag", "z.boolean()")]
        )
        assert helper_first.startswith("_Core.extend(")

    def test_replace_span_keeps_pairs_when_the_span_is_absent(self) -> None:
        """A missing span does not change the field list.

        Given: pairs that do not contain the requested run,
        When: the span is replaced,
        Then: the original fields remain.
        """
        pairs = [("a", "z.string()")]
        assert generate_types._replace_span(pairs, (("b", "z.string()"),), "_H") == pairs

    def test_longest_match_is_empty_when_fields_differ(self) -> None:
        """Different fields do not invent a shared run.

        Given: two single-field objects with different names,
        When: the contiguous match is measured,
        Then: the run is empty.
        """
        assert (
            generate_types._longest_contiguous_match([("a", "z.string()")], [("b", "z.number()")])
            == ()
        )

    def test_factoring_stops_when_a_span_has_no_owner(self) -> None:
        """A span that no longer has two owners is left inline.

        Given: two objects with a long identical run whose owner lookup is empty,
        When: factoring runs,
        Then: no helper is emitted.
        """
        pairs = [(f"f{index}", "z.string()") for index in range(10)]
        with patch.object(generate_types, "_span_owners", return_value=[]):
            updated, helpers = generate_types._factor_repeated_fields(
                {"A": pairs, "B": list(pairs)}
            )
        assert helpers == []
        assert updated["A"] == pairs

    def test_schema_document_readers_skip_malformed_json(self, tmp_path: Path) -> None:
        """Malformed schema documents do not become shared components.

        Given: a missing file, a JSON list, and objects without schema maps,
        When: the readers run,
        Then: each returns an empty result.
        """
        assert generate_types._load_json_object(tmp_path / "missing.json") is None
        (tmp_path / "list.json").write_text("[]")
        assert generate_types._load_json_object(tmp_path / "list.json") is None
        assert generate_types._ws_definitions({"definitions": []}) == {}
        assert generate_types._openapi_components({}) == {}
        assert generate_types._openapi_components({"components": {"schemas": []}}) == {}
        assert generate_types._expression_matches("A", {"A": []}, {"A": {"type": "string"}}) is (
            False
        )
        refs: set[str] = set()
        generate_types._collect_schema_ref_names(
            [{"$ref": "Bare"}, {"$ref": "#/definitions/Named"}], refs
        )
        assert refs == {"Named"}
        assert generate_types._refs_stay_inside([], set()) is False

    def test_paired_documents_require_both_schema_maps(self, tmp_path: Path) -> None:
        """Empty definitions do not pair with an OpenAPI document.

        Given: a WebSocket document without definitions and an OpenAPI schema,
        When: the documents are paired,
        Then: pairing is declined.
        """
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(json.dumps({"definitions": {}}))
        (build_dir / "openapi.json").write_text(
            json.dumps({"components": {"schemas": {"A": {"type": "string"}}}})
        )
        assert generate_types._paired_schema_documents(tmp_path) is None

    def test_shared_object_fields_skip_non_objects(self, tmp_path: Path) -> None:
        """Enums are shared without contributing object fields.

        Given: an enum and an object present in both documents,
        When: shared object fields are collected,
        Then: only the object is returned.
        """
        _write_zod_documents(
            tmp_path,
            {
                "Role": {"type": "string", "enum": ["a", "b"]},
                "Box": {
                    "type": "object",
                    "properties": {"id": {"type": "string"}},
                    "required": ["id"],
                },
            },
        )
        assert list(generate_types._shared_object_fields(tmp_path)) == ["Box"]


class TestGenerateZodSchemaDefinition:
    """Tests for generate_zod_schema_definition function."""

    def test_generates_enum_schema(self) -> None:
        """Generates enum schema."""
        schema = {"type": "string", "enum": ["a", "b"]}
        result = generate_zod_schema_definition("Status", schema, {})
        assert "export const StatusSchema = z.enum(['a', 'b'])" in result

    def test_generates_object_schema(self) -> None:
        """Generates object schema."""
        schema = {"type": "object", "properties": {"id": {"type": "integer"}}}
        result = generate_zod_schema_definition("User", schema, {})
        assert "export const UserSchema" in result

    def test_generates_array_schema(self) -> None:
        """Generates array schema."""
        schema = {"type": "array", "items": {"type": "string"}}
        result = generate_zod_schema_definition("Names", schema, {})
        assert "export const NamesSchema = z.array(z.string())" in result

    def test_generates_fallback_for_other_types(self) -> None:
        """Generates fallback for non-object/array types."""
        schema = {"type": "string"}
        result = generate_zod_schema_definition("Name", schema, {})
        assert "export const NameSchema = z.string()" in result

    def test_recursive_json_object_emits_record_any(self) -> None:
        """Recursive JsonObject schema emits z.record(z.string(), z.any())."""
        result = generate_zod_schema_definition("JsonObject", {}, {})
        assert result == "export const JsonObjectSchema = z.record(z.string(), z.any())"

    def test_recursive_json_value_emits_unknown(self) -> None:
        """Recursive JsonValue schema emits z.unknown()."""
        result = generate_zod_schema_definition("JsonValue", {}, {})
        assert result == "export const JsonValueSchema = z.unknown()"


class TestTopologicalSortSchemas:
    """Tests for topological_sort_schemas function."""

    def test_sorts_with_dependencies(self) -> None:
        """Sorts schemas with dependencies."""
        schemas = {
            "B": {"$ref": "#/definitions/A"},
            "A": {"type": "string"},
            "C": {"$ref": "#/definitions/B"},
        }
        result = topological_sort_schemas(schemas, "#/definitions/")
        assert result.index("A") < result.index("B")
        assert result.index("B") < result.index("C")

    def test_handles_circular_dependencies(self) -> None:
        """Handles circular dependencies."""
        schemas = {
            "A": {"$ref": "#/definitions/B"},
            "B": {"$ref": "#/definitions/A"},
        }
        result = topological_sort_schemas(schemas, "#/definitions/")
        assert set(result) == {"A", "B"}

    def test_handles_diamond_dependencies(self) -> None:
        """Handles diamond dependency pattern."""
        schemas = {
            "D": {"allOf": [{"$ref": "#/definitions/B"}, {"$ref": "#/definitions/C"}]},
            "B": {"$ref": "#/definitions/A"},
            "C": {"$ref": "#/definitions/A"},
            "A": {"type": "string"},
        }
        result = topological_sort_schemas(schemas, "#/definitions/")
        assert result.index("A") < result.index("B")
        assert result.index("A") < result.index("C")
        assert result.index("B") < result.index("D")
        assert result.index("C") < result.index("D")

    def test_handles_no_dependencies(self) -> None:
        """Handles schemas with no dependencies."""
        schemas = {
            "A": {"type": "string"},
            "B": {"type": "integer"},
            "C": {"type": "boolean"},
        }
        result = topological_sort_schemas(schemas, "#/definitions/")
        assert set(result) == {"A", "B", "C"}

    def test_ignore_refs_keeps_a_display_payload_in_document_order(self) -> None:
        """A new display ref does not move the payload behind later schemas.

        Given: a payload that gains a reference to PositionDisplayFields,
        When: that reference is ignored during the sort,
        Then: the payload keeps the order it had before the reference existed.
        """
        before = {
            "PositionData": {"type": "object"},
            "Later": {"type": "string"},
        }
        after = {
            "PositionData": {"$ref": "#/definitions/PositionDisplayFields"},
            "Later": {"type": "string"},
            "PositionDisplayFields": {"type": "object"},
        }
        baseline = topological_sort_schemas(before, "#/definitions/")
        naive = topological_sort_schemas(after, "#/definitions/")
        stable = topological_sort_schemas(
            after, "#/definitions/", frozenset({"PositionDisplayFields"})
        )
        assert baseline == ["PositionData", "Later"]
        assert naive.index("Later") < naive.index("PositionData")
        assert [name for name in stable if name != "PositionDisplayFields"] == baseline

    def test_ignore_refs_keeps_other_dependencies(self) -> None:
        """Ignored refs do not drop the remaining edges.

        Given: a schema that references the display component and another
        schema,
        When: only the display reference is ignored,
        Then: the other dependency is still ordered first.
        """
        schemas = {
            "PositionData": {
                "allOf": [
                    {"$ref": "#/definitions/PositionDisplayFields"},
                    {"$ref": "#/definitions/Alpha"},
                ]
            },
            "Alpha": {"type": "string"},
            "PositionDisplayFields": {"type": "object"},
        }
        result = topological_sort_schemas(
            schemas, "#/definitions/", frozenset({"PositionDisplayFields"})
        )
        assert result.index("Alpha") < result.index("PositionData")


class TestGenerateZodWs:
    """Tests for generate_zod_ws function."""

    def test_generates_ws_schemas(self, tmp_path: Path, capsys: Any) -> None:
        """Generates WebSocket Zod schemas."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "Message": {"type": "object", "properties": {"id": {"type": "integer"}}},
                    }
                }
            )
        )
        frontend_dir = tmp_path / "frontend" / "src" / "lib" / "schemas"
        frontend_dir.mkdir(parents=True)

        generate_zod_ws(tmp_path)

        output = frontend_dir / "ws.generated.zod.ts"
        assert output.exists()
        content = output.read_text()
        assert "MessageSchema" in content

    def test_prints_error_if_schema_not_found(self, tmp_path: Path, capsys: Any) -> None:
        """Prints error if schema file not found."""
        generate_zod_ws(tmp_path)
        captured = capsys.readouterr()
        assert "not found" in captured.out

    def test_prints_error_if_no_definitions(self, tmp_path: Path, capsys: Any) -> None:
        """Prints error if no definitions."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(json.dumps({}))

        generate_zod_ws(tmp_path)
        captured = capsys.readouterr()
        assert "No definitions" in captured.out


class TestGenerateZodApi:
    """Tests for generate_zod_api function."""

    def test_shares_zod_profile_fields(self, tmp_path: Path) -> None:
        """Compose both strict validators from one common shape.

        Given: Directory and session schemas share a long prefix of fields.
        When: The API Zod schemas are generated.
        Then: The common shape is declared once and each validator extends it separately.
        """
        common: JsonObject = {f"field_{index}": {"type": "string"} for index in range(10)}
        schemas: JsonObject = {
            name: {
                "type": "object",
                "properties": {**common, extra: {"type": value_type}},
                "required": [*common, extra],
            }
            for name, extra, value_type in (
                ("UserDirectoryProfile", "has_active_delegate_registration", "boolean"),
                ("UserProfile", "delegate_public_id", "string"),
            )
        }
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "openapi.json").write_text(json.dumps({"components": {"schemas": schemas}}))

        generate_zod_api(tmp_path)

        result = (tmp_path / "frontend/src/lib/schemas/api.generated.zod.ts").read_text()
        helper = "_UserDirectoryProfileUserProfileFieldsSchema"
        assert result.count("field_0: z.string()") == 1
        assert f"{helper}.extend({{\n    has_active_delegate_registration: z.boolean()" in result
        assert f"{helper}.extend({{\n    delegate_public_id: z.string()" in result
        assert result.count("}).strict()") == 2

    def test_generates_api_schemas(self, tmp_path: Path, capsys: Any) -> None:
        """Generates API Zod schemas."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "User": {"type": "object", "properties": {"id": {"type": "integer"}}},
                        }
                    }
                }
            )
        )
        frontend_dir = tmp_path / "frontend" / "src" / "lib" / "schemas"
        frontend_dir.mkdir(parents=True)

        generate_zod_api(tmp_path)

        output = frontend_dir / "api.generated.zod.ts"
        assert output.exists()
        content = output.read_text()
        assert "UserSchema" in content
        assert "export type User" in content

    def test_prints_error_if_openapi_not_found(self, tmp_path: Path, capsys: Any) -> None:
        """Prints error if openapi file not found."""
        generate_zod_api(tmp_path)
        captured = capsys.readouterr()
        assert "not found" in captured.out

    def test_prints_error_if_no_schemas(self, tmp_path: Path, capsys: Any) -> None:
        """Prints error if no schemas."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "openapi.json").write_text(json.dumps({"components": {}}))

        generate_zod_api(tmp_path)
        captured = capsys.readouterr()
        assert "No schemas" in captured.out


class TestJsonTypeToTsEntity:
    """Tests for json_type_to_ts_entity function."""

    def test_handles_ref(self) -> None:
        """Handles $ref by resolving schema."""
        all_schemas = {"User": {"type": "string"}}
        prop = {"$ref": "#/definitions/User"}
        result = json_type_to_ts_entity(prop, "user", True, all_schemas)
        assert result == "string"

    def test_handles_anyof_nullable(self) -> None:
        """Handles anyOf with null."""
        prop = {"anyOf": [{"type": "string"}, {"type": "null"}]}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "string | null"

    def test_handles_anyof_union(self) -> None:
        """Handles anyOf union."""
        prop = {"anyOf": [{"type": "string"}, {"type": "integer"}]}
        result = json_type_to_ts_entity(prop, "field", True)
        assert "string" in result
        assert "number" in result

    def test_handles_anyof_union_with_null(self) -> None:
        """Handles anyOf union with null."""
        prop = {"anyOf": [{"type": "string"}, {"type": "integer"}, {"type": "null"}]}
        result = json_type_to_ts_entity(prop, "field", True)
        assert "string" in result
        assert "number" in result
        assert "null" in result

    def test_handles_anyof_single_non_null_only(self) -> None:
        """Handles anyOf with single non-null without null present."""
        prop = {"anyOf": [{"type": "string"}]}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "string"

    def test_handles_allof(self) -> None:
        """Handles allOf."""
        prop = {"allOf": [{"type": "string"}]}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "string"

    def test_handles_datetime(self) -> None:
        """Handles date-time as Date."""
        prop = {"type": "string", "format": "date-time"}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "Date"

    def test_handles_id_fields(self) -> None:
        """Handles ID fields as union type."""
        prop = {"type": "string"}
        result = json_type_to_ts_entity(prop, "id", True)
        assert result == "string | number"

    def test_handles_order_id_fields(self) -> None:
        """Handles order_id fields as union type."""
        prop = {"type": "string"}
        result = json_type_to_ts_entity(prop, "order_id", True)
        assert result == "string | number"

    def test_handles_enum(self) -> None:
        """Handles enum as literal union."""
        prop = {"type": "string", "enum": ["a", "b"]}
        result = json_type_to_ts_entity(prop, "field", True)
        assert "'a'" in result
        assert "'b'" in result

    def test_handles_integer_and_number(self) -> None:
        """Handles integer and number as number."""
        assert json_type_to_ts_entity({"type": "integer"}, "f", True) == "number"
        assert json_type_to_ts_entity({"type": "number"}, "f", True) == "number"

    def test_handles_boolean(self) -> None:
        """Handles boolean."""
        assert json_type_to_ts_entity({"type": "boolean"}, "f", True) == "boolean"

    def test_handles_array(self) -> None:
        """Handles array."""
        prop = {"type": "array", "items": {"type": "string"}}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "string[]"

    def test_handles_object_with_additional_properties(self) -> None:
        """Handles object with additionalProperties."""
        prop = {"type": "object", "additionalProperties": {"type": "string"}}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "Record<string, string>"

    def test_handles_plain_object(self) -> None:
        """Handles plain object."""
        prop = {"type": "object"}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "Record<string, unknown>"

    def test_handles_null(self) -> None:
        """Handles null type."""
        assert json_type_to_ts_entity({"type": "null"}, "f", True) == "null"

    def test_handles_unknown(self) -> None:
        """Handles unknown type."""
        assert json_type_to_ts_entity({}, "f", True) == "unknown"

    def test_handles_object_with_additional_properties_true(self) -> None:
        """Handles object with additionalProperties=true."""
        prop = {"type": "object", "additionalProperties": True}
        result = json_type_to_ts_entity(prop, "field", True)
        assert result == "Record<string, unknown>"

    def test_recursive_json_object_ref_returns_record(self) -> None:
        """Recursive $ref to JsonObject emits Record<string, unknown>."""
        schemas = {"JsonObject": {"type": "object"}}
        prop = {"$ref": "#/$defs/JsonObject"}
        result = json_type_to_ts_entity(prop, "meta", True, schemas)
        assert result == "Record<string, unknown>"

    def test_recursive_json_value_ref_returns_unknown(self) -> None:
        """Recursive $ref to JsonValue emits unknown."""
        schemas = {"JsonValue": {"anyOf": [{"type": "string"}]}}
        prop = {"$ref": "#/$defs/JsonValue"}
        result = json_type_to_ts_entity(prop, "val", True, schemas)
        assert result == "unknown"

    def test_cyclic_ref_returns_unknown(self) -> None:
        """Cyclic $ref (non-JSON type) detected via _visited returns unknown."""
        schemas = {"Foo": {"$ref": "#/$defs/Foo"}}
        prop = {"$ref": "#/$defs/Foo"}
        result = json_type_to_ts_entity(prop, "x", True, schemas)
        assert result == "unknown"


class TestGenerateEntityInterface:
    """Tests for generate_entity_interface function."""

    def test_generates_interface(self) -> None:
        """Generates TypeScript interface."""
        schema = {
            "properties": {
                "user_id": {"type": "integer"},
                "name": {"type": "string"},
            },
            "required": ["user_id"],
        }
        lines = generate_entity_interface("User", schema)
        result = "\n".join(lines)
        assert "export interface User" in result
        assert "userId: number" in result
        assert "name?: string" in result

    def test_includes_doc_comment(self) -> None:
        """Includes doc comment."""
        schema: dict[str, Any] = {"properties": {}}
        lines = generate_entity_interface("User", schema, "Test doc")
        result = "\n".join(lines)
        assert "/**" in result
        assert "Test doc" in result

    def test_excludes_entity_fields(self) -> None:
        """Excludes type field."""
        schema = {
            "properties": {
                "type": {"const": "event"},
                "data": {"type": "string"},
            },
            "required": ["type", "data"],
        }
        lines = generate_entity_interface("Event", schema)
        result = "\n".join(lines)
        assert "type:" not in result
        assert "data:" in result

    def test_flattens_allof_shared_fields_after_payload(self) -> None:
        """AllOf refs stay flat on the entity and follow the payload fields.

        Given: an entity schema composed of a shared component and its own properties,
        When: the interface is generated,
        Then: both field sets are present and the shared fields come last.
        """
        schema = {
            "allOf": [
                {"$ref": "#/definitions/PositionDisplayFields"},
                {
                    "type": "object",
                    "properties": {"quantity": {"type": "number"}},
                    "required": ["quantity"],
                },
            ]
        }
        definitions = {
            "PositionDisplayFields": {
                "type": "object",
                "properties": {"is_dust": {"type": "boolean"}},
            }
        }
        lines = generate_entity_interface("Position", schema, all_schemas=definitions)
        result = "\n".join(lines)
        assert result.index("quantity: number") < result.index("isDust?: boolean")


class TestDeriveEntityName:
    """Tests for derive_entity_name function."""

    def test_removes_data_suffix(self) -> None:
        """Removes Data suffix."""
        assert derive_entity_name("OrderData", "Data") == "Order"

    def test_removes_snapshot_suffix(self) -> None:
        """Removes Snapshot suffix."""
        assert derive_entity_name("UserSnapshot", "Snapshot") == "User"


class TestGenerateEntities:
    """Tests for generate_entities function."""

    def test_generates_entities_file(self, tmp_path: Path, capsys: Any) -> None:
        """Generates entities file."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "OrderData": {
                            "type": "object",
                            "properties": {"order_id": {"type": "string"}},
                            "required": ["order_id"],
                        },
                        "SomeOtherSchema": {
                            "type": "object",
                            "properties": {"field": {"type": "string"}},
                        },
                    }
                }
            )
        )
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "UserSnapshot": {
                                "type": "object",
                                "properties": {"id": {"type": "integer"}},
                            },
                            "CreateRequest": {
                                "type": "object",
                                "properties": {"name": {"type": "string"}},
                            },
                            "SomethingElse": {
                                "type": "object",
                                "properties": {"data": {"type": "string"}},
                            },
                        }
                    }
                }
            )
        )
        frontend_dir = tmp_path / "frontend" / "src" / "types"
        frontend_dir.mkdir(parents=True)

        generate_entities(tmp_path)

        output = frontend_dir / "entities.generated.ts"
        assert output.exists()
        content = output.read_text()
        assert "interface Order" in content
        assert "interface User" in content
        assert "interface Create" in content
        assert "export type { Side as TradeSide, OrderType } from './ws.generated'" in content
        assert "export type HeartbeatStatus = HeartbeatData['status']" in content

    def test_prints_error_if_ws_schemas_not_found(self, tmp_path: Path, capsys: Any) -> None:
        """Prints error if ws-schemas not found."""
        generate_entities(tmp_path)
        captured = capsys.readouterr()
        assert "not found" in captured.out

    def test_prints_error_if_openapi_not_found(self, tmp_path: Path, capsys: Any) -> None:
        """Prints error if openapi not found."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(json.dumps({"definitions": {}}))

        generate_entities(tmp_path)
        captured = capsys.readouterr()
        assert "not found" in captured.out

    def test_skips_duplicate_entities(self, tmp_path: Path, capsys: Any) -> None:
        """Skips duplicate entity generation (already from WS)."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "ws-schemas.json").write_text(
            json.dumps(
                {
                    "definitions": {
                        "OrderData": {
                            "type": "object",
                            "properties": {"order_id": {"type": "string"}},
                        },
                    }
                }
            )
        )
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "OrderSnapshot": {
                                "type": "object",
                                "properties": {"id": {"type": "integer"}},
                            },
                        }
                    }
                }
            )
        )
        frontend_dir = tmp_path / "frontend" / "src" / "types"
        frontend_dir.mkdir(parents=True)

        generate_entities(tmp_path)

        output = frontend_dir / "entities.generated.ts"
        content = output.read_text()
        assert content.count("export interface Order") == 1


class TestDiscoverWsSchemas:
    """Tests for discover_ws_schemas function."""

    def test_discovers_schemas(self) -> None:
        """Discovers WS schemas from modules."""
        schemas = discover_ws_schemas()
        names = [name for name, _ in schemas]
        assert "WsMessageBase" in names
        assert any("Data" in name for name in names)


class TestExportWsSchemas:
    """Tests for export_ws_schemas function."""

    def test_exports_schemas(self, tmp_path: Path, capsys: Any) -> None:
        """Exports WS schemas to JSON."""
        with (
            patch("scripts.generate_types.discover_ws_schemas") as mock_discover,
            patch("scripts.generate_types.StrictDataSchema"),
        ):
            mock_model = MagicMock()
            mock_model.model_json_schema.return_value = {
                "type": "object",
                "properties": {"type": {"const": "test"}},
            }
            mock_discover.return_value = [("TestMessage", mock_model)]

            result = export_ws_schemas(tmp_path)

            assert result.exists()
            with result.open(encoding="utf-8") as f:
                data = json.load(f)
            assert "definitions" in data

    def test_exports_schemas_with_defs(self, tmp_path: Path, capsys: Any) -> None:
        """Exports WS schemas with $defs to JSON."""
        with (
            patch("scripts.generate_types.discover_ws_schemas") as mock_discover,
            patch("scripts.generate_types.StrictDataSchema"),
        ):
            mock_model = MagicMock()
            mock_model.model_json_schema.return_value = {
                "type": "object",
                "properties": {"data": {"$ref": "#/$defs/NestedType"}},
                "$defs": {
                    "NestedType": {"type": "object", "properties": {"id": {"type": "integer"}}}
                },
            }
            mock_discover.return_value = [("TestMessage", mock_model)]

            result = export_ws_schemas(tmp_path)

            assert result.exists()
            with result.open(encoding="utf-8") as f:
                data = json.load(f)
            assert "definitions" in data
            assert "NestedType" in data["definitions"]

    def test_exports_schemas_with_non_dict_defs(self, tmp_path: Path, capsys: Any) -> None:
        """Exports WS schemas with non-dict $defs value."""
        with (
            patch("scripts.generate_types.discover_ws_schemas") as mock_discover,
            patch("scripts.generate_types.StrictDataSchema"),
        ):
            mock_model = MagicMock()
            mock_model.model_json_schema.return_value = {
                "type": "object",
                "properties": {"data": {"type": "string"}},
                "$defs": "not_a_dict",
            }
            mock_discover.return_value = [("TestMessage", mock_model)]

            result = export_ws_schemas(tmp_path)

            assert result.exists()
            with result.open(encoding="utf-8") as f:
                data = json.load(f)
            assert "definitions" in data

    def test_handles_non_dict_schema_fixed(self, tmp_path: Path, capsys: Any) -> None:
        """Handles non-dict schema_fixed (unlikely but covered)."""
        with (
            patch("scripts.generate_types.discover_ws_schemas") as mock_discover,
            patch("scripts.generate_types.StrictDataSchema"),
            patch("scripts.generate_types.fix_refs_pydantic") as mock_fix,
        ):
            mock_model = MagicMock()
            mock_model.model_json_schema.return_value = {
                "type": "object",
                "properties": {},
            }
            mock_fix.return_value = "not_a_dict"
            mock_discover.return_value = [("TestMessage", mock_model)]

            result = export_ws_schemas(tmp_path)
            assert result.exists()


class TestExportOpenapiSpec:
    """Tests for export_openapi_spec function."""

    def test_exports_openapi(self, tmp_path: Path, capsys: Any) -> None:
        """Exports OpenAPI spec."""
        with patch("scripts.generate_types.create_app") as mock_create:
            mock_app = MagicMock()
            mock_app.openapi.return_value = {"openapi": "3.0.0", "paths": {}}
            mock_create.return_value = mock_app

            result = export_openapi_spec(tmp_path)

            assert result.exists()


class TestRegisterOpenapiSchema:
    """Tests for _register_openapi_schema helper."""

    def test_adds_to_definitions_and_one_of(self) -> None:
        """Adds schema to definitions and appends ref to oneOf.

        Given: A json_schema document with definitions dict and oneOf list,
        When: _register_openapi_schema is called with a schema,
        Then: The schema appears in definitions and a $ref is appended to oneOf.
        """
        json_schema: dict[str, Any] = {"definitions": {}, "oneOf": []}
        _register_openapi_schema("User", {"type": "object"}, json_schema)
        assert json_schema["definitions"] == {"User": {"type": "object"}}
        assert json_schema["oneOf"] == [{"$ref": "#/definitions/User"}]

    def test_skips_definitions_when_missing(self) -> None:
        """Skips definitions update when the key is absent.

        Given: A json_schema document without a definitions key,
        When: _register_openapi_schema is called,
        Then: No error occurs and oneOf is still updated.
        """
        json_schema: dict[str, Any] = {"oneOf": []}
        _register_openapi_schema("Order", {"type": "object"}, json_schema)
        assert "definitions" not in json_schema
        assert json_schema["oneOf"] == [{"$ref": "#/definitions/Order"}]

    def test_skips_one_of_when_missing(self) -> None:
        """Skips oneOf update when the key is absent.

        Given: A json_schema document without a oneOf key,
        When: _register_openapi_schema is called,
        Then: No error occurs and definitions is still updated.
        """
        json_schema: dict[str, Any] = {"definitions": {}}
        _register_openapi_schema("Trade", {"type": "object"}, json_schema)
        assert json_schema["definitions"] == {"Trade": {"type": "object"}}
        assert "oneOf" not in json_schema

    def test_skips_both_when_missing(self) -> None:
        """Skips both updates when neither key is present.

        Given: A json_schema document without definitions or oneOf keys,
        When: _register_openapi_schema is called,
        Then: No error occurs and the document is unchanged.
        """
        json_schema: dict[str, Any] = {}
        _register_openapi_schema("Item", {"type": "string"}, json_schema)
        assert json_schema == {}


class TestExportOpenapiSchemas:
    """Tests for export_openapi_schemas function."""

    def test_exports_schemas(self, tmp_path: Path, capsys: Any) -> None:
        """Exports OpenAPI schemas to JSON Schema format."""
        build_dir = tmp_path / "build"
        build_dir.mkdir()
        (build_dir / "openapi.json").write_text(
            json.dumps(
                {
                    "components": {
                        "schemas": {
                            "User": {"type": "object", "properties": {"id": {"type": "integer"}}},
                        }
                    }
                }
            )
        )

        result = export_openapi_schemas(tmp_path)

        assert result.exists()
        with result.open(encoding="utf-8") as f:
            data = json.load(f)
        assert "definitions" in data
        assert "User" in data["definitions"]


class TestMain:
    """Tests for main function."""

    def test_runs_all_by_default(
        self, tmp_path: Path, capsys: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Runs all generators by default."""
        monkeypatch.setattr(sys, "argv", ["prog"])

        with (
            patch("scripts.generate_types.export_openapi_spec") as mock_openapi,
            patch("scripts.generate_types.export_ws_schemas") as mock_ws,
            patch("scripts.generate_types.export_openapi_schemas") as mock_api_schemas,
            patch("scripts.generate_types.generate_zod_ws") as mock_zod_ws,
            patch("scripts.generate_types.generate_zod_api") as mock_zod_api,
            patch("scripts.generate_types.generate_entities") as mock_entities,
            patch("scripts.generate_types.generate_permissions") as mock_permissions,
            patch("scripts.generate_types.generate_ios_types") as mock_ios,
            patch.object(Path, "parent", tmp_path),
        ):
            result = main()

            assert result == 0
            mock_openapi.assert_called_once()
            mock_ws.assert_called_once()
            mock_api_schemas.assert_called_once()
            mock_zod_ws.assert_called_once()
            mock_zod_api.assert_called_once()
            mock_entities.assert_called_once()
            mock_permissions.assert_called_once()
            mock_ios.assert_called_once()

    def test_runs_only_openapi(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Runs only openapi export."""
        monkeypatch.setattr(sys, "argv", ["prog", "--openapi"])

        with (
            patch("scripts.generate_types.export_openapi_spec") as mock_openapi,
            patch("scripts.generate_types.export_ws_schemas") as mock_ws,
        ):
            result = main()

            assert result == 0
            mock_openapi.assert_called_once()
            mock_ws.assert_not_called()

    def test_runs_frontend_ws_only(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Runs only frontend-ws."""
        monkeypatch.setattr(sys, "argv", ["prog", "--frontend-ws"])

        with (
            patch("scripts.generate_types.generate_zod_ws") as mock_ws,
            patch("scripts.generate_types.generate_zod_api") as mock_api,
        ):
            result = main()

            assert result == 0
            mock_ws.assert_called_once()
            mock_api.assert_not_called()

    def test_runs_frontend_api_only(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Runs only frontend-api."""
        monkeypatch.setattr(sys, "argv", ["prog", "--frontend-api"])

        with (
            patch("scripts.generate_types.generate_zod_ws") as mock_ws,
            patch("scripts.generate_types.generate_zod_api") as mock_api,
        ):
            result = main()

            assert result == 0
            mock_ws.assert_not_called()
            mock_api.assert_called_once()

    def test_parses_args_from_argv(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Parses sys.argv arguments."""
        monkeypatch.setattr(sys, "argv", ["prog", "--all"])

        with (
            patch("scripts.generate_types.export_openapi_spec"),
            patch("scripts.generate_types.export_ws_schemas"),
            patch("scripts.generate_types.export_openapi_schemas"),
            patch("scripts.generate_types.generate_zod_ws"),
            patch("scripts.generate_types.generate_zod_api"),
            patch("scripts.generate_types.generate_entities"),
            patch("scripts.generate_types.generate_permissions"),
            patch("scripts.generate_types.generate_ios_types"),
        ):
            result = main()

            assert result == 0

    def test_strip_eslint_disable_removes_comment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Strips eslint-disable comment from file when --strip-eslint-disable is used.

        Given: File containing eslint-disable comment,
        When: main() is called with --strip-eslint-disable,
        Then: Comment is removed from file.
        """
        project_root = Path(__file__).resolve().parents[2]
        work_dir = project_root / "build" / "pytest" / "strip-eslint-disable" / tmp_path.name
        work_dir.mkdir(parents=True, exist_ok=True)
        test_file = work_dir / "ws.generated.ts"
        test_file.write_text("/* eslint-disable */\nexport const foo = 1;\n", encoding="utf-8")
        rel_path = test_file.relative_to(project_root)
        monkeypatch.setattr(generate_types, "_STRIP_ESLINT_DISABLE_TARGET", rel_path)
        monkeypatch.setattr(sys, "argv", ["prog", "--strip-eslint-disable"])

        result = main()

        assert result == 0
        assert test_file.read_text(encoding="utf-8") == "export const foo = 1;\n"

    def test_strip_eslint_disable_nonexistent_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Handles nonexistent file gracefully.

        Given: Target file does not exist,
        When: main() is called with --strip-eslint-disable,
        Then: Returns success without error.
        """
        project_root = Path(__file__).resolve().parents[2]
        work_dir = project_root / "build" / "pytest" / "strip-eslint-disable" / tmp_path.name
        work_dir.mkdir(parents=True, exist_ok=True)
        nonexistent = work_dir / "does_not_exist.ts"
        rel_path = nonexistent.relative_to(project_root)
        monkeypatch.setattr(generate_types, "_STRIP_ESLINT_DISABLE_TARGET", rel_path)
        monkeypatch.setattr(sys, "argv", ["prog", "--strip-eslint-disable"])

        result = main()

        assert result == 0

    def test_strip_eslint_disable_no_comment_present(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """File without comment is unchanged.

        Given: File without eslint-disable comment,
        When: main() is called with --strip-eslint-disable,
        Then: File content unchanged.
        """
        project_root = Path(__file__).resolve().parents[2]
        work_dir = project_root / "build" / "pytest" / "strip-eslint-disable" / tmp_path.name
        work_dir.mkdir(parents=True, exist_ok=True)
        test_file = work_dir / "clean.ts"
        original_content = "export const bar = 2;\n"
        test_file.write_text(original_content, encoding="utf-8")
        rel_path = test_file.relative_to(project_root)
        monkeypatch.setattr(generate_types, "_STRIP_ESLINT_DISABLE_TARGET", rel_path)
        monkeypatch.setattr(sys, "argv", ["prog", "--strip-eslint-disable"])

        result = main()

        assert result == 0
        assert test_file.read_text(encoding="utf-8") == original_content


class TestGeneratePermissions:
    """Tests for generate_permissions function."""

    def test_generates_permissions_file(self, tmp_path: Path, capsys: Any) -> None:
        """Generates permissions TypeScript module from backend source of truth."""
        generate_permissions(tmp_path)

        output = tmp_path / "frontend" / "src" / "types" / "permissions.generated.ts"
        assert output.exists()
        content = output.read_text()
        assert "export const Permission" in content
        assert "export type Permission" in content
        assert "ROLE_PERMISSIONS" in content
        assert "RESOURCE_PERMISSIONS" in content
        assert "RESOURCE_ACCESS" not in content
        assert "readonly UserRole[]" not in content
        assert "read:market_data" in content
        assert "manage:users" in content
        captured = capsys.readouterr()
        assert "Generated" in captured.out
        assert f"{len(list(Permission))} permissions" in captured.out
        assert f"{len(list(UserRole))} roles" in captured.out
        assert f"{len(RESOURCE_PERMISSIONS)} resources" in captured.out

    def test_includes_all_roles(self, tmp_path: Path) -> None:
        """Generated file includes every service and human role."""
        generate_permissions(tmp_path)

        output = tmp_path / "frontend" / "src" / "types" / "permissions.generated.ts"
        content = output.read_text()
        assert "ai_researcher:" in content
        assert "ai_reviewer:" in content
        assert "ai_delegate:" in content
        assert "viewer:" in content
        assert "operator:" in content
        assert "admin:" in content

    def test_resource_permissions_cover_backend_any_of_requirements(self, tmp_path: Path) -> None:
        """Every backend resource emits its permission alternatives directly.

        Given: Backend RESOURCE_PERMISSIONS with empty, singleton, and composite sets,
        When: Permissions are generated,
        Then: Every resource is emitted without materializing role arrays.
        """
        generate_permissions(tmp_path)

        output = tmp_path / "frontend" / "src" / "types" / "permissions.generated.ts"
        content = output.read_text()
        for resource, requirements in RESOURCE_PERMISSIONS.items():
            values = ", ".join(
                f"'{permission.value}'"
                for permission in sorted(requirements, key=lambda item: item.value)
            )
            assert f"  '{resource}': [{values}]," in content
        assert "'overview': []" in content
        assert "'market': ['read:market_data']" in content
        assert "'ai-reviews': ['read:ai_reviews', 'submit:ai_review_decision']" in content
        assert "RESOURCE_ACCESS" not in content
        assert "readonly UserRole[]" not in content

    def test_user_role_type_not_exported(self, tmp_path: Path) -> None:
        """UserRole type is file-local, not exported."""
        generate_permissions(tmp_path)

        output = tmp_path / "frontend" / "src" / "types" / "permissions.generated.ts"
        content = output.read_text()
        assert "type UserRole = " in content
        assert "export type UserRole" not in content

    def test_permissions_flag_triggers_generation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """CLI --permissions flag calls generate_permissions.

        Given: argv includes --permissions,
        When: main() is called,
        Then: generate_permissions is invoked.
        """
        monkeypatch.setattr(sys, "argv", ["prog", "--permissions"])

        with patch("scripts.generate_types.generate_permissions") as mock_perms:
            result = main()

            assert result == 0
            mock_perms.assert_called_once()


class TestConstants:
    """Tests for module constants."""

    def test_swift_keyword_renames_is_dict(self) -> None:
        """SWIFT_KEYWORD_RENAMES is a dict mapping keywords to safe names."""
        assert isinstance(SWIFT_KEYWORD_RENAMES, dict)
        assert "class" in SWIFT_KEYWORD_RENAMES
        assert "func" in SWIFT_KEYWORD_RENAMES

    def test_entity_exclude_fields(self) -> None:
        """ENTITY_EXCLUDE_FIELDS contains expected fields."""
        assert "type" in ENTITY_EXCLUDE_FIELDS

    def test_entity_union_id_fields(self) -> None:
        """ENTITY_UNION_ID_FIELDS contains expected fields."""
        assert "id" in ENTITY_UNION_ID_FIELDS
        assert "order_id" in ENTITY_UNION_ID_FIELDS


class TestExtractRepeatedUnions:
    """Tests for extract_repeated_unions."""

    def test_returns_lines_unchanged_when_no_repeats(self) -> None:
        """Lines without repeated unions are returned as-is."""
        lines = [
            "/**",
            " * Header",
            " */",
            "export interface Foo {",
            "  side: 'buy' | 'sell'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        assert result == lines

    def test_extracts_union_above_threshold(self) -> None:
        """Unions appearing >= 3 times are extracted as type aliases."""
        lines = [
            "/**",
            " * Header",
            " */",
            "export interface A {",
            "  side: 'buy' | 'sell'",
            "}",
            "export interface B {",
            "  side: 'buy' | 'sell'",
            "}",
            "export interface C {",
            "  side: 'buy' | 'sell'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        assert "type TradeSide = 'buy' | 'sell'" in result
        assert all(
            "  side: TradeSide" in line for line in result if "side:" in line and "type" not in line
        )

    def test_alias_placed_before_first_interface(self) -> None:
        """Type alias is placed before the first interface JSDoc."""
        lines = [
            "/** header */",
            "",
            "/**",
            " * Doc A",
            " */",
            "export interface A {",
            "  side: 'buy' | 'sell'",
            "}",
            "export interface B {",
            "  side: 'buy' | 'sell'",
            "}",
            "export interface C {",
            "  side: 'buy' | 'sell'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        alias_idx = next(i for i, line in enumerate(result) if line.startswith("type TradeSide"))
        first_iface = next(
            i for i, line in enumerate(result) if line.startswith("export interface")
        )
        assert alias_idx < first_iface

    def test_multiple_unions_extracted(self) -> None:
        """Multiple repeated unions are each extracted."""
        lines = [
            "export interface A {",
            "  side: 'buy' | 'sell'",
            "  exchange: 'paper' | 'kraken' | 'walutomat'",
            "}",
            "export interface B {",
            "  side: 'buy' | 'sell'",
            "  exchange: 'paper' | 'kraken' | 'walutomat'",
            "}",
            "export interface C {",
            "  side: 'buy' | 'sell'",
            "  exchange: 'paper' | 'kraken' | 'walutomat'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        joined = "\n".join(result)
        assert "type TradeSide = 'buy' | 'sell'" in joined
        assert "type OrderExchange = 'paper' | 'kraken' | 'walutomat'" in joined

    def test_does_not_extract_below_threshold(self) -> None:
        """Unions appearing < 3 times are not extracted."""
        lines = [
            "export interface A {",
            "  side: 'buy' | 'sell'",
            "}",
            "export interface B {",
            "  side: 'buy' | 'sell'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        assert result == lines

    def test_optional_fields_are_matched(self) -> None:
        """Optional fields (with ?) are also detected and replaced."""
        lines = [
            "export interface A {",
            "  side?: 'buy' | 'sell'",
            "}",
            "export interface B {",
            "  side?: 'buy' | 'sell'",
            "}",
            "export interface C {",
            "  side: 'buy' | 'sell'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        assert "type TradeSide = 'buy' | 'sell'" in result

    def test_snake_case_field_produces_pascal_alias(self) -> None:
        """Snake_case field names produce PascalCase aliases."""
        lines = [
            "export interface A {",
            "  orderType: 'market' | 'limit'",
            "}",
            "export interface B {",
            "  orderType: 'market' | 'limit'",
            "}",
            "export interface C {",
            "  orderType: 'market' | 'limit'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        assert "type OrderType = 'market' | 'limit'" in result

    def test_no_export_interface_inserts_at_start(self) -> None:
        """Aliases are inserted at position 0 when no export interface exists."""
        lines = [
            "interface A {",
            "  side: 'buy' | 'sell'",
            "}",
            "interface B {",
            "  side: 'buy' | 'sell'",
            "}",
            "interface C {",
            "  side: 'buy' | 'sell'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        assert result[0] == "type TradeSide = 'buy' | 'sell'"

    def test_alias_collision_appends_suffix(self) -> None:
        """Verify numeric suffix is appended when two unions share the same field name.

        Given: Two different exchange unions each appearing 3+ times,
        When: extract_repeated_unions processes them,
        Then: The second alias gets a numeric suffix to avoid duplication.
        """
        lines = [
            "",
            "interface A {",
            "  exchange: 'kraken' | 'walutomat'",
            "}",
            "interface B {",
            "  exchange: 'kraken' | 'walutomat'",
            "}",
            "interface C {",
            "  exchange: 'kraken' | 'walutomat'",
            "}",
            "interface D {",
            "  exchange: 'paper' | 'kraken'",
            "}",
            "interface E {",
            "  exchange: 'paper' | 'kraken'",
            "}",
            "interface F {",
            "  exchange: 'paper' | 'kraken'",
            "}",
        ]
        result = extract_repeated_unions(lines)
        alias_lines = [line for line in result if line.startswith("type Exchange")]
        assert len(alias_lines) == 2
        assert any("Exchange2" in line for line in alias_lines)


class TestStripJsdocBlocks:
    """JSDoc-block stripper for openapi-typescript + json-schema-to-typescript output."""

    def test_keeps_first_block_as_file_header(self) -> None:
        """First JSDoc block is preserved as the file header marker."""
        src = "/**\n * File header.\n */\nexport type T = string;\n"

        result = _strip_jsdoc_blocks(src)

        assert "File header" in result
        assert "export type T = string" in result

    def test_strips_subsequent_multiline_blocks(self) -> None:
        """Multi-line JSDoc blocks after the header are stripped entirely."""
        src = (
            "/**\n * Header.\n */\n"
            "export type A = number;\n"
            "/**\n * Description of B.\n * More prose.\n */\n"
            "export type B = string;\n"
        )

        result = _strip_jsdoc_blocks(src)

        assert "Description of B" not in result
        assert "More prose" not in result
        assert "export type B = string" in result

    def test_strips_single_line_block(self) -> None:
        """Single-line ``/** ... */`` blocks are stripped too."""
        src = "/**\n * Header.\n */\n/** one-liner */\nexport type C = string;\n"

        result = _strip_jsdoc_blocks(src)

        assert "one-liner" not in result
        assert "export type C = string" in result

    def test_keep_first_false_drops_every_block(self) -> None:
        """When ``keep_first=False`` even the header block is removed."""
        src = "/**\n * Header.\n */\nexport type T = string;\n"

        result = _strip_jsdoc_blocks(src, keep_first=False)

        assert "Header" not in result
        assert "export type T = string" in result


def test_openapi_literal_unions_below_the_threshold_stay_inline() -> None:
    """A union used twice is not worth the indirection of an alias.

    Given: An openapi-typescript body repeating one union twice
    When: Literal unions are hoisted
    Then: The body is returned unchanged
    """
    body = 'export type Paths = {\n    a: "x" | "y";\n    b: "x" | "y";\n}'

    assert generate_types._hoist_openapi_literal_unions(body) == body


def test_openapi_literal_unions_are_named_once_repeated() -> None:
    """A union at the threshold is declared once and referenced everywhere.

    Given: An openapi-typescript body repeating one union three times
    When: Literal unions are hoisted
    Then: One alias is declared before the exports and every use site refers to it
    """
    body = 'export type Paths = {\n    mode: "live" | "paper";\n    b: "live" | "paper";\n    c: "live" | "paper";\n}'

    hoisted = generate_types._hoist_openapi_literal_unions(body)

    assert hoisted.startswith('type Mode = "live" | "paper";\n\nexport type Paths')
    assert '"live" | "paper";' not in hoisted.split("export type Paths", 1)[1]
    assert hoisted.count("Mode;") == 3


def test_openapi_literal_unions_prefer_the_semantic_name() -> None:
    """A union with a known meaning is named for the domain, not the field.

    Given: The market-data exchange union repeated at the threshold
    When: Literal unions are hoisted
    Then: It is declared as MarketDataExchange rather than after its field
    """
    union = '"kraken" | "kraken_futures" | "kraken_equities" | "walutomat" | "polygon"'
    body = f"export type Paths = {{\n    venue: {union};\n    b: {union};\n    c: {union};\n}}"

    hoisted = generate_types._hoist_openapi_literal_unions(body)

    assert hoisted.startswith(f"type MarketDataExchange = {union};")
    assert hoisted.count("MarketDataExchange;") == 3


def test_openapi_literal_union_alias_names_never_collide() -> None:
    """Two unions sharing a field name still get distinct aliases.

    Given: Two different unions both first seen on a field named ``mode``
    When: Literal unions are hoisted
    Then: The second gains a numeric suffix rather than overwriting the first
    """
    body = (
        "export type Paths = {\n"
        + "".join('    mode: "live" | "paper";\n' for _ in range(3))
        + "".join('    mode: "thread" | "process";\n' for _ in range(3))
        + "}"
    )

    hoisted = generate_types._hoist_openapi_literal_unions(body)

    assert 'type Mode = "live" | "paper";' in hoisted
    assert 'type Mode2 = "thread" | "process";' in hoisted
