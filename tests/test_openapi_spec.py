# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import ast
import re
from pathlib import Path

from tests.openapi_route_contract_support import (
    HIDDEN_RUNTIME_ALIASES,
    ROUTE_QUERY_PARAM_ADDITIONS,
    ROUTE_QUERY_PARAM_REMOVALS,
    load_openapi_document,
)

HTTP_METHODS = {"get", "post", "put", "delete", "patch", "options", "head"}
ENDPOINT_DIR = Path("api/endpoint")
OPENAPI_PATH = Path("doc/openapi.yaml")


def _combine_paths(prefix: str, route_path: str) -> str:
    base = prefix or ""
    if base and not base.startswith("/"):
        base = f"/{base}"
    if not route_path.startswith("/"):
        route_path = f"/{route_path}"
    if route_path == "/" and base:
        return base.rstrip("/") + "/"
    if base:
        return base.rstrip("/") + route_path
    return route_path


class _QueryParamCollector(ast.NodeVisitor):
    def __init__(self, *, decorator_aliases: set[str] | None = None) -> None:
        self.aliases = {"request.args"}
        self.params: set[str] = set()
        self._decorator_aliases = {"openapi_query_params"} | (decorator_aliases or set())
        self._root_node: ast.AST | None = None

    def visit(self, node: ast.AST) -> object:
        if self._root_node is None:
            self._root_node = node
        return super().visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._visit_function(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._visit_function(node)

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        if node is self._root_node:
            self._collect_decorator_query_params(node.decorator_list)
        self.generic_visit(node)

    def _is_query_param_decorator_ref(self, node: ast.expr) -> bool:
        return (isinstance(node, ast.Name) and node.id in self._decorator_aliases) or (
            isinstance(node, ast.Attribute) and node.attr == "openapi_query_params"
        )

    def _collect_decorator_query_params(self, decorators: list[ast.expr]) -> None:
        for decorator in decorators:
            if self._is_query_param_decorator_ref(decorator):
                raise AssertionError("@openapi_query_params must be called with query parameter names")
            if not isinstance(decorator, ast.Call):
                continue
            if not self._is_query_param_decorator_ref(decorator.func):
                continue
            if decorator.keywords or not decorator.args:
                raise AssertionError("@openapi_query_params must declare positional string literal names")
            seen_param_names: set[str] = set()
            for arg in decorator.args:
                if (
                    not isinstance(arg, ast.Constant)
                    or not isinstance(arg.value, str)
                    or not arg.value.strip()
                    or arg.value != arg.value.strip()
                ):
                    raise AssertionError(
                        f"@openapi_query_params argument must be a non-empty trimmed string literal: {ast.unparse(arg)}"
                    )
                if arg.value in seen_param_names:
                    raise AssertionError(f"Duplicate @openapi_query_params declaration: {arg.value!r}")
                seen_param_names.add(arg.value)
                self.params.add(arg.value)

    def visit_Assign(self, node: ast.Assign) -> None:
        if self._is_request_args_resolution(node.value):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    self.aliases.add(target.id)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr in {"get", "getlist"}:
            if self._is_request_args_resolution(func.value):
                if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                    self.params.add(node.args[0].value)
        if isinstance(func, ast.Name) and func.id == "_get_list_param":
            if node.args and self._is_request_args_resolution(node.args[0]):
                if (
                    len(node.args) > 1
                    and isinstance(node.args[1], ast.Constant)
                    and isinstance(node.args[1].value, str)
                ):
                    self.params.add(node.args[1].value)
        if isinstance(func, ast.Name) and func.id == "parse_min_address_sources":
            if node.args and self._is_request_args_resolution(node.args[0]):
                self.params.add("min_address_sources")
        if isinstance(func, ast.Name) and func.id == "parse_pagination":
            if node.args and self._is_request_args_resolution(node.args[0]):
                self.params.update({"limit", "page"})
                pagination_parameter_by_flag = {
                    "allow_offset": "offset",
                    "allow_start": "start",
                    "allow_page_size": "page_size",
                }
                keyword_value_by_name = {
                    keyword.arg: keyword.value for keyword in node.keywords if keyword.arg is not None
                }
                for keyword_name, parameter_name in pagination_parameter_by_flag.items():
                    keyword_value = keyword_value_by_name.get(keyword_name)
                    if not (isinstance(keyword_value, ast.Constant) and keyword_value.value is False):
                        self.params.add(parameter_name)
        self.generic_visit(node)

    @staticmethod
    def _is_request_args(node: ast.AST) -> bool:
        return (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id == "request"
            and node.attr == "args"
        )

    def _is_request_args_resolution(self, node: ast.AST) -> bool:
        if self._is_request_args(node):
            return True
        if isinstance(node, ast.IfExp):
            return self._is_request_args_resolution(node.body) or self._is_request_args_resolution(node.orelse)
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"group_plan_arguments", "_report_args"}
        ):
            return bool(node.args) and isinstance(node.args[0], ast.Name) and node.args[0].id == "request"
        if isinstance(node, ast.Name) and node.id in self.aliases:
            return True
        return False


def _extract_query_param_decorator_aliases(tree: ast.AST) -> set[str]:
    aliases: set[str] = {"openapi_query_params"}
    for node in getattr(tree, "body", []):
        if isinstance(node, ast.ImportFrom) and node.module in {"api.http", "api.http.openapi_contract"}:
            for imported in node.names:
                if imported.name == "openapi_query_params":
                    aliases.add(imported.asname or imported.name)
    return aliases


def _collect_code_routes() -> dict[tuple[str, str], dict[str, set[str]]]:
    routes_by_key: dict[tuple[str, str], dict[str, set[str]]] = {}
    for path in ENDPOINT_DIR.glob("*.py"):
        tree = ast.parse(path.read_text())
        prefix = _extract_blueprint_prefix(tree)
        decorator_aliases = _extract_query_param_decorator_aliases(tree)
        collector = _EndpointCollector(prefix, decorator_aliases=decorator_aliases)
        collector.visit(tree)
        for route in collector.routes:
            key = (route["method"], route["spec_path"])
            routes_by_key[key] = {
                "query_params": route["query_params"],
                "path_params": route["path_params"],
                "source": {"file": path.name, "function": route["function"]},
            }
    return routes_by_key


def _extract_blueprint_prefix(tree: ast.AST) -> str:
    for node in getattr(tree, "body", []):
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(t, ast.Name) and t.id == "blueprint" for t in node.targets):
            continue
        if (
            isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Name)
            and node.value.func.id == "Blueprint"
        ):
            for kw in node.value.keywords:
                if kw.arg == "url_prefix" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                    return kw.value.value
    return ""


class _EndpointCollector(ast.NodeVisitor):
    def __init__(self, prefix: str, *, decorator_aliases: set[str] | None = None) -> None:
        self.prefix = prefix or ""
        self.decorator_aliases = decorator_aliases
        self.routes: list[dict[str, object]] = []

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._collect_route(node)
        self.generic_visit(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._collect_route(node)
        self.generic_visit(node)

    def _collect_route(self, node: ast.AST) -> None:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return
        query_params = _collect_query_params(node, decorator_aliases=self.decorator_aliases)
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            func = decorator.func
            if not (
                isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and func.value.id == "blueprint"
            ):
                continue
            method = func.attr.lower()
            if method not in HTTP_METHODS:
                continue
            if not decorator.args:
                continue
            first_arg = decorator.args[0]
            if not (isinstance(first_arg, ast.Constant) and isinstance(first_arg.value, str)):
                continue
            route_fragment = first_arg.value
            full_path = _combine_paths(self.prefix, route_fragment)
            spec_path = full_path.replace("<", "{").replace(">", "}")
            path_params = set(re.findall(r"<([^>]+)>", route_fragment))
            self.routes.append(
                {
                    "method": method,
                    "raw_path": full_path,
                    "spec_path": spec_path,
                    "query_params": set(query_params),
                    "path_params": path_params,
                    "function": node.name,
                }
            )


def _collect_query_params(node: ast.AST, *, decorator_aliases: set[str] | None = None) -> set[str]:
    visitor = _QueryParamCollector(decorator_aliases=decorator_aliases)
    visitor.visit(node)
    return visitor.params


def _collect_spec_routes() -> dict[tuple[str, str], dict[str, set[str]]]:
    """Collect route parameters from the checked-in OpenAPI document."""
    document = load_openapi_document(OPENAPI_PATH)

    def resolve_parameter(parameter_by_field: dict) -> dict:
        resolved = parameter_by_field
        while "$ref" in resolved:
            target = document
            for token in resolved["$ref"].removeprefix("#/").split("/"):
                target = target[token]
            resolved = target
        return resolved

    routes_by_operation: dict[tuple[str, str], dict[str, set[str]]] = {}
    for path, path_by_field in document["paths"].items():
        shared_parameters = path_by_field.get("parameters", [])
        for method, operation_by_field in path_by_field.items():
            if method not in HTTP_METHODS:
                continue
            parameters = [
                resolve_parameter(parameter_by_field)
                for parameter_by_field in (
                    *shared_parameters,
                    *operation_by_field.get("parameters", []),
                )
            ]
            routes_by_operation[(method, path)] = {
                "query_params": {
                    parameter_by_field["name"]
                    for parameter_by_field in parameters
                    if parameter_by_field.get("in") == "query"
                },
                "path_params": {
                    parameter_by_field["name"]
                    for parameter_by_field in parameters
                    if parameter_by_field.get("in") == "path"
                },
            }
    return routes_by_operation


def test_openapi_routes_match_code():
    code_routes = _collect_code_routes()
    spec_routes_raw = _collect_spec_routes()
    spec_routes_by_key = {(method, path): info for (method, path), info in spec_routes_raw.items() if method}

    # Normalise spec keys to align with code keys
    spec_keys = set(spec_routes_by_key.keys())
    code_keys = set(code_routes.keys()) - HIDDEN_RUNTIME_ALIASES

    missing_in_spec = sorted(code_keys - spec_keys)
    extra_in_spec = sorted(spec_keys - code_keys)

    assert not missing_in_spec, f"Routes missing from OpenAPI: {missing_in_spec}"
    assert not extra_in_spec, f"Extra routes in OpenAPI not in code: {extra_in_spec}"

    for key in sorted(code_keys):
        code_info = code_routes[key]
        spec_info = spec_routes_by_key[key]
        assert code_info["path_params"] == spec_info["path_params"], (
            f"Path parameters mismatch for {key}: code={sorted(code_info['path_params'])}, "
            f"spec={sorted(spec_info['path_params'])}"
        )
        code_query_params = (
            code_info["query_params"] | ROUTE_QUERY_PARAM_ADDITIONS.get(key, set())
        ) - ROUTE_QUERY_PARAM_REMOVALS.get(key, set())
        assert code_query_params == spec_info["query_params"], (
            f"Query parameters mismatch for {key}: code={sorted(code_query_params)}, "
            f"spec={sorted(spec_info['query_params'])}"
        )


def _contract_literal(path, name):
    """Read protocol constants without importing database runtime dependencies."""
    tree = ast.parse(Path(path).read_text())
    return next(
        ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == name for target in node.targets)
    )


def test_registry_refresh_schemas_preserve_closed_service_contracts():
    schemas = load_openapi_document(OPENAPI_PATH)["components"]["schemas"]
    contract_path = "process/registry_membership_refresh_contract.py"
    command = schemas["RegistryMembershipRefreshCommand"]
    assert set(command["required"]) == set(command["properties"]) == _contract_literal(contract_path, "COMMAND_FIELDS")
    envelope = schemas["RegistryMembershipRefreshEnvelope"]
    assert set(envelope["required"]) == set(envelope["properties"]) == {"actor", "command"}
    actor = envelope["properties"]["actor"]
    assert set(actor["required"]) == set(actor["properties"]) == {"kind", "service_id"}
    for name, value in _contract_literal(contract_path, "SERVICE_ACTOR").items():
        assert actor["properties"][name]["enum"] == [value]
    scope = schemas["RegistryRefreshEnrolledScope"]
    assert (
        set(scope["required"])
        == set(scope["properties"])
        == _contract_literal("process/registry_refresh_anchor_contract.py", "SCOPE_FIELDS")
    )
    for schema in (command, envelope, actor, scope):
        assert schema["additionalProperties"] is False
    for name in ("accepted_sources", "enrolled_scopes"):
        assert command["properties"][name]["allOf"][1] == {"minItems": 1}
    observation = schemas["RegistryMembershipRefreshInputs"]
    assert set(observation["required"]) == set(observation["properties"])
    assert observation["additionalProperties"] is False
    for name in ("ready_address_generation", "published_inputs_digest", "refresh_request"):
        assert observation["properties"][name]["nullable"] is True


def test_registry_refresh_routes_require_control_auth_and_exact_transport():
    paths = load_openapi_document(OPENAPI_PATH)["paths"]
    for path, method, request_schema, response_schema in (
        (
            "/registry/manage/approved-refresh-anchors",
            "post",
            "RegistryRefreshAnchorRequest",
            "RegistryRefreshAnchorReceipt",
        ),
        ("/registry/publication/membership-refresh/inputs", "get", None, "RegistryMembershipRefreshInputs"),
        (
            "/registry/publication/refresh-memberships",
            "post",
            "RegistryMembershipRefreshEnvelope",
            "RegistryMembershipRefreshQueueReceipt",
        ),
    ):
        operation = paths[path][method]
        assert operation["security"] == [{"RegistryControlBearer": []}, {"RegistryControlHeader": []}]
        assert not operation.get("parameters")
        assert set(operation["responses"]) == {"200", "400", "403", "409", "503"}
        assert operation["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/" + response_schema
        }
        if request_schema is None:
            assert "requestBody" not in operation
        else:
            assert operation["requestBody"]["required"] is True
            assert operation["requestBody"]["content"]["application/json"]["schema"] == {
                "$ref": "#/components/schemas/" + request_schema
            }


def test_custom_import_extension_read_openapi_contract():
    spec = load_openapi_document(OPENAPI_PATH)
    operation = spec["paths"]["/extensions/custom-import/search"]["post"]
    header_names = {parameter["name"] for parameter in operation["parameters"]}

    assert header_names == {
        "X-HealthPorta-Extension-Read-Context",
        "X-HealthPorta-Extension-Read-Key-Id",
        "X-HealthPorta-Extension-Read-Signature",
    }
    assert all(parameter["required"] is True for parameter in operation["parameters"])
    assert operation["requestBody"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/CustomImportReadRequest"
    }
    value_schema = spec["components"]["schemas"]["CustomImportReadFieldValue"]["properties"]["value"]
    assert "nullable" not in value_schema
    assert value_schema["oneOf"][0] == {"type": "string", "nullable": True}
    assert set(operation["responses"]) == {"200", "400", "404", "503"}
    for status, response_schema in {
        "200": "CustomImportReadPage",
        "400": "CustomImportReadErrorResponse",
        "404": "CustomImportReadErrorResponse",
        "503": "CustomImportReadErrorResponse",
    }.items():
        response = operation["responses"][status]
        assert response["headers"]["Cache-Control"] == {"$ref": "#/components/headers/CustomImportReadCacheControl"}
        assert response["content"]["application/json"]["schema"] == {"$ref": f"#/components/schemas/{response_schema}"}


def test_custom_import_extension_detail_openapi_contract():
    spec = load_openapi_document(OPENAPI_PATH)
    operation = spec["paths"]["/extensions/custom-import/detail"]["post"]
    request_schema = spec["components"]["schemas"]["CustomImportDetailRequest"]
    entity_schema = spec["components"]["schemas"]["CustomImportDetailEntity"]

    assert {parameter["name"] for parameter in operation["parameters"]} == {
        "X-HealthPorta-Extension-Read-Context",
        "X-HealthPorta-Extension-Read-Key-Id",
        "X-HealthPorta-Extension-Read-Signature",
    }
    assert operation["requestBody"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/CustomImportDetailRequest"
    }
    assert operation["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/CustomImportRootDetail"
    }
    assert set(operation["responses"]) == {"200", "400", "404", "503"}
    assert request_schema["required"] == ["target", "entity", "family_entitlement"]
    entitlement_schema = request_schema["properties"]["family_entitlement"]
    assert entitlement_schema["enum"] == ["full_family"]
    entitlement_description = " ".join(entitlement_schema["description"].split())
    assert "every projected root and child field" in entitlement_description
    assert "Narrower grants are rejected" in entitlement_description
    assert "does not redact or partially return families" in entitlement_description
    assert "signed request-body digest" in entitlement_description
    assert entity_schema["properties"]["value"]["maxLength"] == 512
    assert "canonical stored value" in entity_schema["properties"]["value"]["description"].lower()
    assert "UTF-8 bytes" in entity_schema["properties"]["value"]["description"]
    assert "custom_import_entity_absent" in operation["responses"]["404"]["description"]
    assert (
        "custom_import_entity_absent"
        in spec["components"]["schemas"]["CustomImportReadError"]["properties"]["code"]["enum"]
    )


def test_pricing_procedure_scope_refusals_match_shared_handler():
    """Document every structured 422 emitted by both procedure-search paths."""
    spec = load_openapi_document(OPENAPI_PATH)
    scope_ref_by_key = {"$ref": "#/components/schemas/PlanPricingScopeRefusal"}
    paths = spec["paths"]
    canonical = paths["/pricing/providers/search-by-procedure"]["get"]["responses"]["422"]
    alias = paths["/pricing/providers/by-procedure"]["get"]["responses"]["422"]
    assert scope_ref_by_key in canonical["content"]["application/json"]["schema"]["oneOf"]
    assert alias["content"]["application/json"]["schema"] == scope_ref_by_key


def test_openapi_strict_ptg_pagination_exposes_exact_page_continuation():
    spec = load_openapi_document(OPENAPI_PATH)
    schemas = spec["components"]["schemas"]
    pagination_properties = schemas["PaginationMeta"]["properties"]

    assert {"has_more", "total_is_exact", "total_lower_bound"} <= set(pagination_properties)
    assert pagination_properties["has_more"]["type"] == "boolean"
    assert pagination_properties["total_is_exact"]["type"] == "boolean"
    assert pagination_properties["total_lower_bound"] == {
        "type": "integer",
        "minimum": 0,
        "description": ("Optional proven lower bound when an exact total would require exhaustive expansion."),
    }

    strict_pagination = schemas["PtgPricingPaginationMeta"]["allOf"]
    assert strict_pagination[0] == {"$ref": "#/components/schemas/PaginationMeta"}
    required_parameters = set(strict_pagination[1]["required"])
    assert required_parameters == {"total", "limit", "offset", "has_more"}
    assert {"total_is_exact", "total_lower_bound"}.isdisjoint(required_parameters)
    assert (
        schemas["PricingProcedureProviderListResponse"]["properties"]["pagination"]["$ref"]
        == "#/components/schemas/PtgPricingPaginationMeta"
    )


def test_openapi_exposes_strict_v3_allowed_amount_fallback():
    """Document allowed fallback routing and response states."""

    spec = load_openapi_document(OPENAPI_PATH)
    for path in (
        "/pricing/providers/search-by-procedure",
        "/pricing/providers/by-procedure",
    ):
        parameters = spec["paths"][path]["get"]["parameters"]
        allowed_parameter = next(
            parameter_by_field
            for parameter_by_field in parameters
            if parameter_by_field.get("name") == "include_allowed_amounts"
        )
        assert allowed_parameter["schema"] == {
            "type": "boolean",
            "default": True,
        }
        description = allowed_parameter["description"]
        assert "strict-V3" in description
        assert "every isolated current allowed-evidence source" in description
        assert "covering the" in description
        assert "requested plan" in description
        assert "request predicates can be" in description
        assert "preserved" in description
        assert "rate-tolerance predicates do not fall back" in description
        assert "not negotiated rates" in description

    response_schema = spec["components"]["schemas"]["PricingProcedureProviderListResponse"]
    response_properties = response_schema["properties"]
    assert set(response_properties["result_state"]["enum"]) == {
        "matched",
        "allowed_amounts_found",
        "no_match_in_radius",
        "no_matching_rates",
        "no_snapshot_for_plan",
    }
    assert set(response_properties["pricing_scope"]["enum"]) == {
        "plan_scoped_ptg",
        "plan_scoped_allowed_amounts",
    }
    assert set(response_properties["query"]["properties"]["status"]["enum"]) == {
        "matched",
        "allowed_amounts_found",
        "no_match",
        "no_route",
    }


def test_provider_routes_share_canonical_provider_sex_parameter():
    """Keep one provider-sex parameter name and value contract across APIs."""

    spec = load_openapi_document(OPENAPI_PATH)
    for path in (
        "/npi/all",
        "/npi/near/",
        "/pricing/group-plan-providers",
        "/pricing/providers/search-by-procedure",
        "/pricing/providers/by-procedure",
    ):
        parameters = spec["paths"][path]["get"]["parameters"]
        provider_sex_parameter = next(
            parameter_by_field
            for parameter_by_field in parameters
            if parameter_by_field.get("name") == "provider_sex_code"
        )
        assert provider_sex_parameter["in"] == "query"
        assert provider_sex_parameter["schema"]["enum"] == ["M", "F", "U", "X"]
        assert provider_sex_parameter["schema"]["type"] == "string"


def test_openapi_documents_allowed_unverified_location_suppression():
    """Document allowed fallback output suppression without changing filtering."""

    spec = load_openapi_document(OPENAPI_PATH)
    for path in (
        "/pricing/providers/search-by-procedure",
        "/pricing/providers/by-procedure",
    ):
        parameters = spec["paths"][path]["get"]["parameters"]
        unverified_address_parameter = next(
            parameter_by_field
            for parameter_by_field in parameters
            if parameter_by_field.get("name") == "include_unverified_addresses"
        )
        description = " ".join(unverified_address_parameter["description"].split())
        required_phrases = (
            "Allowed-amount fallback never returns",
            "provider address",
            "distance",
            "location filters",
            "apply internally",
            "no-address-binding metadata remains",
        )
        assert all(required_phrase in description for required_phrase in required_phrases)


def test_npi_profile_contract_is_typed_and_address_refresh_is_boolean():
    spec = load_openapi_document(OPENAPI_PATH)
    npi_parameters = spec["paths"]["/npi/id/{npi}"]["get"]["parameters"]
    parameters_by_name = {parameter["name"]: parameter for parameter in npi_parameters}
    schemas = spec["components"]["schemas"]

    assert list(parameter["name"] for parameter in npi_parameters).count("address_key") == 1
    assert parameters_by_name["force_address_update"]["schema"] == {
        "type": "boolean",
        "default": False,
    }
    assert parameters_by_name["include_profile"]["schema"] == {
        "type": "boolean",
        "default": True,
    }
    assert parameters_by_name["include_profile"]["deprecated"] is True
    assert schemas["ProviderDirectoryProfile"]["deprecated"] is True
    assert schemas["ProviderDirectoryProfileEvidence"]["deprecated"] is True
    assert schemas["ProviderDirectoryProfile"]["additionalProperties"] is False
    assert schemas["ProviderDirectoryProfileFact"]["additionalProperties"] is False
    assert schemas["ProviderDirectoryProfileFactEvidence"]["additionalProperties"] is False
    profile_evidence = schemas["NpiRecord"]["properties"]["provider_directory_profile_evidence"]
    assert profile_evidence["$ref"] == ("#/components/schemas/ProviderDirectoryProfileEvidence")


def test_provider_profile_endpoint_documents_compact_and_paged_contracts():
    spec = load_openapi_document(OPENAPI_PATH)
    operation = spec["paths"]["/npi/id/{npi}/profile"]["get"]
    parameters_by_name = {parameter["name"]: parameter for parameter in operation["parameters"]}
    schemas = spec["components"]["schemas"]

    assert {
        "categories",
        "category",
        "debug",
        "limit",
        "offset",
        "generation_id",
        "include_evidence",
        "include_sensitive",
        "include_sources",
    } <= parameters_by_name.keys()
    assert parameters_by_name["category"]["schema"] == {"$ref": "#/components/schemas/ProviderProfileCategory"}
    assert parameters_by_name["limit"]["schema"]["maximum"] == 50
    assert parameters_by_name["generation_id"]["schema"]["pattern"] == ("^[0-9a-f]{64}$")
    assert len(schemas["ProviderProfileCategory"]["enum"]) == 31
    assert "clinical_trials" in schemas["ProviderProfileCategory"]["enum"]
    assert operation["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ProviderProfileResponse"
    }
    assert operation["responses"]["409"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ProviderProfileGenerationConflict"
    }
    assert schemas["ProviderProfileFact"]["required"] == ["type", "display", "value"]
    display_description = schemas["ProviderProfileFact"]["properties"]["display"]["description"]
    assert display_description.startswith("Concise human-readable")
    assert "never contains serialized JSON" in display_description
    assert (
        schemas["ProviderProfileDocument"]["properties"]["composer_version"]["example"]
        == "provider-profile-composer/v7"
    )
    summary = schemas["ProviderProfessionalSummary"]
    assert summary["additionalProperties"] is False
    assert summary["required"] == ["text"]
    assert summary["properties"]["label"]["enum"] == ["Generated professional summary"]
    assert summary["properties"]["authorship"]["enum"] == ["generated_from_structured_source_data"]
    basis_item = summary["properties"]["basis"]["items"]
    assert basis_item["additionalProperties"] is False
    assert basis_item["required"] == ["category", "item_id"]
    document = schemas["ProviderProfileDocument"]
    assert document["required"] == [
        "schema_version",
        "composer_version",
        "npi",
        "generation_id",
        "categories",
    ]
    assert "professional_summary" not in document["required"]
    assert document["properties"]["professional_summary"] == {
        "$ref": "#/components/schemas/ProviderProfessionalSummary"
    }


def test_provider_profile_overview_openapi_contract():
    """Lock the additive ProviderProfileOverview schema on ProviderProfileDocument."""
    spec = load_openapi_document(OPENAPI_PATH)
    schemas = spec["components"]["schemas"]
    document = schemas["ProviderProfileDocument"]
    assert "overview" not in document["required"]
    assert document["properties"]["overview"] == {"$ref": "#/components/schemas/ProviderProfileOverview"}
    overview_schema = schemas["ProviderProfileOverview"]
    assert overview_schema["additionalProperties"] is False
    assert {
        "display_name",
        "credentials",
        "gender",
        "primary_specialty",
        "additional_specialties",
        "board_certified",
        "board_certifications",
        "medical_school",
        "training",
        "hospitals",
        "languages",
        "accepting_new_patients",
        "primary_phone",
        "licenses",
        "medicare_enrolled",
        "years_in_practice",
    } <= set(overview_schema["properties"])
    assert overview_schema["properties"]["accepting_new_patients"]["enum"] == [
        "accepting",
        "existing_only",
        "not_accepting",
        "mixed",
    ]


def test_npi_near_documents_exact_cursor_page_identity():
    spec = load_openapi_document(OPENAPI_PATH)
    operation = spec["paths"]["/npi/near/"]["get"]
    parameter_names = {parameter["name"] for parameter in operation["parameters"]}

    assert {"cursor", "include_total", "provider_sex_code", "specialization", "state"} <= parameter_names
    response_schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
    assert {"$ref": "#/components/schemas/NpiNearPage"} in response_schema["oneOf"]
    page_schema = spec["components"]["schemas"]["NpiNearPage"]
    assert page_schema["required"] == [
        "items",
        "total_count",
        "next_cursor",
        "has_more",
        "result_identity",
    ]
    assert page_schema["properties"]["result_identity"]["example"] == [
        "npi",
        "address_key",
    ]
