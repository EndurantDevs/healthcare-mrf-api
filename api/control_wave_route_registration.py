"""Endpoint registration kept separate from exact-wave request handlers."""

from __future__ import annotations


def _lazy_listener(attr_name: str):
    async def _listener(app, _loop):
        from api import control_wave_routes as routes

        return await getattr(routes, attr_name)(app, _loop)

    _listener.__name__ = attr_name
    _listener.__qualname__ = attr_name
    return _listener


def _lazy_request_handler(attr_name: str):
    async def _handler(request):
        from api import control_wave_routes as routes

        return await getattr(routes, attr_name)(request)

    _handler.__name__ = attr_name
    _handler.__qualname__ = attr_name
    return _handler


def _lazy_wave_handler(attr_name: str):
    async def _handler(request, wave_id):
        from api import control_wave_routes as routes

        return await getattr(routes, attr_name)(request, wave_id)

    _handler.__name__ = attr_name
    _handler.__qualname__ = attr_name
    return _handler


def register_control_wave_routes(blueprint):
    """Register exact-wave endpoints and controller lifecycle hooks."""

    blueprint.listener("before_server_start")(_lazy_listener("control_initialize_ptg_wave_receipt_authority"))
    blueprint.listener("after_server_start")(_lazy_listener("control_start_ptg_wave_controller"))
    blueprint.listener("before_server_stop")(_lazy_listener("control_stop_ptg_wave_controller"))
    blueprint.post("/import-waves")(_lazy_request_handler("control_admit_import_wave"))
    blueprint.get("/import-waves/<wave_id>")(_lazy_wave_handler("control_get_import_wave"))
    blueprint.get("/import-wave-receipt-key-epochs")(_lazy_request_handler("control_get_receipt_key_epochs"))
    blueprint.get("/import-waves/<wave_id>/outcomes")(_lazy_wave_handler("control_get_import_wave_outcomes"))
    blueprint.post("/import-waves/<wave_id>/linkage-ack")(_lazy_wave_handler("control_record_import_wave_linkage"))
    blueprint.get("/import-waves/<wave_id>/proof")(_lazy_wave_handler("control_get_import_wave_proof"))
    blueprint.get("/import-waves/<wave_id>/logical-preclaim-supersession")(
        _lazy_wave_handler("control_get_logical_preclaim_supersession")
    )
    blueprint.get("/import-waves/<wave_id>/admission-rollback-supersession")(
        _lazy_wave_handler("control_get_admission_rollback_supersession")
    )
    blueprint.get("/import-waves/<wave_id>/materialized-preclaim-supersession")(
        _lazy_wave_handler("control_get_materialized_preclaim_supersession")
    )
    blueprint.post("/import-waves/<wave_id>/materialized-preclaim-abandonment")(
        _lazy_wave_handler("control_abandon_materialized_preclaim_wave")
    )
    blueprint.get("/import-waves/<wave_id>/materialized-preclaim-abandonment")(
        _lazy_wave_handler("control_get_materialized_preclaim_abandonment")
    )
    blueprint.get("/import-waves/<wave_id>/v13-post-ready-failure-abandonment")(
        _lazy_wave_handler("control_get_v13_abandonment")
    )
    blueprint.post("/import-waves/<wave_id>/ordinary-terminal-receipts")(
        _lazy_wave_handler("control_issue_ordinary_terminal_receipt")
    )
    return blueprint
