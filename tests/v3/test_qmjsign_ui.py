"""Unit tests for QmjAutoSign V3 UI builders, legacy migration, and contracts."""
from __future__ import annotations

import ast
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import sys
import types
from types import SimpleNamespace as NS


ROOT = Path(__file__).resolve().parents[2]
QMJ_DIR = ROOT / "plugins.v3" / "qmjautosign"


def _walk(nodes):
    for node in nodes:
        if not isinstance(node, dict):
            continue
        yield node
        content = node.get("content")
        if isinstance(content, list):
            yield from _walk(content)


def _load_ui():
    spec = importlib.util.spec_from_file_location("qmj_v3_ui_test", QMJ_DIR / "ui.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _load_plugin_module():
    def _ensure_mod(name: str):
        m = sys.modules.setdefault(name, types.ModuleType(name))
        m.__path__ = []
        return m

    class _Base:
        def __init__(self):
            self._store = {}
            self._other_store = {}
            self._config = None
            self._other_config = {}
            self.messages = []

        def get_data(self, key, plugin_id=None):
            if plugin_id:
                return self._other_store.get(plugin_id, {}).get(key)
            return self._store.get(key)

        def save_data(self, key, value, plugin_id=None):
            if plugin_id:
                self._other_store.setdefault(plugin_id, {})[key] = value
                return
            self._store[key] = value

        def get_config(self, plugin_id=None):
            if plugin_id:
                return self._other_config.get(plugin_id)
            return self._config

        def update_config(self, cfg, plugin_id=None):
            if plugin_id:
                self._other_config[plugin_id] = dict(cfg)
                return True
            self._config = dict(cfg)
            return True

        def post_message(self, **kwargs):
            self.messages.append(kwargs)

    _ensure_mod("app.sdk.config").settings = NS(TZ="Asia/Shanghai")
    _ensure_mod("app.sdk.plugin")._PluginBase = _Base
    _ensure_mod("app.sdk.logging").logger = NS(
        info=lambda *a, **k: None,
        warning=lambda *a, **k: None,
        error=lambda *a, **k: None,
        debug=lambda *a, **k: None,
    )
    _ensure_mod("app.sdk.events").eventmanager = NS(register=lambda _: lambda fn: fn)
    _ensure_mod("app.sdk.events").Event = NS
    _ensure_mod("app.schemas.types").MessageType = NS(SiteMessage="SiteMessage")
    _ensure_mod("app.schemas.types").EventType = NS(PluginAction="PluginAction")

    pkg_name = "v3_qmj_pkg_test"
    for key in list(sys.modules):
        if key == pkg_name or key.startswith(pkg_name + "."):
            del sys.modules[key]
    spec = importlib.util.spec_from_file_location(
        pkg_name,
        QMJ_DIR / "__init__.py",
        submodule_search_locations=[str(QMJ_DIR)],
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[pkg_name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_parse_legacy_long_failure_status():
    ui = _load_ui()
    long_err = (
        "签到失败: 网络超时/异常 (网络请求超时或异常: "
        "HTTPSConnectionPool(host='www.1000qm.vip', port=443): "
        "Max retries exceeded with url: /api/mobile/index.php?version=4&module=login "
        "(Caused by ConnectTimeoutError))"
    )
    parsed = ui.parse_history_record({"date": "2026-12-26 09:00:34", "status": long_err})
    assert parsed["category"] == "failed"
    assert parsed["tone"] == "error"
    assert parsed["badge_label"] == "网络超时"
    assert len(parsed["badge_label"]) <= 6
    assert "HTTPSConnectionPool" in parsed["detail"]
    assert parsed["has_detail"] is True


def test_page_view_replaces_vtable_and_handles_112_records():
    ui = _load_ui()
    history = [
        {
            "date": f"2026-12-{day:02d} 08:00:00",
            "status": "签到成功",
            "coins_gain": "5",
            "prestige_gain": "1",
            "message": "恭喜您签到成功",
        }
        for day in range(1, 29)
    ] * 4
    history.append(
        {
            "date": "2026-12-26 09:00:34",
            "status": "签到失败: 网络超时/异常 (HTTPSConnectionPool(host='www.1000qm.vip', port=443): Max retries exceeded)",
        }
    )
    overview = {
        "coins_total": "3057",
        "prestige_total": "210",
        "contribution_total": "0",
        "books_total": "0",
        "credits_total": "216",
    }
    page = ui.build_page_view(
        history,
        overview,
        enabled=True,
        cron="0 8 * * *",
        history_days=30,
        now=datetime(2026, 12, 26, 23, 30, 0),
    )
    nodes = list(_walk(page))
    # Never regress back to VTable or VChip-wrapped errors.
    assert not any(n.get("component") == "VTable" for n in nodes)
    assert not any(n.get("component") == "VChip" for n in nodes)

    items = [n for n in nodes if (n.get("props") or {}).get("class") == "qmj-item"]
    assert len(items) == ui.MAX_VISIBLE_HISTORY

    refresh = next(n for n in nodes if n.get("component") == "VBtn" and n.get("text") == "刷新")
    assert refresh["events"]["click"] == {"api": "plugin/page/QmjAutoSign", "method": "GET"}

    serialized = json.dumps(page, ensure_ascii=False)
    assert "今日已签到" in serialized
    assert "3057" in serialized and "210" in serialized and "216" in serialized
    assert f"共 {len(history)} 条 · 显示最近 {ui.MAX_VISIBLE_HISTORY} 条" in serialized


def test_page_view_empty_state():
    ui = _load_ui()
    page = ui.build_page_view([], {}, enabled=False, cron="0 8 * * *")
    serialized = json.dumps(page, ensure_ascii=False)
    assert "暂无签到历史" in serialized
    assert "暂无财富数据" in serialized


def test_config_form_fields_and_formrender_safety():
    ui = _load_ui()
    questions = [{"title": "无安全提问", "value": "0"}]
    form, defaults = ui.build_config_form(questions)
    expected_keys = {
        "enabled", "notify", "onlyonce", "draw_prestige", "username", "password",
        "questionid", "answer", "cookie", "proxy", "timeout", "cron",
        "max_retries", "retry_interval", "history_days", "clear_history",
    }
    assert set(defaults) == expected_keys

    nodes = list(_walk(form))
    bound_models = set()
    password_node = None
    for node in nodes:
        props = node.get("props") or {}
        if "model" in props:
            bound_models.add(props["model"])
            if props["model"] == "password":
                password_node = node
        # Guard against FormRender.vue's `typeof value === 'string' && value in model` rule.
        for key, value in props.items():
            if key in ("model", "v-model", "modelvalue") or key.startswith(("model:", "v-model:")):
                continue
            if isinstance(value, str):
                assert value not in defaults, f"Prop {key}={value!r} collides with FormRender model key"

    assert bound_models == expected_keys
    assert password_node is not None
    assert password_node["props"]["type"] == "{{ 'password' }}"


def test_plugin_version_manifest_and_contract():
    plugin_mod = _load_plugin_module()
    assert not hasattr(plugin_mod, "QmjSign")
    plugin = plugin_mod.QmjAutoSign()
    assert plugin.plugin_version == "3.2.0"
    assert plugin.plugin_name == "阡陌居自动签到"
    assert plugin.plugin_config_prefix == "qmjautosign_"

    cmds = {c["cmd"] for c in plugin.get_command()}
    assert cmds == {"/qmjautosign_sign", "/qmjautosign_clear"}

    form, defaults = plugin.get_form()
    assert form and defaults

    plugin.save_data("sign_history", [{"date": "2026-12-26 08:00:00", "status": "签到成功", "coins_gain": "5"}])
    plugin.save_data("last_credits_overview", {"coins_total": "100", "prestige_total": "10"})
    page = plugin.get_page()
    assert page and "100" in json.dumps(page, ensure_ascii=False)

    api_routes = plugin.get_api()
    assert api_routes[0]["path"] == "/clear_history"
    res = plugin.clear_history_api()
    assert res.code == 0 and plugin.get_data("sign_history") == []

    # Check manifest version sync across package.v3.json and plugins.v3/qmjautosign/package.json.
    for manifest_path in (ROOT / "package.v3.json", QMJ_DIR / "package.json"):
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert "qmjsign" not in data
        assert data["QmjAutoSign"]["version"] == plugin.plugin_version
        assert data["QmjAutoSign"]["name"] == plugin.plugin_name
        assert data["QmjAutoSign"]["v3"] is True and data["QmjAutoSign"]["v2"] is False
        assert data["QmjAutoSign"]["system_version"].startswith(">=3.1.0")

    # Syntax check both V3 and V2 python files.
    for py_file in (
        QMJ_DIR / "__init__.py",
        QMJ_DIR / "ui.py",
        ROOT / "plugins.v2" / "qmjautosign" / "__init__.py",
    ):
        ast.parse(py_file.read_text(encoding="utf-8"))


def test_one_time_auto_migration_from_legacy_qmjsign():
    plugin_mod = _load_plugin_module()
    plugin = plugin_mod.QmjAutoSign()
    plugin._other_store["qmjsign"] = {
        "sign_history": [{"date": "2026-12-26 08:00:00", "status": "签到成功", "coins_gain": "5"}],
        "last_credits_overview": {"coins_total": "3057", "prestige_total": "210"},
        "last_sign_date": "2026-12-26 08:00:00",
    }
    plugin._other_config["qmjsign"] = {
        "enabled": True,
        "username": "alice",
        "password": "secret",
        "cookie": "flo1_2132_auth=abc",
        "cron": "15 8 * * *",
        "draw_prestige": True,
        "onlyonce": True,
        "clear_history": True,
    }

    # Fresh install initializes with empty config -> should migrate once and clear one-shot flags.
    plugin.init_plugin(None)
    assert plugin.get_data("migrated_from_qmjsign") is True
    assert len(plugin.get_data("sign_history")) == 1
    assert plugin.get_data("last_credits_overview")["coins_total"] == "3057"
    assert plugin.get_data("last_sign_date") == "2026-12-26 08:00:00"
    assert plugin._enabled is True
    assert plugin._username == "alice"
    assert plugin._cookie == "flo1_2132_auth=abc"
    assert plugin._cron == "15 8 * * *"
    assert plugin._draw_prestige_enabled is True
    assert plugin._config["onlyonce"] is False
    assert plugin._config["clear_history"] is False
    assert plugin.get_service()[0]["id"] == "QmjAutoSign"

    # Subsequent clear_history + reload must NOT re-import legacy qmjsign history.
    plugin.init_plugin({**plugin._config, "clear_history": True})
    assert plugin.get_data("sign_history") == []
    plugin.init_plugin({**plugin._config, "clear_history": False})
    assert plugin.get_data("sign_history") == []
    plugin.stop_service()
