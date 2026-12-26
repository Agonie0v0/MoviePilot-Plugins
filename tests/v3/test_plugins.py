import ast
import json
import threading
import time
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from .support import Harness, REFERENCE, ROOT, load_plugin, module, selected


@pytest.fixture
def h(tmp_path):
    assert (REFERENCE / "version.py").is_file(), "Set MP_V3_REFERENCE to pinned MoviePilot V3 source"
    value = Harness(tmp_path)
    try:
        yield value
    finally:
        value.api.block_release.set()
        value.close()


@pytest.fixture
def task(h, tmp_path):
    path = tmp_path / "Film.mkv"
    path.write_bytes(b"test media content")
    return h.task(path)


def stage(h, task):
    row = h.enter(task)
    h.api.hit = True
    h.engine.execute(h.engine.store.claim())
    return h.engine.store.get(row["id"])


def test_install_preflight_failure_stays_disabled_and_can_be_retried(h):
    plugin = h.plugin.P115InstantWait()
    plugin.get_data_path = lambda: h.directory
    h.engine.stop()
    with patch.object(h.Chain, "_TransferChain__execute_host_transfer_plan", lambda self, task: None):
        plugin.init_plugin({"enabled": True})
    assert plugin._error and not plugin.get_state()
    assert plugin._engine is None
    plugin.init_plugin({"enabled": True})
    h.engine = plugin._engine
    assert plugin.get_state() and not plugin._error


def test_wait_failure_then_same_history_success(h, task):
    row = h.enter(task)
    assert row["ready"] and row["history_id"]
    assert not h.history.get(row["history_id"]).status
    assert h.api.inits == 0 and h.finish_calls == []
    h.engine.execute(h.engine.store.claim())
    assert h.engine.store.get(row["id"])["state"] == "waiting"
    assert not h.history.get(row["history_id"]).status
    h.api.hit = True
    h.engine.store.update(row["id"], next_at=0)
    h.engine.execute(h.engine.store.claim())
    assert h.engine.store.get(row["id"])["state"] == "finalizing"
    assert h.requests == [row["history_id"]]
    assert not h.history.get(row["history_id"]).status
    h.Chain()._TransferChain__handle_transfer(task)
    final = h.engine.store.get(row["id"])
    assert final["state"] == "completed"
    history = h.history.get(row["history_id"])
    assert history.status and history.transfer_task_id is None  # Real V3 removes success mapping.
    assert history.id == row["history_id"]
    assert h.finish_calls == [task.admission_task_id]
    assert Path(task.fileitem.path).exists()
    assert h.api.get_item("/library/Film.mkv").fileid == "123"


@pytest.mark.parametrize("mode,failure", [("copy", "lookup"), ("move", "callback")])
def test_finalization_recovers_metadata_change_new_id_and_temporary_failure(h, task, mode, failure):
    import os
    task.plan_checkpoint.resolved_transfer_type = mode
    row = stage(h, task)
    source = Path(task.fileitem.path)
    stat = source.stat()
    if mode == "copy":
        os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
    h.api.files["999"] = h.api.files.pop("123").model_copy(update={"fileid": "999"})
    h.api.hashes["999"] = h.api.hashes["123"]
    target, method = (h.api, "raw_path") if failure == "lookup" else (h.engine, "verify_result")
    with patch.object(target, method, side_effect=h.remote.RetryLater("查询超时")):
        for attempt in range(h.engine.config["max_retries"] + 1):
            if failure == "callback":
                with pytest.raises(h.remote.RetryLater):
                    h.Chain()._TransferChain__handle_transfer(task)
            else:
                h.Chain()._TransferChain__handle_transfer(task)
            expected = "finalizing" if attempt < h.engine.config["max_retries"] else "paused"
            assert h.engine.store.get(row["id"])["state"] == expected
    assert not h.history.get(row["history_id"]).status
    h.engine.control(row["id"], "resume")
    h.engine.execute(h.engine.store.claim())
    assert h.engine.store.get(row["id"])["state"] == "finalizing"
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.history.get(row["history_id"]).status
    assert h.api.inits == 1
    assert source.exists() == (mode == "copy")


def test_temporary_upload_failure_resumes_saved_session_with_bounded_retries(h, task):
    row = h.enter(task)
    h.engine.control(row["id"], "upload")
    def interrupted(path, folder, hashes, init, data, checkpoint):
        data["upload_session"] = {"upload_id": "saved", "parts": [1]}
        checkpoint()
        raise h.remote.RetryLater("连接中断")
    with patch.object(h.api, "upload", side_effect=interrupted):
        for attempt in range(h.engine.config["max_retries"] + 1):
            h.engine.execute(h.engine.store.claim(now=time.time() + 9999, manual=True))
            expected = "upload_queued" if attempt < h.engine.config["max_retries"] else "paused"
            assert h.engine.store.get(row["id"])["state"] == expected
    h.engine.control(row["id"], "upload")
    h.engine.execute(h.engine.store.claim(manual=True))
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert Path(task.fileitem.path).exists()


@pytest.mark.parametrize("source,target", [(False, False), (True, False), (False, True), (True, True)])
def test_builtin_storage_selection_accepts_none_and_instances(h, task, source, target):
    h.source_oper = h.Local() if source else None
    h.target_oper = h.U115() if target else None
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.history.get(row["history_id"]).status


@pytest.mark.parametrize("side", ["source_oper", "target_oper"])
@pytest.mark.parametrize("falsy", [False, True])
def test_foreign_storage_is_rejected_before_queue_or_upload(h, task, side, falsy):
    class Foreign:
        def __bool__(self):
            return not falsy
    setattr(h, side, Foreign())
    success, message = h.Chain()._TransferChain__handle_transfer(task)
    assert not success and "其他插件已接管存储" in message
    assert h.engine.store.all() == []
    assert h.api.inits == h.api.uploads == 0 and h.api.deletes == []
    assert Path(task.fileitem.path).exists()


def test_v32_move_checks_materialized_target_before_deleting_source(h, task):
    if not hasattr(h.Handler, "_TransHandler__assert_file_identity"):
        pytest.skip("V3.1 predates native move identity checks")
    task.plan_checkpoint.resolved_transfer_type = "move"
    row = stage(h, task)
    run = task.runner.run
    def replace_before_delete(**kwargs):
        if kwargs["kind"] == "delete_move_source":
            h.api.files.clear()
            h.api.files["999"] = h.FileItem(storage="u115", type="file", fileid="999",
                path="/library/Film.mkv", size=Path(task.fileitem.path).stat().st_size)
        return run(**kwargs)
    task.runner.run = replace_before_delete
    with pytest.raises(h.execution.TransferExecutionConflictError):
        h.Chain()._TransferChain__handle_transfer(task)
    assert Path(task.fileitem.path).exists()
    assert not h.history.get(row["history_id"]).status
    assert h.engine.store.get(row["id"])["state"] == "finalizing"


@pytest.mark.parametrize("kind", ["stage", "backup"])
def test_v32_existing_overwrite_artifact_pauses_without_side_effects(h, task, kind):
    build_paths = getattr(h.execution, "build_transfer_overwrite_paths", None)
    if build_paths is None:
        pytest.skip("V3.1 predates staged overwrite")
    paths = build_paths(source=task.plan_checkpoint.planning_input.source_fileitem,
        target_storage="u115", target_path="/library/Film.mkv", transfer_type="copy")
    h.api.files["999"] = h.FileItem(storage="u115", type="file", fileid="999", path="/library/Film.mkv", size=1)
    h.api.files["888"] = h.FileItem(storage="u115", type="file", fileid="888",
        path=paths[kind == "backup"], size=1)
    row = h.enter(task)
    assert row["state"] == "paused"
    assert h.api.inits == h.api.uploads == 0 and h.api.deletes == h.api.moves == []
    assert set(h.api.files) == {"999", "888"} and Path(task.fileitem.path).exists()




def test_history_cleanup_keeps_v3_native_history_and_remote_file(h, task):
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    result = h.engine.store.clear_history(keys=[row["id"]])
    assert result["deleted"] == 1
    assert h.engine.store.get(row["id"]) is None
    assert h.history.get(row["history_id"]).status
    assert h.api.get_item("/library/Film.mkv").fileid == "123"


@pytest.mark.parametrize("mode", ["copy", "move"])
def test_native_finalization_and_replay_receipts(h, task, mode):
    task.plan_checkpoint.resolved_transfer_type = mode
    row = stage(h, task)
    original = h.Chain._TransferChain__default_callback
    with patch.object(h.Chain, "_TransferChain__default_callback", side_effect=RuntimeError("lost settlement response")):
        with pytest.raises(RuntimeError):
            h.Chain()._TransferChain__handle_transfer(task)
    assert Path(task.fileitem.path).exists() == (mode == "copy")
    assert h.engine.store.get(row["id"])["state"] == "finalizing"
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.api.inits == 1 and h.api.uploads == 0


@pytest.mark.parametrize("action", ["manual", "upload"])
@pytest.mark.parametrize("limit", ["count", "time"])
def test_limits_and_notifications(h, task, action, limit):
    h.engine.config.update(max_retries=0, limit_action=action)
    notices = []
    h.engine.notify = lambda title, text, **kw: notices.append(title)
    row = h.enter(task)
    if limit == "time":
        data = row["payload"]
        data["wait_since"] = time.time() - 7200
        h.engine.config.update(max_wait_hours=1, max_retries=10)
        h.engine.store.update(row["id"], payload=data)
    h.engine.execute(h.engine.store.claim())
    saved = h.engine.store.get(row["id"])
    assert saved["state"] == ("paused" if action == "manual" else "upload_queued")
    assert len(notices) == 1 and not h.history.get(row["history_id"]).status
    if action == "upload":
        h.engine.execute(h.engine.store.claim(manual=True))
        assert h.api.uploads == 1
        h.Chain()._TransferChain__handle_transfer(task)
        assert h.history.get(row["history_id"]).status


def test_any_waiting_task_force_upload_and_batch_dedup(h, task):
    row = h.enter(task)
    result = h.engine.control_many([row["id"], row["id"], "missing"], "upload")
    assert (result["accepted"], result["skipped"]) == (1, 1)
    assert h.engine.store.claim() is None
    h.engine.execute(h.engine.store.claim(manual=True))
    assert h.api.uploads == 1
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"


def test_upload_does_not_block_other_native_tasks(h, task, tmp_path):
    row = h.enter(task)
    h.engine.control(row["id"], "upload")
    h.api.block = True
    worker = threading.Thread(target=h.engine.execute, args=(h.engine.store.claim(manual=True),))
    worker.start()
    assert h.api.block_entered.wait(3)
    try:
        path = tmp_path / "Other.mkv"
        path.write_bytes(b"another media")
        other = h.task(path)
        start = time.monotonic()
        second = h.enter(other)
        assert time.monotonic() - start < 1
        assert second["ready"] and second["history_id"] != row["history_id"]
        assert not h.history.get(second["history_id"]).status
    finally:
        h.api.block_release.set()
        worker.join(3)
    assert not worker.is_alive()


def test_old_target_cleanup_follows_native_plan_without_backup(h, task):
    old = h.FileItem(storage="u115", type="file", path="/library/Old.mkv", fileid="999", name="Old.mkv", size=2)
    h.api.files["999"] = old
    task.plan_checkpoint.planning_input.options["cleanup_dest_fileitem"] = old.model_dump(mode="json")
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    assert "999" not in h.api.files
    assert h.api.deletes == ["999"]
    assert h.history.get(row["history_id"]).status
    assert h.engine.store.get(row["id"])["state"] == "completed"


@pytest.mark.parametrize("mode", ["copy", "move"])
def test_existing_final_file_uses_native_always_overwrite(h, task, mode):
    task.plan_checkpoint.resolved_transfer_type = mode
    h.api.files["999"] = h.FileItem(storage="u115", type="file", path="/library/Film.mkv", fileid="999", name="Film.mkv", size=2)
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.history.get(row["history_id"]).status
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.api.inits == 1 and h.api.uploads == 0
    assert "999" not in h.api.files
    assert h.api.moves == []
    assert Path(task.fileitem.path).exists() == (mode == "copy")


@pytest.mark.parametrize("mode,size,allowed", [("never", 1, False), ("size", 1, True),
                                               ("size", 18, False), ("size", 40, False)])
def test_native_overwrite_policies_keep_host_decision(h, task, mode, size, allowed):
    task.plan_checkpoint.overwrite_mode = mode
    h.api.files["999"] = h.FileItem(storage="u115", type="file", fileid="999",
                                   path="/library/Film.mkv", name="Film.mkv", size=size)
    row = h.enter(task)
    assert h.api.deletes == [] and h.api.inits == 0
    assert Path(task.fileitem.path).exists()
    if allowed:
        h.api.hit = True
        h.engine.execute(h.engine.store.claim())
        h.Chain()._TransferChain__handle_transfer(task)
        assert h.history.get(row["history_id"]).status
        assert h.api.deletes == ["999"]
    else:
        assert h.engine.store.get(row["id"])["state"] == "failed"
        assert not h.history.get(row["history_id"]).status
        assert "999" in h.api.files
    assert h.api.moves == []


def test_native_latest_deletes_video_versions_but_keeps_nfo(h, task):
    task.plan_checkpoint.overwrite_mode = "latest"
    h.api.files["999"] = h.FileItem(storage="u115", type="file", fileid="999",
        path="/library/Film.Old.mkv", name="Film.Old.mkv", extension="mkv", size=10)
    h.api.files["998"] = h.FileItem(storage="u115", type="file", fileid="998",
        path="/library/Film.nfo", name="Film.nfo", extension="nfo", size=1)
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.api.deletes == ["999"]
    assert "998" in h.api.files
    assert h.api.moves == []


def test_native_overwrite_event_veto_is_preserved(h, task):
    h.api.files["999"] = h.FileItem(storage="u115", type="file", fileid="999",
        path="/library/Film.mkv", name="Film.mkv", size=1)
    events = h.Handler._TransHandler__resolve_overwrite.__globals__["eventmanager"]
    original = events.send_event
    def veto(kind, data):
        if getattr(kind, "name", "") == "TransferOverwriteCheck":
            data.overwrite, data.source_size, data.target_size = False, None, None
            data.source, data.reason = "test", "native event veto"
            return NS(event_data=data)
        return original(kind, data)
    with patch.object(events, "send_event", side_effect=veto):
        row = h.enter(task)
    assert h.engine.store.get(row["id"])["state"] == "failed"
    assert h.api.inits == 0 and h.api.deletes == []
    assert "999" in h.api.files


def test_existing_native_plan_is_not_recomputed_after_uncertain_upload(h, task):
    row = h.enter(task)
    data = row["payload"]
    data.update(write_intent=True, remote_id="123")
    h.engine.store.update(row["id"], payload=data)
    h.api.files["123"] = h.FileItem(storage="u115", type="file", fileid="123", path="/library/Film.mkv", size=18)
    h.Chain()._TransferChain__handle_transfer(task)
    current = h.engine.store.get(row["id"])
    assert current["payload"]["native_deletions"] == []
    assert h.api.deletes == []
    h.engine.execute(h.engine.store.claim())
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"


def test_direct_upload_finalization_creates_no_temporary_paths_or_moves(h, task):
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.api.moves == []
    assert all(".mp115-" not in path for path in h.api.folders)
    assert h.api.files["123"].path == "/library/Film.mkv"


def test_old_v3_staged_queue_cannot_resume_or_create_folders(h, task):
    row = h.enter(task)
    data = row["payload"]
    data.pop("layout")
    data["stage_path"] = "/library/.mp115-staging/old/Film.mkv"
    h.engine.store.update(row["id"], payload=data, state="finalizing")
    h.engine.restore()
    assert h.engine.store.get(row["id"])["state"] == "paused"
    for action in ("resume", "upload"):
        with pytest.raises(ValueError):
            h.engine.control(row["id"], action)
    assert h.api.folders == []
    h.engine.control(row["id"], "cancel")
    assert h.engine.store.get(row["id"])["payload"] == data


def test_source_change_pauses_without_upload_or_success(h, task):
    row = h.enter(task)
    Path(task.fileitem.path).write_bytes(b"changed")
    h.engine.config["limit_action"] = "upload"
    h.engine.execute(h.engine.store.claim())
    assert h.engine.store.get(row["id"])["state"] == "paused"
    assert h.api.inits == h.api.uploads == 0
    assert not h.history.get(row["history_id"]).status


def test_directory_cleanup_is_refused_before_staging(h, task):
    task.plan_checkpoint.planning_input.options["cleanup_dest_fileitem"] = dict(storage="u115", type="dir", path="/library/old")
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.all() == [] and h.api.inits == 0


def test_finalizing_manual_control_is_fenced(h, task):
    row = stage(h, task)
    for action in ("upload", "resume", "pause", "cancel"):
        with pytest.raises(ValueError):
            h.engine.control(row["id"], action)


def test_legacy_queue_preserved_and_blocked(h, task):
    row = h.enter(task)
    data = row["payload"]
    del data["host_generation"]
    h.engine.store.update(row["id"], payload=data, state="upload_queued")
    h.engine.restore()
    assert h.engine.store.get(row["id"])["state"] == "paused"
    with pytest.raises(ValueError):
        h.engine.control(row["id"], "upload")
    h.engine.control(row["id"], "cancel")
    assert h.engine.store.get(row["id"])["payload"] == data


def test_restart_reconcile_success_same_id(h, task):
    row = stage(h, task)
    h.Chain()._TransferChain__handle_transfer(task)
    h.engine.store.update(row["id"], state="finalizing")
    h.engine.restore()
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.api.inits == 1


def test_native_manual_review_stops_finalize_poll(h, task):
    row = stage(h, task)
    h.engine.store.update(row["id"], next_at=0)
    h.engine.chain.transfer_execution_repository.get_snapshot = lambda **kw: NS(state="manual_review")
    h.engine.poll_finalizing()
    assert h.engine.store.get(row["id"])["state"] == "paused"


def test_uninstall_restores_inherited_native_gate(h, task):
    original = h.engine.patches[0][2]
    h.enter(task)
    h.engine.stop()
    assert h.Chain._TransferChain__execute_host_transfer_plan is original
    assert "_TransferChain__execute_host_transfer_plan" not in h.Chain.__dict__
    assert h.finish_calls == [task.admission_task_id]


def test_reloaded_entry_shares_engine_and_ignores_old_instance_stop(h):
    old = h.plugin.P115InstantWait()
    old._registered_plugin = Mock(return_value=None)
    old._engine = h.engine
    old._runtime.owner = old
    p = load_plugin("p115instantwait")
    # This test exercises entry reload; use the already isolated V3 host adapter.
    p.InstantWaitEngine = h.bridge.InstantWaitEngine
    new = p.P115InstantWait()
    new.get_data_path = lambda: h.directory
    new.init_plugin({"enabled": True})
    h.engine = new._engine
    old.stop_service()
    assert old._engine is new._engine
    assert old.get_state() and not new._error
    assert h.engine.patches


def test_cached_old_handler_delegates_after_hooks_are_removed(h):
    old = h.engine.chain._TransferChain__handle_transfer
    h.engine.stop()
    with patch.object(h.Chain, "_TransferChain__handle_transfer", return_value=(False, "current")) as current:
        assert old("task") == (False, "current")
    current.assert_called_once_with(h.engine.chain, "task", None)


def test_update_waits_for_real_native_callback_then_restarts_automatically(h, task):
    old = h.plugin.P115InstantWait()
    old._registered_plugin = Mock(return_value=None)
    old._engine = h.engine
    old._runtime.owner = old
    new = h.plugin.P115InstantWait()
    new.get_data_path = lambda: h.directory
    entered, release = threading.Event(), threading.Event()

    def callback(task, info):
        entered.set()
        release.wait(3)
        return info.success, info.message

    thread = threading.Thread(target=h.engine.chain._TransferChain__handle_transfer,
                              args=(task, callback))
    thread.start()
    try:
        assert entered.wait(3)
        previous = h.engine
        assert previous.native_active == 1
        assert previous.stop(timeout=0) is False
        assert previous.patches
        new.init_plugin({"enabled": True, "max_retries": 7})
        assert new._notice and not new.get_state()
        waiter = new._runtime.thread
        release.set()
        thread.join(3)
        waiter.join(3)
        assert not waiter.is_alive()
        assert not thread.is_alive() and not previous.patches
        h.engine = new._engine
        assert old.get_state() and h.engine.config["max_retries"] == 7
        assert not new._notice and not new._error
        old.stop_service()
        assert new.get_state()
    finally:
        release.set()
        thread.join(3)


def test_api_response_models_preserve_reads_and_wrap_page_actions(h, task):
    row = h.enter(task)
    plugin = h.plugin.P115InstantWait()
    plugin._engine = h.engine
    app = FastAPI()
    for route in plugin.get_api():
        app.add_api_route(route["path"], route["endpoint"], methods=route["methods"], response_model=route["response_model"])
    client = TestClient(app)
    record = client.get("/tasks").json()[0]
    assert record["history_id"] == row["history_id"]
    assert record["created"] == row["created"] and record["updated"] == row["updated"]
    assert record["transfer_method"] == "unknown" and record["result_message"]
    data = row["payload"]
    data["instant_confirmed"] = True
    h.engine.store.update(row["id"], state="completed", payload=data)
    assert "触发秒传成功" in client.get("/tasks").json()[0]["result_message"]
    h.engine.store.update(row["id"], state="waiting")
    assert client.post(f"/tasks/{row['id']}/upload").json() == {
        "success": True, "message": "", "data": {"state": "upload_queued"}}
    assert "size" in record and "upload_progress" in record

    assert client.post("/form/tasks/pause", json={"keys": [row["id"]]}).json()["data"]["accepted"] == 1
    h.engine.store.update(row["id"], state="completed", payload=data)
    clear_res = client.post("/form/history/clear", json={"mode": "selected", "keys": [row["id"]]}).json()
    assert clear_res["success"] is True and clear_res["data"]["deleted"] == 1
    assert client.post("/form/history/clear", json={"mode": "filtered", "states": ["completed"], "days": 0.5}).status_code == 400
    with patch.object(h.remote, "_COOLDOWN_UNTIL", time.time() + 600):
        assert "115 访问风控冷却中" in json.dumps(plugin.get_page(), ensure_ascii=False)


def test_page_actions_satisfy_native_client_and_reload_current_state(h, task):
    row = h.enter(task)
    plugin = h.plugin.P115InstantWait()
    plugin._engine = h.engine
    app = FastAPI()
    for route in plugin.get_api():
        app.add_api_route(route["path"], route["endpoint"], methods=route["methods"], response_model=route["response_model"])
    client = TestClient(app)

    def walk(nodes):
        for node in nodes:
            yield node
            yield from walk(node.get("content", []))

    def click(action):
        event = next(n["events"]["click"] for n in walk(plugin.get_page())
                     if n.get("events", {}).get("click", {}).get("api", "").endswith(action))
        path = event["api"].removeprefix("plugin/P115InstantWait")
        res = client.request(event["method"], path, json=event.get("params", {}))
        assert res.status_code == 200
        result = res.json()
        # PageRender uses the host data client, whose isApiResponse() requires
        # exactly these three fields before it emits the page reload event.
        assert set(result) == {"success", "message", "data"}
        assert result["success"] is True and isinstance(result["message"], str)
        return result["data"]

    h.engine.store.update(row["id"], state="paused")
    assert click("/resume")["state"] == "waiting"
    assert client.get("/tasks").json()[0]["state"] == "waiting"
    assert not any(n.get("text") == "继续等待" for n in walk(plugin.get_page()))
    assert click("/pause")["state"] == "paused"
    # Batch responses need the same envelope, including partial acceptance.
    h.engine.control_many = Mock(return_value=dict(action="resume", at="now", accepted=1,
        skipped=1, failed=0, items=[]))
    result = click("/batch/resume")
    assert result["accepted"] == result["skipped"] == 1
    assert plugin.get_data("last_batch_result") == {k: v for k, v in result.items() if k != "notice"}
    assert click("/upload")["state"] == "upload_queued"
    assert click("/cancel")["state"] == "cancelled"
    refresh = next(n for n in walk(plugin.get_page()) if n.get("text") == "刷新")
    assert refresh["events"]["click"] == {"api": "plugin/page/P115InstantWait", "method": "GET"}
    h.engine.store.update(row["id"], state="running")
    assert client.post(f"/tasks/{row['id']}/pause").status_code == 409


def test_full_history_search_preview_and_finalizing_are_consistent(h, task):
    row = h.enter(task)
    h.engine.store.update(row["id"], state="finalizing")
    for i in range(251):
        payload = {**row["payload"], "instant_confirmed": True}
        old, _ = h.engine.store.enqueue(f"/old-record-{i:03}.mkv", payload)
        h.engine.store.update(old["id"], state="completed")
    plugin = h.plugin.P115InstantWait()
    plugin._engine = h.engine
    app = FastAPI()
    for route in plugin.get_api():
        assert route["auth"] == "bear" and route["response_model"]
        app.add_api_route(route["path"], route["endpoint"], methods=route["methods"], response_model=route["response_model"])
    client = TestClient(app)
    assert len(client.get("/tasks").json()) == 50
    result = client.get("/records", params={"scope": "history", "query": "old-record-000"}).json()
    assert result["total"] == 1 and len(result["items"]) == 1
    last = client.get("/records", params={"scope": "history", "page": 6}).json()
    assert (last["total"], last["pages"], len(last["items"])) == (251, 6, 1)
    finalizing = client.get("/records", params={"scope": "tasks", "state": "finalizing"}).json()
    assert finalizing["total"] == 1 and finalizing["items"][0]["props"]["disabled"]
    assert client.post(f"/tasks/{row['id']}/cancel").status_code == 409
    assert client.post("/batch/upload", json={"keys": [row["id"]]}).json()["data"]["skipped"] == 1
    assert h.engine.store.clear_history(keys=[row["id"]])["skipped"] == 1
    rows, summary = h.engine.store.dashboard()
    assert len(rows) == 51 and summary["total"] == 252
    assert row["id"] in {item["id"] for item in rows}
    assert summary["states"]["finalizing"] == 1 and summary["methods"]["instant"] == 251
    form, model = plugin.get_form()
    assert form and model["_records_history_total"] == 251
    assert len(model["_records_history_items"]) == 50
    assert plugin.get_page()
    ui = __import__(h.plugin.__name__ + ".ui", fromlist=["ui"])
    record = h.plugin.task_record(h.engine.store.get(row["id"]))
    assert ui.categories(record) == "transfer"
    assert "V3 回写" in ui.schedule_summary(record, True, time.time())[1]


def test_qmj_import_form_history_api_and_message_type(h):
    p = load_plugin("qmjsign")
    plugin = p.qmjsign()
    form, defaults = plugin.get_form()
    assert form and defaults
    plugin.save_data("sign_history", [{"date": "2026-10-04"}])
    route = plugin.get_api()[0]
    app = FastAPI()
    app.add_api_route(route["path"], route["endpoint"], methods=route["methods"], response_model=route["response_model"])
    response = TestClient(app).post("/clear_history").json()
    assert response["code"] == 0 and "message" in response and "data" not in response
    assert plugin.get_data("sign_history") == []
    assert p.NotificationType.SiteMessage.value
    plugin.stop_service()


@pytest.mark.parametrize("confirmed", [True, False])
def test_cleanup_only_counts_confirmed_deletion_and_stop(h, tmp_path, confirmed):
    p = load_plugin("autocleanunlinkedseed")
    plugin = p.autocleanunlinkedseed()
    plugin._stop_event = threading.Event()
    plugin._notify = True
    path = tmp_path / "unlinked.mkv"
    path.write_bytes(b"video")
    torrent = NS(progress=1, content_path=str(path), hash="abc", name="Film", size=5, tags="allowed")
    downloader = NS(get_torrents=lambda: ([torrent], None), delete_torrents=Mock(return_value=confirmed))
    plugin.downloader_helper = NS(get_services=lambda: {"qb": NS(name="qb", instance=downloader)},
                                  is_downloader=lambda **kw: kw["service_type"] == "qbittorrent")
    plugin.clean_unlinked_seeds()
    downloader.delete_torrents.assert_called_once_with(delete_file=True, ids="abc")
    assert len(plugin.messages) == int(confirmed)
    plugin.stop_service()
    plugin.clean_unlinked_seeds()
    assert downloader.delete_torrents.call_count == 1
    assert plugin.get_form()[0] and plugin.get_api() == [] and plugin.get_page() == []


def test_sdk_exports_and_api_signatures_exist_in_pinned_host(h):
    # Import ports are mocked above; check every SDK import against real exports.
    for plugin_id in ("p115instantwait", "qmjsign", "autocleanunlinkedseed"):
        tree = ast.parse((ROOT / "plugins.v3" / plugin_id / "__init__.py").read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module.startswith("app.sdk"):
                path = REFERENCE / (node.module.replace(".", "/") + ".py")
                if not path.exists():
                    path = path.with_suffix("") / "__init__.py"
                source = path.read_text(encoding="utf-8")
                for name in node.names:
                    assert re_name(name.name, source), (path, name.name)


@pytest.mark.parametrize("visible", ["exact", "other", "missing"])
def test_real_native_started_step_requires_exact_cloud_evidence(h, task, visible):
    row = stage(h, task)
    data = row["payload"]
    data["hashes"] = h.engine.store.get(row["id"])["payload"]["hashes"]
    if visible == "missing":
        h.api.files.clear()
    elif visible == "other":
        h.api.files.clear()
        h.api.files["999"] = h.FileItem(storage="u115", type="file", path="/library/Film.mkv", fileid="999", size=18)
    ns = {**vars(h.execution), "__name__": "v3_native_runner", "time": time}
    selected("app/chain/transfer/execution.py",
             {"_DurableTransferStepRunner", "_TransferManualReviewRequired", "_TransferRetryDeferred", "_TransferRetryExhausted"}, ns)
    runner = ns["_DurableTransferStepRunner"].__new__(ns["_DurableTransferStepRunner"])
    runner._task_id, runner._lease_token = task.admission_task_id, "test-lease"
    runner._checkpoint_fingerprint, runner._ordinal, runner._operation_ids = "frozen-plan", 0, []
    step = NS(state=h.execution.TransferStepState.STARTED, operation_id="stable-step", result=None)
    runner._command = Mock()
    runner._command.prepare.return_value = step
    runner._command.complete.side_effect = lambda **kw: NS(result=kw["result"])
    proxy = h.bridge.PreparedStepRunner(runner, h.api, data, NS(materialized=False))
    execute = Mock(side_effect=AssertionError("uncertain step must not be blindly replayed"))
    observe = lambda: h.execution.TransferOperationObservation(
        state=h.execution.TransferOperationObservationState.UNKNOWN,
        evidence=h.execution.TransferStepResult(payload={"reason": "native cloud uncertainty"}))
    kwargs = dict(phase="transfer", kind="materialize_target", payload={"target_path": "/library/Film.mkv"},
                  execute=execute, observe=observe)
    if visible == "exact":
        result = proxy.run(**kwargs)
        assert result.payload["item"]["fileid"] == "123"
        runner._command.complete.assert_called_once()
    else:
        with pytest.raises(ns["_TransferManualReviewRequired"]):
            proxy.run(**kwargs)
        runner._command.manual_review.assert_called_once()
        runner._command.complete.assert_not_called()
    execute.assert_not_called()


def test_v3_market_versions_and_old_fallbacks():
    metadata = json.loads((ROOT / "package.v3.json").read_text(encoding="utf-8"))
    assert set(metadata) == {"P115InstantWait", "qmjsign", "autocleanunlinkedseed"}
    for plugin_id, item in metadata.items():
        folder = "p115instantwait" if plugin_id == "P115InstantWait" else plugin_id
        tree = ast.parse((ROOT / "plugins.v3" / folder / "__init__.py").read_text(encoding="utf-8"))
        values = [n.value.value for n in ast.walk(tree) if isinstance(n, ast.Assign)
                  and any(isinstance(t, ast.Name) and t.id == "plugin_version" for t in n.targets)]
        assert values == [item["version"]] and item["v3"] and not item["v2"]
        assert item["system_version"].startswith(">=3.1.0")
    for path in ("package.json", "package.v2.json"):
        assert all(item["v3"] is False for item in json.loads((ROOT / path).read_text(encoding="utf-8")).values())


def test_final_validation_failure_blocks_native_success(h, task):
    row = stage(h, task)
    info = h.Info(success=True, target_item=h.FileItem(storage="u115", type="file", fileid="999", path="/library/Film.mkv"))
    with pytest.raises(h.remote.PauseTask):
        h.Chain()._TransferChain__default_callback(task, info)
    assert not h.history.get(row["history_id"]).status
    assert h.engine.store.get(row["id"])["state"] == "paused"


def test_v3_latest_defers_old_version_deletion_until_upload_succeeds(h, task):
    task.plan_checkpoint.overwrite_mode = "latest"
    h.api.files["999"] = h.FileItem(storage="u115", type="file", fileid="999",
        path="/library/Film.Old.mkv", name="Film.Old.mkv", extension="mkv", size=10)
    row = h.enter(task)
    h.api.hit = False
    h.engine.execute(h.engine.store.claim())
    assert h.engine.store.get(row["id"])["state"] == "waiting"
    assert h.api.deletes == []
    assert "999" in h.api.files

    h.api.hit = True
    h.engine.store.update(row["id"], next_at=0)
    h.engine.execute(h.engine.store.claim())
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.history.get(row["history_id"]).status
    assert h.api.deletes == ["999"]
    assert "999" not in h.api.files


def test_v3_expired_upload_token_does_not_exhaust_upload_retry_budget(h, task):
    h.engine.config["max_retries"] = 1
    row = h.enter(task)
    h.engine.control(row["id"], "upload")
    h.api.hit = False
    with patch.object(h.api, "upload", side_effect=h.remote.TokenExpired("上传凭证已过期")):
        for _ in range(3):
            h.engine.store.update(row["id"], next_at=0)
            h.engine.execute(h.engine.store.claim(manual=True))
            current = h.engine.store.get(row["id"])
            assert current["state"] == "upload_queued"
            assert current["payload"].get("upload_attempts", 0) == 0
    h.engine.store.update(row["id"], next_at=0)
    h.engine.execute(h.engine.store.claim(manual=True))
    h.Chain()._TransferChain__handle_transfer(task)
    assert h.engine.store.get(row["id"])["state"] == "completed"
    assert h.api.uploads == 1


@pytest.mark.parametrize("mode", ["copy", "move"])
@pytest.mark.parametrize("overwrite_mode", ["always", "latest"])
def test_v33_storage_instance_id_is_intercepted_planned_and_finalized(h, tmp_path, mode, overwrite_mode):
    storage_id = "st_0123456789abcdef0123456789abcdef"
    h.storages = [
        NS(id="local", type="local", name="本地"),
        NS(id=storage_id, type="u115", name="115主账号"),
    ]
    identity = {
        "version": 1,
        "references": {"local": "local", "u115": storage_id, storage_id: storage_id},
        "types": {"local": "local", "u115": "u115", storage_id: "u115"},
    }
    src = tmp_path / "source_v33.mkv"
    src.write_bytes(b"v33-multi-instance")
    cleanup_old = h.FileItem(storage=storage_id, type="file", fileid="777",
                             path="/library/Old.mkv", name="Old.mkv", extension="mkv", size=10)
    h.api.storage = storage_id
    h.api.files["777"] = cleanup_old
    h.api.files["999"] = h.FileItem(storage=storage_id, type="file", fileid="999",
                                    path="/library/Film.mkv", name="Film.mkv", extension="mkv", size=10)
    task = h.task(src, mode=mode, cleanup=cleanup_old.model_dump(mode="json"),
                  target_storage=storage_id, storage_identity=identity)
    task.plan_checkpoint.overwrite_mode = overwrite_mode

    row = h.enter(task)
    assert row["state"] == "queued"
    assert row["payload"]["target_storage"] == storage_id
    assert row["payload"]["native_plan"] is True
    assert h.api.deletes == []

    h.api.hit = True
    h.engine.execute(h.engine.store.claim())
    assert h.engine.store.get(row["id"])["state"] == "finalizing"
    h.Chain()._TransferChain__handle_transfer(task)

    assert h.engine.store.get(row["id"])["state"] == "completed"
    history = h.history.get(row["history_id"])
    assert history.status is True
    assert history.dest_fileitem["storage"] == storage_id
    assert Path(src).exists() == (mode == "copy")
    assert "777" in h.api.deletes and "999" in h.api.deletes
    assert storage_id in h.engine._u115_backends
    assert h.engine._u115_backends[storage_id].storage == storage_id


def test_v33_non_u115_storage_instance_is_not_intercepted(h, tmp_path):
    h.storages = [
        NS(id="local", type="local", name="本地"),
        NS(id="st_alipan_0001", type="alipan", name="阿里云盘"),
    ]
    identity = {
        "version": 1,
        "references": {"local": "local", "alipan": "st_alipan_0001", "st_alipan_0001": "st_alipan_0001"},
        "types": {"local": "local", "alipan": "alipan", "st_alipan_0001": "alipan"},
    }
    src = tmp_path / "alipan.mkv"
    src.write_bytes(b"alipan-content")
    task = h.task(src, target_storage="st_alipan_0001", storage_identity=identity)
    assert h.engine.in_scope(task, task.plan_checkpoint) is False


def test_v33_multi_u115_instances_isolate_cleanup_and_reservation(h, tmp_path):
    id_a, id_b = "st_u115_primary01", "st_u115_second02"
    h.storages = [
        NS(id="local", type="local", name="本地"),
        NS(id=id_a, type="u115", name="115-A"),
        NS(id=id_b, type="u115", name="115-B"),
    ]
    identity = {
        "version": 1,
        "references": {"local": "local", "u115": id_a, id_a: id_a, id_b: id_b},
        "types": {"local": "local", "u115": "u115", id_a: "u115", id_b: "u115"},
    }
    assert h.bridge._is_u115_storage(id_a) is True
    assert h.bridge._is_u115_storage(id_b) is True
    assert h.bridge._same_u115_storage(id_a, "u115") is True
    assert h.bridge._same_u115_storage(id_b, "u115") is False
    assert h.bridge._same_u115_storage(id_a, id_b) is False

    # Same target path on two different 115 accounts must not collide in target reservation.
    row_a = {"id": "job-a", "payload": {"final_path": "/library/Film.mkv", "target_storage": id_a, "native_deletions": []}}
    row_b = {"id": "job-b", "payload": {"final_path": "/library/Film.mkv", "target_storage": id_b, "native_deletions": []}}
    h.engine.store.enqueue("local:/a.mkv", row_a["payload"])
    h.engine.store.enqueue("local:/b.mkv", row_b["payload"])
    real_a = h.engine.store.active_for("local:/a.mkv")
    real_b = h.engine.store.active_for("local:/b.mkv")
    h.remote.apply_native_deletions(h.api, h.engine.store, real_a, h.FileItem)
    h.remote.apply_native_deletions(h.api, h.engine.store, real_b, h.FileItem)

    # Cleanup target belonging to another 115 account must be refused.
    src = tmp_path / "mismatch.mkv"
    src.write_bytes(b"mismatch")
    foreign_cleanup = h.FileItem(storage=id_b, type="file", fileid="555", path="/library/Old.mkv").model_dump(mode="json")
    task = h.task(src, cleanup=foreign_cleanup, target_storage=id_a, storage_identity=identity)
    success, message = h.Chain()._TransferChain__handle_transfer(task)
    assert not success and "旧目标" in message

    # OpenAPI constructs FileItems with the exact instance storage ID, and cooldown discovers configured instances.
    backend_b = h.U115(id_b)
    backend_b._limit_until = time.time() + 120
    api_b = h.remote.OpenAPI(backend_b, h.FileItem, threading.Event(), close_client=False, storage=id_b)
    item = api_b.item({"file_id": "42", "file_name": "Film.mkv", "file_category": "1", "size_byte": 10}, "/library/Film.mkv")
    assert item.storage == id_b
    assert api_b.schema == "u115"
    assert h.plugin.P115InstantWait.supports_storage_instances is True
    h.engine._u115_backends.clear()
    with patch.object(h.bridge, "U115Pan", side_effect=lambda sid=None: backend_b if sid == id_b else h.U115(sid)):
        assert h.engine._cooldown_deadline() >= backend_b._limit_until - 1


def re_name(name, source):
    import re
    return re.search(r"\b" + re.escape(name) + r"\b", source)
