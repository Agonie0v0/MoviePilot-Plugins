"""V3.1 adapter: upload to final paths, then replay native plan/settlement.

The host owns media snapshots, leases, execution steps and history writes. This
adapter never imports host ORM models or session factories. Narrow guarded hooks
are necessary because V3 currently has no public asynchronous upload gate.
"""
import inspect
import random
import threading
import time
from datetime import datetime
from pathlib import Path, PurePosixPath

from app.chain.transfer import TransferChain
from app.modules.filemanager.storages.local import LocalStorage
from app.modules.filemanager.storages.u115 import U115Pan
from app.schemas.file import FileItem
from app.schemas.transfer import TransferInfo
from app.sdk.logging import logger

from .remote import (NotInstant, OpenAPI, PauseTask, DirectStorage, RateLimited, RetryLater, TokenExpired, fingerprint,
                     hash_file, prepare_direct, NativePlanStorage, DeferredSource,
                     PlanningStepRunner, apply_native_deletions, cooldown_until, check_source, resolve_target)
from .store import QueueStore


WAIT_MESSAGE = "等待秒传，由115秒传等待插件后台处理"


def log_time(value):
    """Render host-local, timezone-qualified timestamps for tracing."""
    return datetime.fromtimestamp(value).astimezone().strftime("%Y-%m-%d %H:%M:%S %z")


def log_text(value):
    """Keep external filenames and messages on one bounded log line."""
    return " ".join(str(value).split())[:400]


def source_key(item):
    """Match one local source without discarding its storage identity."""
    return f"{item.storage}:{Path(item.path).resolve()}"


def _storage_helper():
    for mod_name in ("app.sdk.services", "app.application.storage"):
        try:
            mod = __import__(mod_name, fromlist=["StorageHelper"])
            helper_cls = getattr(mod, "StorageHelper", None)
            if helper_cls is not None:
                return helper_cls()
        except Exception:
            continue
    return None


def _storage_identity(checkpoint=None):
    planning_input = getattr(checkpoint, "planning_input", None)
    options = getattr(planning_input, "options", None)
    identity = options.get("_storage_identity") if isinstance(options, dict) else None
    return identity if isinstance(identity, dict) else None


def _storage_type(storage, checkpoint=None):
    if not storage:
        return None
    if storage == "u115":
        return "u115"
    identity = _storage_identity(checkpoint)
    if identity:
        types_map = identity.get("types")
        if isinstance(types_map, dict) and storage in types_map:
            return types_map[storage]
    helper = _storage_helper()
    if helper is not None:
        get_type = getattr(helper, "get_storage_type", None)
        if callable(get_type):
            resolved = get_type(storage)
            if resolved:
                return resolved
        get_storage = getattr(helper, "get_storage", None)
        if callable(get_storage):
            conf = get_storage(storage)
            if conf and getattr(conf, "type", None):
                return conf.type
    return storage


def _is_u115_storage(storage, checkpoint=None):
    return _storage_type(storage, checkpoint) == "u115"


def _same_u115_storage(left, right, checkpoint=None):
    if not left or not right:
        return False
    if not (_is_u115_storage(left, checkpoint) and _is_u115_storage(right, checkpoint)):
        return False
    if left == right:
        return True
    identity = _storage_identity(checkpoint)
    if identity:
        refs = identity.get("references")
        if isinstance(refs, dict):
            return refs.get(left, left) == refs.get(right, right)
    helper = _storage_helper()
    if helper is not None:
        is_same = getattr(helper, "is_same_storage", None)
        if callable(is_same):
            return bool(is_same(left, right))
    return False


class InstantWaitEngine:
    """Maintain a direct-upload queue with native V3 final settlement."""

    def __init__(self, data_path, config, notify=None):
        self.store = QueueStore(Path(data_path) / "queue.db")
        self.config, self.notify = config, notify
        self.chain = TransferChain()
        self.stop_event, self.wake, self.upload_wake = threading.Event(), threading.Event(), threading.Event()
        self.worker = self.upload_worker = None
        self.patches = []
        self.live_tasks = {}
        self.context = threading.local()
        self.runtime_lock = threading.RLock()
        self.native_lock = threading.Condition()
        self.native_active = 0
        self._u115 = None
        self._u115_backends = {}
        self._client = None
        self._client_lock = threading.Lock()
        self.extensions = {e.strip().lower().lstrip(".") for e in config["extensions"].split(",") if e.strip()}

    def _backend(self, target_storage="u115"):
        storage_id = target_storage or "u115"
        if storage_id == "u115":
            backend = U115Pan()
        else:
            try:
                backend = U115Pan(storage_id)
            except TypeError:
                backend = U115Pan()
        self._u115 = backend
        self._u115_backends[storage_id] = backend
        return backend

    def _open_api(self, target_storage="u115"):
        import httpx
        storage_id = target_storage or "u115"
        with self._client_lock:
            if self._client is None:
                self._client = httpx.Client(timeout=30, follow_redirects=False)
            client = self._client
        return OpenAPI(self._backend(storage_id), FileItem, self.stop_event, client, False, storage=storage_id)

    def log_task(self, row, event, level="info", **details):
        """Correlate all queue transitions with the original native history ID."""
        fields = {"任务": row["id"], "整理记录": row["history_id"] or "待生成",
                  "文件": PurePosixPath(row["payload"]["task"]["fileitem"]["path"].replace("\\", "/")).name,
                  "已尝试": row["attempts"],
                  "本轮自动尝试": f"{row['payload'].get('auto_attempts', row['attempts'])}/{self.config['max_retries'] + 1}", **details}
        getattr(logger, level)(f"【115秒传等待】{event} | " + " | ".join(f"{k}={log_text(v)}" for k, v in fields.items()))

    def _should_notify(self, events):
        if not events:
            return False
        configured = self.config.get("notify_events")
        allowed = {"not_instant", "max_retries", "auto_upload", "manual_action"} if configured is None else set(configured)
        return bool(set(events) & allowed)

    def notify_task(self, row, manual=True):
        """Use the host notification adapter without letting channel errors retry work."""
        if not self.notify:
            return
        auto_upload = row["state"] == "upload_queued"
        title = "已安排自动上传" if auto_upload else "需要手动处理" if manual else "整理暂未成功"
        text = f"文件：{Path(row['payload']['task']['fileitem']['path']).name}\n整理记录：#{row['history_id'] or '待生成'}\n原因：{log_text(row['message'])}\n累计尝试：{row['attempts']} 次\n任务 ID：{row['id']}"
        if row["state"] == "waiting":
            text += f"\n下次重试：{log_time(row['next_at'])}"
        text += "\n已进入独立上传队列，先试秒传，未命中上传正文。" if auto_upload else "\n请在插件中强制上传或继续等待秒传。" if manual else "\n后台继续等待，不影响其他整理。"
        try:
            submitted = self.notify("115秒传等待 · " + title, text, manual=manual)
            self.log_task(row, "通知已关闭" if submitted is False else "通知已提交 MP")
        except Exception:
            self.log_task(row, "通知提交失败", level="warning")

    def patch(self, name, replacement):
        """Reject foreign patches and remember inherited method ownership."""
        original = getattr(TransferChain, name)
        if getattr(original, "__instant_wait_owner__", None) or not original.__module__.startswith("app.chain.transfer"):
            raise RuntimeError(f"整理接口 {name} 已被其他插件接管")
        own = name in TransferChain.__dict__
        replacement.__instant_wait_owner__ = self
        self.patches.append((name, own, original, replacement))
        setattr(TransferChain, name, replacement)
        return original

    def install(self, before_start=None):
        """Check V3 contracts before installing reversible gates or starting workers."""
        gate = "_TransferChain__execute_host_transfer_plan"
        callback = "_TransferChain__default_callback"
        required = (gate, callback, "_TransferChain__handle_transfer", "_finish_scrape_batch_task", "queue_failed_transfer_notification", "redo_transfer_history", "_TransferChain__cleanup_transfer_destination")
        if not all(callable(getattr(TransferChain, n, None)) for n in required):
            raise RuntimeError("V3 整理接口发生变化，未启用接管")
        if not {"task", "checkpoint", "step_runner", "source_oper", "target_oper"} <= set(inspect.signature(getattr(TransferChain, gate)).parameters):
            raise RuntimeError("V3 整理执行合同发生变化，未启用接管")
        if not all(callable(getattr(self.chain.transfer_history_repository, n, None)) for n in ("get", "get_by_transfer_task_id")):
            raise RuntimeError("V3 整理历史查询合同不完整")
        engine = self
        original_gate = getattr(TransferChain, gate)
        original_callback = getattr(TransferChain, callback)
        original_handle = getattr(TransferChain, "_TransferChain__handle_transfer")
        original_notify = TransferChain.queue_failed_transfer_notification
        self.original_finish = TransferChain._finish_scrape_batch_task
        original_cleanup = TransferChain._TransferChain__cleanup_transfer_destination

        def wrapped_cleanup(chain, fileitem):
            proxy = getattr(engine.context, "prepared_storage", None)
            if proxy is None:
                return original_cleanup(chain, fileitem)
            expected_storage = getattr(proxy, "storage", None) or "u115"
            if not _same_u115_storage(fileitem.storage, expected_storage):
                raise PauseTask("旧目标存储不一致，拒绝自动清理")
            current = proxy.api.get_item(fileitem.path)
            return True if current is None else proxy.delete(current)

        def wrapped_gate(chain, task, checkpoint, *, source_oper, target_oper, step_runner):
            if not engine.in_scope(task, checkpoint):
                return original_gate(chain, task, checkpoint, source_oper=source_oper, target_oper=target_oper, step_runner=step_runner)
            return engine.gate(task, checkpoint, source_oper, target_oper, step_runner, original_gate)

        def wrapped_callback(chain, task, info, /):
            row = (engine.store.active_for(source_key(task.fileitem))
                   or engine.store.get(getattr(engine.context, "native_job", "")))
            owned = row and row["payload"].get("native_task_id") == task.admission_task_id
            if owned and info.success:
                try:
                    engine.verify_result(row, info)
                except RetryLater as error:
                    engine.defer(row, "finalizing", str(error))
                    engine.context.retry_finalize = row["id"]
                    raise
                except Exception:
                    engine.defer(row, "paused", "完成前校验失败，请核对远端与 V3 整理队列")
                    raise
            result = original_callback(chain, task, info)
            if owned:
                history = (chain.transfer_history_repository.get(row["history_id"]) if row["history_id"]
                           else chain.transfer_history_repository.get_by_transfer_task_id(task_id=task.admission_task_id))
                if not history:
                    raise RuntimeError("V3 未返回原整理记录")
                if row["history_id"] and history.id != row["history_id"]:
                    engine.defer(row, "paused", "V3 原整理记录 ID 发生变化，请核对")
                    raise RuntimeError("V3 整理记录关联发生变化")
                engine.store.update(row["id"], history_id=history.id)
                if info.success and result[0] and history.status:
                    engine.store.update(row["id"], state="completed", message="远端确认且 V3 原整理记录已成功")
                    engine.log_task(engine.store.get(row["id"]), "整理成功")
                    engine.original_finish(chain, task)
                    engine.live_tasks.pop(row["id"], None)
                elif row["payload"].get("prepared") and getattr(engine.context, "retry_finalize", None) != row["id"]:
                    engine.defer(row, "paused", info.message or "V3 完成整理失败，请人工核对")
                elif engine.store.get(row["id"])["state"] == "failed":
                    engine.live_tasks.pop(row["id"], None)
                    engine.log_task(engine.store.get(row["id"]), "MP 未允许整理", 原因=info.message)
            return result

        def wrapped_handle(chain, task, callback=None):
            previous_job = getattr(engine.context, "native_job", None)
            previous_retry = getattr(engine.context, "retry_finalize", None)
            with engine.native_lock:
                stopping = engine.stop_event.is_set()
                if stopping:
                    engine.native_lock.wait_for(lambda: not engine.patches)
                else:
                    engine.native_active += 1
            if stopping:
                with engine.runtime_lock:
                    current = getattr(TransferChain, "_TransferChain__handle_transfer")
                return current(chain, task, callback)
            engine.context.native_job = None
            engine.context.retry_finalize = None
            try:
                return original_handle(chain, task, callback)
            finally:
                try:
                    row = engine.store.active_for(source_key(task.fileitem))
                    if row and row["payload"].get("native_task_id") == task.admission_task_id:
                        history = chain.transfer_history_repository.get_by_transfer_task_id(task_id=task.admission_task_id)
                        if history and not history.status and history.transfer_task_id == task.admission_task_id:
                            engine.store.update(row["id"], history_id=history.id, ready=1)
                            engine.wake.set()
                finally:
                    engine.context.native_job = previous_job
                    engine.context.retry_finalize = previous_retry
                    with engine.native_lock:
                        engine.native_active -= 1
                        engine.native_lock.notify_all()

        def wrapped_notify(chain, *, task, transferinfo, **kwargs):
            if transferinfo.message == WAIT_MESSAGE or getattr(engine.context, "retry_finalize", None):
                return
            return original_notify(chain, task=task, transferinfo=transferinfo, **kwargs)

        def wrapped_finish(chain, task):
            if engine.store.active_for(source_key(task.fileitem)):
                return
            return engine.original_finish(chain, task)

        try:
            self.patch(gate, wrapped_gate)
            self.patch(callback, wrapped_callback)
            self.patch("_TransferChain__handle_transfer", wrapped_handle)
            self.patch("queue_failed_transfer_notification", wrapped_notify)
            self.patch("_finish_scrape_batch_task", wrapped_finish)
            self.patch("_TransferChain__cleanup_transfer_destination", wrapped_cleanup)
            self.restore()
            if before_start:
                before_start()
            self.worker = threading.Thread(target=self.run, name="p115-v3-wait", daemon=True)
            self.upload_worker = threading.Thread(target=self.run, kwargs={"manual": True}, name="p115-v3-upload", daemon=True)
            self.worker.start()
            self.upload_worker.start()
        except Exception:
            self.stop()
            raise

    def in_scope(self, task, checkpoint):
        """Only gate local video files in a single-file native u115 copy/move plan."""
        return (not task.preview and not checkpoint.skip_reason and not checkpoint.rejection_error
                and task.fileitem.storage == "local" and _is_u115_storage(checkpoint.target_storage, checkpoint)
                and Path(task.fileitem.path).suffix.lower().lstrip(".") in self.extensions)

    def gate(self, task, checkpoint, source_oper, target_oper, runner, original):
        """Leave a native durable failure until a verified final file is ready."""
        if task.fileitem.type != "file" or checkpoint.resolved_transfer_type not in ("copy", "move") or len(checkpoint.items) != 1:
            return TransferInfo(success=False, fileitem=task.fileitem, message="秒传等待只支持单视频文件的复制或移动整理")
        target_storage = checkpoint.target_storage or "u115"
        # V3 selection returns None when no plugin supplies a storage operator;
        # the filemanager normally resolves built-ins later, after this gate.
        if source_oper is None:
            source_oper = LocalStorage()
        if target_oper is None:
            target_oper = self._backend(target_storage)
        if not isinstance(source_oper, LocalStorage) or not isinstance(target_oper, U115Pan):
            return TransferInfo(success=False, fileitem=task.fileitem, message="其他插件已接管存储，无法安全接管秒传等待")
        if not task.admission_task_id or runner is None:
            return TransferInfo(success=False, fileitem=task.fileitem, message="缺少 V3 持久整理身份，未执行上传")
        cleanup = checkpoint.planning_input.options.get("cleanup_dest_fileitem")
        if cleanup and (cleanup.get("type") != "file" or not _same_u115_storage(cleanup.get("storage"), target_storage, checkpoint)):
            return TransferInfo(success=False, fileitem=task.fileitem, message="不支持自动替换旧目录，请先在 V3 人工处理旧目标")
        row = self.store.active_for(source_key(task.fileitem))
        created = False
        if row is None:
            payload = {"layout": "direct", "host_generation": 3, "native_task_id": task.admission_task_id,
                   "task": {"fileitem": task.fileitem.model_dump(mode="json")},
                   "target_storage": target_storage,
                   "final_path": checkpoint.final_target_path, "mode": checkpoint.resolved_transfer_type,
                   "source_initial": fingerprint(task.fileitem.path), "wait_since": time.time()}
            row, created = self.store.enqueue(source_key(task.fileitem), payload)
        self.context.native_job = row["id"]
        self.live_tasks[row["id"]] = task
        row_storage = row["payload"].get("target_storage") or "u115"
        if (row["payload"].get("native_task_id") != task.admission_task_id
                or row["payload"]["final_path"] != checkpoint.final_target_path
                or not _same_u115_storage(row_storage, target_storage, checkpoint)):
            self.defer(row, "paused", "整理任务或目标发生变化，请取消旧队列后重新整理")
            return TransferInfo(success=False, fileitem=task.fileitem, message="秒传队列关联发生变化，已暂停")
        if row["payload"].get("layout") != "direct":
            self.defer(row, "paused", "旧版暂存任务仅可取消，请重新整理；旧网盘文件需人工核对")
            return TransferInfo(success=False, fileitem=task.fileitem, message="旧版暂存任务已暂停")
        if (not row["payload"].get("prepared") and not row["payload"].get("native_plan")
                and not row["payload"].get("write_intent")):
            api = self._open_api(target_storage)
            try:
                self.check_source(row)
                planner = NativePlanStorage(api, self.store, row, FileItem,
                                            checkpoint.planning_input.source_fileitem,
                                            target_storage=target_storage)
                self.context.prepared_storage = planner
                try:
                    planned = original(self.chain, task, checkpoint,
                                       source_oper=DeferredSource(source_oper), target_oper=planner,
                                       step_runner=PlanningStepRunner())
                finally:
                    self.context.prepared_storage = None
                if planner.error:
                    raise planner.error
                if not planned or not planned.success or not planner.upload_planned:
                    message = planned.message if planned else "MP 未允许整理"
                    self.store.update(row["id"], state="failed", message=message)
                    return planned or TransferInfo(success=False, fileitem=task.fileitem, message=message)
                data = row["payload"]
                data["target_storage"] = target_storage
                data["native_plan"] = True
                data["native_deletions"] = [{"item": item.model_dump(mode="json")} for item in planner.deletions]
                self.store.update(row["id"], payload=data)
                if row["state"] == "finalizing":
                    self.store.update(row["id"], state="upload_queued" if data.pop("plan_force", False) else "waiting",
                                      payload=data, ready=1, next_at=0)
            except (PauseTask, RetryLater) as error:
                self.defer(row, "paused" if isinstance(error, PauseTask) else "finalizing", str(error))
                if isinstance(error, RetryLater):
                    self.context.retry_finalize = row["id"]
                return TransferInfo(success=False, fileitem=task.fileitem, message=str(error))
            finally:
                api.close()
        if not row["payload"].get("prepared"):
            if created:
                self.log_task(row, "任务入队", 原因=WAIT_MESSAGE)
            return TransferInfo(success=False, fileitem=task.fileitem, transfer_type=checkpoint.resolved_transfer_type,
                                target_item=FileItem(storage=target_storage, type="file", path=checkpoint.final_target_path),
                                message=WAIT_MESSAGE, need_notify=False)
        if row["state"] != "finalizing":
            return TransferInfo(success=False, fileitem=task.fileitem, message="已暂停，需在插件中手动恢复整理")
        api = self._open_api(target_storage)
        try:
            data = row["payload"]
            item = resolve_target(api, data)
            if not item:
                raise RetryLater("目标暂不可见，稍后继续整理")
            self.store.update(row["id"], payload=data)
            source_path = Path(data["task"]["fileitem"]["path"])
            # A durable cross-storage move may have already deleted the source
            # before its success checkpoint response was lost. Require the exact
            # committed destination before replaying those native step receipts.
            visible = api.raw_path(data["final_path"]) if not source_path.exists() else None
            if not (data.get("committed") and data["mode"] == "move" and visible
                    and str(visible.get("file_id")) == str(data["remote_id"])):
                self.check_source(row)
            proxy = DirectStorage(api, self.store, row, data["final_path"], item, data["hashes"],
                                  target_storage=target_storage)
            self.context.prepared_storage = proxy
            try:
                info = original(self.chain, task, checkpoint, source_oper=source_oper, target_oper=proxy,
                                step_runner=PreparedStepRunner(runner, api, data, proxy))
            finally:
                self.context.prepared_storage = None
            if proxy.error:
                raise proxy.error
            if info and info.success:
                api.verify(data["remote_id"], info.target_item.path, data["hashes"])
            return info
        except (PauseTask, RetryLater) as error:
            self.defer(row, "paused" if isinstance(error, PauseTask) else "finalizing", str(error))
            if isinstance(error, RetryLater):
                self.context.retry_finalize = row["id"]
            return TransferInfo(success=False, fileitem=task.fileitem, message=str(error),
                                transfer_type=checkpoint.resolved_transfer_type)
        finally:
            api.close()

    def check_source(self, row):
        """Verify the original file before hashing, body upload, or native replay."""
        path = Path(row["payload"]["task"]["fileitem"]["path"])
        data = row["payload"]
        data["source_initial"] = check_source(path, data["source_initial"], self.stop_event, data.get("hashes"))
        self.store.update(row["id"], payload=data)
        return path

    def verify_result(self, row, info):
        """Verify the exact remote object before allowing native success/cleanup."""
        data = row["payload"]
        if not info.target_item or str(info.target_item.fileid) != str(data["remote_id"]):
            raise PauseTask("V3 整理结果与远端正式文件不一致")
        path = Path(data["task"]["fileitem"]["path"])
        if path.exists():
            data["source_initial"] = check_source(path, data["source_initial"], self.stop_event, data["hashes"])
        api = self._open_api(data.get("target_storage") or "u115")
        try:
            item = resolve_target(api, data)
            if not item:
                raise RetryLater("目标暂不可见，稍后继续整理")
            info.target_item = item
            self.store.update(row["id"], payload=data)
        finally:
            api.close()

    def restore(self):
        """Recover plugin jobs without replaying V2 internal task snapshots."""
        self.store.recover(automatic_upload=self.config.get("limit_action") == "upload")
        for row in self.store.all(active=True, limit=100000):
            if row["payload"].get("host_generation") != 3:
                self.store.update(row["id"], state="paused", message="V2 遗留任务已保留；请先在 V2 完成或取消，再在 V3 重新整理")
                continue
            data = row["payload"]
            if data.get("layout") != "direct":
                self.store.update(row["id"], state="paused", message="旧版暂存任务仅可取消，请重新整理；旧网盘文件需人工核对")
                continue
            history = (self.chain.transfer_history_repository.get(row["history_id"]) if row["history_id"]
                       else self.chain.transfer_history_repository.get_by_transfer_task_id(task_id=data["native_task_id"]))
            if history and history.status and row["history_id"] == history.id:
                self.store.update(row["id"], state="completed", history_id=history.id, message="已恢复 V3 成功整理记录")
            elif history and history.transfer_task_id == data["native_task_id"]:
                next_at = row["next_at"]
                if self.config["max_wait_hours"] and row["state"] in ("queued", "waiting"):
                    next_at = min(next_at, data["wait_since"] + self.config["max_wait_hours"] * 3600)
                self.store.update(row["id"], ready=1, next_at=next_at, history_id=history.id)
            else:
                self.store.update(row["id"], state="paused", message="原 V3 整理记录或持久任务不存在，请核对后重新整理")

    def _cooldown_deadline(self, target_storage=None):
        deadlines = [cooldown_until()]
        backends = []
        if target_storage:
            backends.append(self._backend(target_storage))
        elif self._u115_backends:
            backends.extend(self._u115_backends.values())
        else:
            helper = _storage_helper()
            configured = []
            if helper is not None and callable(getattr(helper, "get_storagies", None)):
                try:
                    configured = [
                        item.id for item in (helper.get_storagies() or [])
                        if getattr(item, "type", None) == "u115" and getattr(item, "id", None)
                    ]
                except Exception:
                    configured = []
            if configured:
                for sid in configured:
                    backends.append(self._backend(sid))
            else:
                backends.append(self._backend())
        for backend in backends:
            raw_until = getattr(backend, "_limit_until", 0)
            if isinstance(raw_until, (int, float)):
                deadlines.append(float(raw_until))
        return max(deadlines)

    def active_cooldown_until(self):
        """Return active 115 risk-control cooldown timestamp for UI visibility, or 0."""
        until = self._cooldown_deadline()
        return until if until > time.time() else 0.0

    def run(self, manual=False):
        """Upload in two independent workers; native replay only finalizes."""
        wake = self.upload_wake if manual else self.wake
        while not self.stop_event.is_set():
            try:
                if not manual:
                    self.poll_finalizing()
                # Do not claim every due task while MP's shared 115 cooldown
                # is active. This prevents a large queue from immediately
                # replaying the same risk-control request after cooldown.
                until = self._cooldown_deadline()
                delay = until - time.time()
                if delay > 0:
                    wake.wait(min(delay, 60))
                    wake.clear()
                    continue
                row = self.store.claim(manual=manual)
                if row:
                    self.execute(row)
                    if until > 0 and 0 <= time.time() - until < 300:
                        self.stop_event.wait(random.uniform(1.0, 2.5))
                    continue
            except Exception:
                logger.error("【115秒传等待】V3 调度异常，队列仍保留")
            wake.wait(5)
            wake.clear()

    def execute(self, row):
        """Write final objects here; MP owns the plan and history."""
        data, key = row["payload"], row["id"]
        force = row["state"] == "uploading"
        api = None
        try:
            if data.get("layout") != "direct":
                raise PauseTask("旧版暂存任务仅可取消，请重新整理")
            if data.get("host_generation") != 3:
                raise PauseTask("V2 遗留任务需要先在 V2 完成或取消")
            if data.get("prepared"):
                self.store.update(key, state="finalizing", next_at=0, message="等待 V3 继续完成整理")
                self.request_finalize(self.store.get(key))
                return
            if not force:
                expired = self.config["max_wait_hours"] and time.time() >= data["wait_since"] + self.config["max_wait_hours"] * 3600
                if expired or data.get("auto_attempts", row["attempts"]) > self.config["max_retries"] + 1:
                    data["auto_attempts"] -= 1
                    row["attempts"] -= 1
                    self.store.update(key, attempts=row["attempts"], payload=data)
                    self.defer(row, "waiting", "等待超过设定期限" if expired else "自动重试次数已用完", limit_reached=True)
                    return
            path = self.check_source(row)
            if not data.get("native_plan") and not data.get("remote_id") and not data.get("write_intent"):
                data["plan_force"] = force
                self.store.update(key, state="finalizing", payload=data, next_at=0,
                                  message="等待 V3 按原生规则判断覆盖")
                self.request_finalize(self.store.get(key))
                return
            self.log_task(row, "开始强制上传" if force else "开始自动尝试")
            if not data.get("hashes"):
                data["hashes"] = hash_file(path, self.stop_event)
                if data["hashes"]["fingerprint"] != data["source_initial"]:
                    raise PauseTask("源文件在计算哈希前发生变化")
                self.store.update(key, payload=data)
            api = self._open_api(data.get("target_storage") or "u115")
            apply_native_deletions(api, self.store, self.store.get(key), FileItem, only_same_path=True)
            data = self.store.get(key)["payload"]
            item = prepare_direct(api, self.store, self.store.get(key), path, data, force,
                                  lambda event: self.log_task(row, event))
            apply_native_deletions(api, self.store, self.store.get(key), FileItem)
            data = self.store.get(key)["payload"]
            data.update(remote_id=str(item.fileid), prepared=True)
            self.store.update(key, state="finalizing", payload=data, next_at=0, message="远端文件已确认，等待 V3 完成原整理记录")
            self.request_finalize(self.store.get(key))
        except RateLimited as error:
            # A throttled operation did not spend a seconds-transfer attempt.
            current = self.store.get(key)
            data = current["payload"]
            current_attempts = max(0, current["attempts"] - 1)
            if not force:
                data["auto_attempts"] = max(0, data.get("auto_attempts", 1) - 1)
            else:
                data["upload_attempts"] = max(0, data.get("upload_attempts", 1) - 1)
            state = "upload_queued" if force else "waiting"
            message = str(error) + "；冷却结束后自动继续"
            self.store.update(key, state=state, attempts=current_attempts, payload=data,
                              next_at=error.until, message=message)
            self.log_task(self.store.get(key), "115风控冷却", level="warning", 原因=message)
        except TokenExpired as error:
            if force:
                current = self.store.get(key)
                data = current["payload"]
                current_attempts = max(0, current["attempts"] - 1)
                data["upload_attempts"] = max(0, data.get("upload_attempts", 1) - 1)
                message = str(error) + "；将自动刷新凭证后继续"
                self.store.update(key, state="upload_queued", attempts=current_attempts, payload=data,
                                  next_at=time.time() + 2, message=message)
                self.log_task(self.store.get(key), "上传凭证过期刷新", level="warning", 原因=message)
                self.upload_wake.set()
            else:
                self.defer(row, "waiting", str(error))
        except PauseTask as error:
            self.defer(row, "paused", str(error))
        except NotInstant as error:
            self.defer(row, "waiting", str(error), not_instant=True)
        except RetryLater as error:
            current = self.store.get(key)
            saved_data = current["payload"]
            if not force and (saved_data.get("instant_confirmed") or saved_data.get("upload_confirmed")):
                current_attempts = max(0, current["attempts"] - 1)
                saved_data["auto_attempts"] = max(0, saved_data.get("auto_attempts", 1) - 1)
                self.store.update(key, attempts=current_attempts, payload=saved_data)
                row = {**current, "attempts": current_attempts, "payload": saved_data}
            self.defer(row, "waiting", str(error))
        except Exception:
            self.defer(row, "waiting", "后台整理异常，已保留源文件及队列")
        finally:
            if api:
                api.close()

    def request_finalize(self, row):
        """Request host-owned retry, preserving its task/checkpoint/history identity."""
        try:
            accepted, message = self.chain.redo_transfer_history(row["history_id"])
        except Exception:
            accepted, message = False, "宿主暂不可用，稍后核对"
        if self.store.get(row["id"])["state"] != "finalizing":
            return
        self.store.update(row["id"], next_at=time.time() + 30, message="等待 V3 回写原整理记录" if accepted else f"等待 V3 接受完成请求：{message}")
        self.log_task(row, "请求 V3 完成整理", 已接受=accepted)

    def poll_finalizing(self):
        """Reconcile missed callbacks after restart without resending file contents."""
        for row in self.store.all(active=True, limit=100000):
            if row["state"] != "finalizing" or row["next_at"] > time.time():
                continue
            history = self.chain.transfer_history_repository.get(row["history_id"])
            if history and history.status:
                self.store.update(row["id"], state="completed", message="V3 原整理记录已成功")
                task = self.live_tasks.pop(row["id"], None)
                if task:
                    self.original_finish(self.chain, task)
            elif not history or history.transfer_task_id != row["payload"]["native_task_id"]:
                self.defer(row, "paused", "原 V3 持久任务或历史关联已变化")
            else:
                snapshot = self.chain.transfer_execution_repository.get_snapshot(task_id=row["payload"]["native_task_id"])
                if snapshot is None:
                    self.defer(row, "paused", "V3 持久整理任务已不存在，请保留正式文件并人工核对")
                elif str(getattr(snapshot.state, "value", snapshot.state)) == "manual_review":
                    self.defer(row, "paused", "V3 外部操作需要人工复核，请先在整理队列完成复核")
                else:
                    self.request_finalize(row)

    def defer(self, row, state, reason, limit_reached=False, not_instant=False):
        """Retry temporary failures without replaying completed native work."""
        current = self.store.get(row["id"])
        previous_state = current["state"]
        data = current["payload"]
        now = time.time()
        deadline = data.get("wait_since", row["created"]) + self.config["max_wait_hours"] * 3600 if self.config["max_wait_hours"] else None
        upload_retry = False
        reached = None
        if state == "finalizing":
            data["finalize_attempts"] = data.get("finalize_attempts", 0) + 1
            if data["finalize_attempts"] > self.config["max_retries"]:
                state = "paused"
        elif row["state"] == "uploading":
            upload_retry = state == "waiting" and data.get("upload_attempts", 1) <= self.config["max_retries"]
            if self.stop_event.is_set():
                upload_retry = data.get("upload_origin") == "limit" and self.config.get("limit_action") == "upload"
                data["upload_attempts"] = max(0, data.get("upload_attempts", 1) - 1)
            state = "upload_queued" if upload_retry else "paused"
            reason = f"上传暂未完成：{reason}" if upload_retry else f"上传已暂停：{reason}"
        elif state == "waiting":
            confirmed = bool(data.get("instant_confirmed") or data.get("upload_confirmed"))
            reached = ("等待超过设定期限" if (deadline and now >= deadline and not confirmed) else
                       "自动重试次数已用完" if (not confirmed and data.get("auto_attempts", row["attempts"]) >= self.config["max_retries"] + 1) else None)
            if reached or limit_reached:
                state = "upload_queued" if self.config.get("limit_action", "manual") == "upload" else "paused"
                reason = f"{reached or reason}；最后结果：{reason}"
                if state == "upload_queued":
                    data["upload_origin"] = "limit"
                    data["upload_attempts"] = 0
        delays = self.config["retry_delays"]
        count = data.get("upload_attempts", 1) if row["state"] == "uploading" else data.get("auto_attempts", row["attempts"])
        delay = delays[min(max(0, count - 1), len(delays) - 1)] * random.uniform(.9, 1.1)
        next_at = min(now + delay, deadline) if deadline and state == "waiting" else now + delay
        if state == "upload_queued" and not upload_retry:
            next_at = now
        events = set()
        if not_instant and row["state"] != "uploading" and not data.get("not_instant_notified"):
            data["not_instant_notified"] = True
            events.add("not_instant")
        if reached or limit_reached:
            events.add("max_retries")
        if state == "upload_queued" and not upload_retry:
            events.add("auto_upload")
        if state == "paused" and previous_state != "paused":
            events.add("manual_action")
        self.store.update(row["id"], state=state, next_at=next_at, message=reason, payload=data)
        saved = {**row, "state": state, "next_at": next_at, "message": reason, "payload": data}
        self.log_task(saved, "任务状态变化", level="warning" if state == "paused" else "info", 状态=state, 原因=reason,
                      下次重试=log_time(next_at) if state in ("waiting", "finalizing") or upload_retry else "无")
        if events:
            if self._should_notify(events):
                self.notify_task(saved, manual=state == "paused")
            else:
                self.log_task(saved, "跳过通知", 原因="未启用对应通知触发条件", 事件=",".join(sorted(events)))
        self.upload_wake.set()

    def control(self, key, action):
        """Control queued work; executing/native-finalizing work is fenced."""
        existing = self.store.get(key)
        if not existing:
            raise KeyError(key)
        if existing["payload"].get("layout") != "direct" and action != "cancel":
            raise ValueError("旧版暂存任务仅可取消，请重新整理")
        if existing["state"] == "finalizing":
            raise ValueError("V3 正在完成整理，请等待本轮回写结束")
        if existing["payload"].get("host_generation") != 3 and action != "cancel":
            raise ValueError("V2 遗留任务仅可取消；请在 V3 重新整理")
        row = self.store.command(key, action)
        self.log_task(row, "用户操作", 操作=action)
        if action == "cancel":
            task = self.live_tasks.pop(key, None)
            if task:
                self.original_finish(self.chain, task)
        self.wake.set()
        self.upload_wake.set()
        return row

    def control_many(self, keys, action):
        """Apply at most 200 deduplicated commands, isolating per-task failures."""
        if action not in ("pause", "resume", "cancel", "upload") or not isinstance(keys, list) or not keys or len(keys) > 200 or any(not isinstance(k, str) or not k for k in keys):
            raise ValueError("请选择 1～200 个任务及有效操作")
        result = dict(action=action, at=log_time(time.time()), accepted=0, skipped=0, failed=0, items=[])
        for key in dict.fromkeys(keys):
            item = dict(id=key, name=key)
            try:
                row = self.store.get(key)
                if row:
                    item["name"] = Path(row["payload"]["task"]["fileitem"]["path"]).name
                updated = self.control(key, action)
                item.update(status="accepted", message=updated["message"])
            except (KeyError, ValueError) as error:
                item.update(status="skipped", message="任务不存在" if isinstance(error, KeyError) else str(error))
            except Exception:
                item.update(status="failed", message="处理异常，请查看日志")
            result[item["status"]] += 1
            result["items"].append(item)
        return result

    def stop(self, timeout=35):
        """Keep patches until upload workers and native executions have exited."""
        self.stop_event.set()
        self.wake.set()
        self.upload_wake.set()
        deadline = time.monotonic() + timeout
        for worker in (self.worker, self.upload_worker):
            if worker and worker.ident is not None:
                worker.join(max(0, deadline - time.monotonic()))
                if worker.is_alive():
                    return False
        with self.native_lock:
            while self.native_active and time.monotonic() < deadline:
                self.native_lock.wait(max(0, deadline - time.monotonic()))
            if self.native_active:
                return False
        for name, own, original, replacement in reversed(self.patches):
            if getattr(TransferChain, name) is replacement:
                if own:
                    setattr(TransferChain, name, original)
                else:
                    delattr(TransferChain, name)
        self.patches.clear()
        with self.native_lock:
            self.native_lock.notify_all()
        for task in self.live_tasks.values():
            self.original_finish(self.chain, task)
        self.live_tasks.clear()
        with self._client_lock:
            client, self._client = self._client, None
        if client is not None:
            client.close()
        self._u115 = None
        self._u115_backends.clear()
        return True


class PreparedStepRunner:
    """Give V3 strict evidence for an upload that committed before a lost response."""

    def __init__(self, runner, api, data, storage):
        self.runner, self.api, self.data, self.storage = runner, api, data, storage

    def run(self, *, phase, kind, payload, execute, observe):
        """Replace only cloud materialization observation; preserve native intents/CAS."""
        if kind == "materialize_target":
            original_observe = observe
            def observe():
                from app.application.transfer.execution import (
                    TransferOperationObservation, TransferOperationObservationState, TransferStepResult,
                )
                visible = self.api.raw_path(payload["target_path"])
                if visible and str(visible.get("file_id")) == str(self.data["remote_id"]):
                    item = self.api.verify(self.data["remote_id"], payload["target_path"], self.data["hashes"])
                    return TransferOperationObservation(state=TransferOperationObservationState.APPLIED,
                        evidence=TransferStepResult(payload={"item": item.model_dump(mode="json"), "message": "远端文件已核对"}))
                return original_observe()
        result = self.runner.run(phase=phase, kind=kind, payload=payload, execute=execute, observe=observe)
        if kind == "materialize_target":
            # Also expose the committed object when a durable receipt is replayed.
            self.storage.materialized = True
        return result
