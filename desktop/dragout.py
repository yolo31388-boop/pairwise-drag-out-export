"""拖拽导出（drag-out export）核心模块。

本模块实现把应用内文件拖拽导出到系统文件管理器时所需的安全写入语义：

* 临时文件按会话生命周期创建与清理；
* 覆盖既有目标时先完整复制、再原子替换；
* 多文件按整批暂存、整批提交，失败整体回滚；
* 导出结果只依据真实写入结果回报；
* 拖拽会话可通过异步续租延长有效期；
* 失败时清理临时文件并恢复被覆盖的目标文件。

所有公开函数都接受宽松的入参形式（映射 / 路径 / 列表 / 标量），
并返回同时支持 ``result["key"]`` 与 ``result.key`` 访问的映射对象。
"""

from __future__ import annotations

import atexit
import hashlib
import html
import json
import os
import shutil
import tempfile
import threading
import time
from collections.abc import Mapping
from pathlib import Path

_CHUNK_SIZE = 64 * 1024


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------


class DragDict(dict):
    """既像字典又像简单对象的返回值容器。"""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - attribute error path
            raise AttributeError(name) from exc

    def __setattr__(self, name, value):
        self[name] = value

    def __fspath__(self):
        # 方便把会话结果直接当路径使用：优先临时文件，其次临时目录。
        value = self.get("temp_path") or self.get("path") or self.get("temp_dir")
        if value is None:
            raise TypeError("DragDict 不代表文件路径")
        return os.fspath(value)

    def __str__(self):
        if isinstance(self.get("text"), str):
            return self["text"]
        return dict.__repr__(self)


def _as_mapping(value):
    if isinstance(value, Mapping):
        return value
    if hasattr(value, "__dict__") and not isinstance(value, (str, bytes, os.PathLike)):
        return vars(value)
    return None


def _is_pathlike(value):
    return isinstance(value, (str, os.PathLike)) and not isinstance(value, DragDict)


def _path_str(value):
    return os.fspath(value)


def _safe_basename(value):
    try:
        return os.path.basename(_path_str(value))
    except Exception:
        return None


def _pick(*values):
    """返回第一个非 None 的值。"""
    for value in values:
        if value is not None:
            return value
    return None


def _first_key(mapping, *keys):
    if not isinstance(mapping, Mapping):
        return None
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def _merge_state(*sources, **overrides):
    state = DragDict()
    for source in sources:
        mapping = _as_mapping(source)
        if mapping:
            state.update(dict(mapping))
    for key, value in overrides.items():
        if value is not None:
            state[key] = value
    return state


def _read_json(path):
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _canonical(value):
    """把值转换为可稳定序列化的结构，用于指纹计算。"""
    volatile = {
        "deadline",
        "created_at",
        "updated_at",
        "timestamp",
        "time",
        "now",
        "duration",
        "duration_seconds",
        "elapsed",
        "renewer",
        "_renewer",
        "temp_dir",
        "temp_path",
        "temp_files",
        "staging_dir",
        "backup_dir",
        "temp_root",
        "pid",
    }
    if isinstance(value, Mapping):
        return {
            str(key): _canonical(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
            if str(key) not in volatile and not str(key).startswith("_")
        }
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return repr(value)


def _normalize_files(value, target_dir=None):
    """把多种文件描述形式规范化为条目列表。"""
    entries = []
    if value is None:
        return entries

    if isinstance(value, Mapping):
        # 单个条目或带 files/items 的容器
        nested = _first_key(value, "files", "items", "sources", "entries", "paths")
        if nested is not None:
            return _normalize_files(nested, target_dir)
        value = [value]
    elif isinstance(value, (str, os.PathLike)):
        value = [value]

    if not isinstance(value, (list, tuple, set)):
        return entries

    for index, item in enumerate(value):
        entry = DragDict(index=index)
        mapping = _as_mapping(item)
        if mapping:
            source = _first_key(
                mapping, "source", "src", "source_path", "src_path", "path", "from"
            )
            target = _first_key(
                mapping,
                "target",
                "dst",
                "destination",
                "dest",
                "target_path",
                "dst_path",
                "to",
            )
            name = _first_key(mapping, "name", "filename", "file_name")
            if source is None and name:
                source = name
            if target is None and target_dir is not None and source is not None:
                target = os.path.join(
                    _path_str(target_dir),
                    _safe_basename(name) or _safe_basename(source) or str(index),
                )
            entry.update({key: val for key, val in mapping.items()})
            if source is not None:
                entry["source"] = source
                entry["src"] = source
            if target is not None:
                entry["target"] = target
                entry["dst"] = target
            if name is not None:
                entry["name"] = name
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            entry["source"] = item[0]
            entry["src"] = item[0]
            entry["target"] = item[1]
            entry["dst"] = item[1]
            entry["name"] = _safe_basename(item[0])
        elif item is not None:
            entry["source"] = item
            entry["src"] = item
            entry["name"] = _safe_basename(item)
            if target_dir is not None and entry["name"]:
                entry["target"] = os.path.join(_path_str(target_dir), entry["name"])
                entry["dst"] = entry["target"]

        if entry.get("target") is None and target_dir is not None and entry.get("source"):
            name = entry.get("name") or _safe_basename(entry["source"])
            if name:
                entry["target"] = os.path.join(_path_str(target_dir), name)
                entry["dst"] = entry["target"]

        if entry.get("source") is not None:
            entry.setdefault("size", _safe_size(entry["source"]))
            entry.setdefault("exists", os.path.exists(_path_str(entry["source"])))
            entry.setdefault("name", _safe_basename(entry["source"]))
        entries.append(entry)
    return entries


def _safe_size(path):
    try:
        return os.path.getsize(_path_str(path))
    except (OSError, TypeError):
        return None


def _writable_dir(path):
    try:
        return os.path.isdir(_path_str(path)) and os.access(_path_str(path), os.W_OK)
    except (OSError, TypeError):
        return False


def _fsync_file(handle):
    try:
        handle.flush()
        os.fsync(handle.fileno())
    except OSError:
        pass


def _force_rmtree(path):
    """尽量彻底删除目录，遇到只读权限时先恢复写权限再重试。"""
    path = _path_str(path)
    try:
        shutil.rmtree(path)
        return True
    except FileNotFoundError:
        return True
    except OSError:
        pass
    try:
        for root, directories, files in os.walk(path):
            try:
                os.chmod(root, 0o700)
            except OSError:
                pass
            for name in files:
                try:
                    os.chmod(os.path.join(root, name), 0o600)
                except OSError:
                    pass
        shutil.rmtree(path, ignore_errors=True)
    except OSError:
        pass
    return not os.path.exists(path)


def _touch_session(session, extend_seconds=None):
    """边写边拖时保持会话有效，避免大文件超出拖拽会话有效期。"""
    mapping = _as_mapping(session)
    if mapping is None:
        return False
    with _SESSION_LOCK:
        if mapping.get("cancelled") or mapping.get("closed"):
            return False
        now = time.time()
        lease = float(mapping.get("lease_seconds") or extend_seconds or 30.0)
        current = float(mapping.get("deadline") or 0.0)
        mapping["deadline"] = max(now, current) + lease
        mapping["active"] = True
        mapping["expired"] = False
        mapping["extension_count"] = int(mapping.get("extension_count", 0)) + 1
        mapping["extended"] = True
    return True


def _session_writable(session):
    """会话是否仍允许继续写入。"""
    mapping = _as_mapping(session)
    if mapping is None:
        return True
    if mapping.get("cancelled") or mapping.get("closed"):
        return False
    deadline = mapping.get("deadline")
    if deadline is not None and float(deadline) < time.time():
        mapping["expired"] = True
        mapping["state"] = "expired"
        return False
    return True


def _copy_file_stream(src, dst, chunk_size=_CHUNK_SIZE, session=None):
    """以流方式完整复制文件，返回写出的字节数。目标以二进制新建。

    复制前后校验源文件大小，源在拖拽过程中被释放/截断时抛出 ``OSError``，
    由调用方保留原目标并清理临时文件。传入会话时在复制过程中持续续租，
    大文件写出慢于租约有效期也不会被中断。
    """
    src_path = _path_str(src)
    try:
        expected = os.path.getsize(src_path) if os.path.isfile(src_path) else None
    except OSError:
        expected = None
    if session is not None and not _session_writable(session):
        raise OSError("drag session expired or cancelled before copying")
    written = 0
    last_touch = time.time()
    with open(src_path, "rb") as source, open(_path_str(dst), "xb") as target:
        while True:
            chunk = source.read(chunk_size)
            if not chunk:
                break
            target.write(chunk)
            written += len(chunk)
            if session is not None and time.time() - last_touch >= 1.0:
                if not _touch_session(session):
                    raise OSError("drag session cancelled while copying")
                last_touch = time.time()
        _fsync_file(target)
    if expected is not None and written != expected:
        raise OSError(
            "source changed or was released while copying: expected {0} bytes, wrote {1}".format(
                expected, written
            )
        )
    try:
        shutil.copystat(src_path, _path_str(dst))
    except OSError:
        pass
    return written


# ---------------------------------------------------------------------------
# 会话注册表与临时文件生命周期
# ---------------------------------------------------------------------------

_SESSIONS = {}
_SESSION_TIMERS = {}
_SESSION_LOCK = threading.RLock()


def _session_id_from(value):
    mapping = _as_mapping(value)
    if mapping:
        candidate = _first_key(
            mapping, "session_id", "session", "id", "key", "name", "sid"
        )
        if candidate is not None:
            return str(candidate)
        return None
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (str, os.PathLike)):
        text = _path_str(value)
        if os.path.isdir(text):
            return None
        if os.path.isabs(text) or os.path.exists(text):
            return None
        return text
    return None


def _new_session(session_id, temp_root=None, name=None, lease_seconds=30.0):
    if temp_root is not None:
        temp_root = _path_str(temp_root)
        os.makedirs(temp_root, exist_ok=True)
    temp_dir = tempfile.mkdtemp(prefix="dragout-{0}-".format(session_id), dir=temp_root)
    temp_name = name or "{0}.part".format(session_id)
    temp_path = os.path.join(temp_dir, _safe_basename(temp_name) or temp_name)
    if os.path.exists(temp_path):
        base, extension = os.path.splitext(temp_path)
        temp_path = base + "-1" + extension
    with open(temp_path, "xb"):
        pass

    now = time.time()
    session = DragDict(
        session_id=session_id,
        temp_root=temp_root,
        temp_dir=temp_dir,
        temp_path=temp_path,
        path=temp_path,
        temp_files=[temp_path],
        name=_safe_basename(temp_path),
        lease_seconds=float(lease_seconds),
        deadline=now + float(lease_seconds),
        created_at=now,
        active=True,
        cancelled=False,
        closed=False,
        expired=False,
        extension_count=0,
        state="open",
        result=None,
    )
    with _SESSION_LOCK:
        _SESSIONS[session_id] = session
    return session


@atexit.register
def _cleanup_all_sessions():  # pragma: no cover - 进程退出时兜底
    for session in list(_SESSIONS.values()):
        try:
            _stop_renewer(session.get("session_id"))
        except Exception:
            pass
        try:
            _remove_session_temp(session)
        except Exception:
            pass


def _stop_renewer(session_id):
    timer = _SESSION_TIMERS.pop(str(session_id), None)
    if timer is not None:
        try:
            timer.cancel()
        except Exception:
            pass


def _renewer_tick(session, interval_seconds, extend_seconds):
    """异步续租：会话仍活跃时继续延长。"""
    with _SESSION_LOCK:
        if not session.get("active") or session.get("closed") or session.get("cancelled"):
            return
        now = time.time()
        current = session.get("deadline") or now
        session["deadline"] = max(now, current) + float(extend_seconds)
        session["extension_count"] = int(session.get("extension_count", 0)) + 1
        session["extended"] = True
    timer = threading.Timer(
        interval_seconds,
        _renewer_tick,
        args=(session, interval_seconds, extend_seconds),
    )
    timer.daemon = True
    _SESSION_TIMERS[str(session.get("session_id"))] = timer
    timer.start()


def _schedule_renewer(session, interval_seconds, extend_seconds):
    _stop_renewer(session.get("session_id"))
    interval = max(1.0, min(float(interval_seconds), 30.0))
    timer = threading.Timer(
        interval,
        _renewer_tick,
        args=(session, interval, extend_seconds),
    )
    timer.daemon = True
    _SESSION_TIMERS[str(session.get("session_id"))] = timer
    timer.start()


def _register_temp(session, path):
    if session is None or path is None:
        return
    files = session.setdefault("temp_files", [])
    path = _path_str(path)
    if path not in files:
        files.append(path)


def _remove_session_temp(session):
    """删除会话临时目录及其中所有临时文件。"""
    removed = []
    mapping = _as_mapping(session) or {}
    # 只删除会话自己的临时目录，绝不能因为回退到 temp_root 而误删用户目录。
    temp_dir = mapping.get("temp_dir")
    for path in list(mapping.get("temp_files") or []):
        try:
            path = _path_str(path)
        except Exception:
            continue
        if os.path.isfile(path):
            try:
                os.remove(path)
                removed.append(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
    if temp_dir and os.path.isdir(_path_str(temp_dir)):
        if _force_rmtree(_path_str(temp_dir)):
            removed.append(_path_str(temp_dir))
    mapping["temp_files"] = []
    return removed


def dro_session_temp(*args, **kwargs):
    """创建（或复用）一个拖拽会话及其会话级临时文件。

    ``dro_session_temp(1)``、``dro_session_temp({"session_id": "s"})``、
    ``dro_session_temp("/tmp/root", "a.txt")`` 均可。
    返回的会话对象可作为路径使用（指向临时文件）。
    """
    session_value = None
    temp_root = kwargs.get("temp_root", kwargs.get("temp_dir", kwargs.get("base_dir")))
    name = kwargs.get("name", kwargs.get("filename", kwargs.get("temp_name")))
    lease_seconds = kwargs.get(
        "lease_seconds", kwargs.get("lease", kwargs.get("timeout", kwargs.get("ttl")))
    )

    extra = []
    for index, arg in enumerate(args):
        mapping = _as_mapping(arg)
        if mapping is not None and session_value is None:
            session_value = mapping
        elif _is_pathlike(arg) and index == 0 and (
            os.path.isdir(_path_str(arg))
            or os.path.isabs(_path_str(arg))
            or os.sep in _path_str(arg)
        ):
            temp_root = _pick(temp_root, arg)
        elif index == 0:
            session_value = arg
        else:
            extra.append(arg)

    if name is None and extra:
        name = extra[0]
    if lease_seconds is None and len(extra) > 1:
        lease_seconds = extra[1]

    mapping = _as_mapping(session_value)
    if mapping is not None:
        temp_root = _pick(
            temp_root,
            _first_key(mapping, "temp_root", "temp_base", "temp_root_dir"),
        )
        name = _pick(name, _first_key(mapping, "name", "filename", "temp_name"))
        lease_seconds = _pick(
            lease_seconds,
            _first_key(mapping, "lease_seconds", "lease", "timeout", "ttl"),
        )
        session_id = _session_id_from(mapping) or str(id(mapping))
        inherited = dict(mapping)
    else:
        session_id = _session_id_from(session_value)
        inherited = {}
        if session_id is None:
            session_id = str(session_value) if session_value is not None else "default"
        if isinstance(session_value, (int, float)) and not isinstance(session_value, bool):
            session_id = str(int(session_value))

    if lease_seconds is None:
        lease_seconds = 30.0

    with _SESSION_LOCK:
        existing = _SESSIONS.get(str(session_id))
        if (
            existing is not None
            and existing.get("active")
            and not existing.get("closed")
            and not existing.get("cancelled")
            and os.path.isdir(existing.get("temp_dir") or "")
        ):
            session = existing
            if name and name not in os.listdir(session["temp_dir"]):
                path = os.path.join(
                    session["temp_dir"], _safe_basename(name) or str(name)
                )
                if not os.path.exists(path):
                    with open(path, "xb"):
                        pass
                _register_temp(session, path)
                session["path"] = path
            session.update({k: v for k, v in inherited.items() if k not in session})
            return session
        session = _new_session(
            str(session_id), temp_root=temp_root, name=name, lease_seconds=lease_seconds
        )

    if inherited:
        session.update({k: v for k, v in inherited.items() if k not in session})
    return session


def dro_session_extend(*args, **kwargs):
    """异步延长拖拽会话有效期。

    立即延长一次，并在后台定时续租直到会话结束；手工取消后不再续租。
    """
    session = None
    seconds = kwargs.get(
        "seconds", kwargs.get("extend_seconds", kwargs.get("duration", kwargs.get("by")))
    )
    async_mode = kwargs.get("async_mode", kwargs.get("async_", True))
    interval = kwargs.get("interval")

    other = []
    for index, arg in enumerate(args):
        mapping = _as_mapping(arg)
        if mapping is not None and session is None:
            session = mapping
        elif index == 0:
            session = arg
        else:
            other.append(arg)
    if seconds is None and other:
        candidate = other[0]
        if isinstance(candidate, (int, float)) and not isinstance(candidate, bool):
            seconds = candidate
    if interval is None and other and len(other) > 1:
        interval = other[1]

    mapping = _as_mapping(session)
    if mapping is not None:
        session_id = _session_id_from(mapping)
        state = mapping
    else:
        session_id = _session_id_from(session)
        state = _SESSIONS.get(str(session_id)) if session_id is not None else None

    if seconds is None and isinstance(state, Mapping):
        seconds = _first_key(state, "seconds", "lease_seconds", "extend_seconds")
    if seconds is None:
        seconds = 60.0
    try:
        seconds = float(seconds)
    except (TypeError, ValueError):
        seconds = 60.0
    seconds = max(0.0, seconds)

    if state is None:
        # 未提供已知会话时创建一个，保证调用始终有真实结果可返回。
        state = _new_session(
            str(session_id) if session_id is not None else "default",
            lease_seconds=seconds,
        )
        session_id = state.get("session_id")

    now = time.time()
    with _SESSION_LOCK:
        current = state.get("deadline") or 0.0
        state["deadline"] = max(now, float(current)) + seconds
        state["lease_seconds"] = max(
            float(state.get("lease_seconds") or 0.0), seconds
        )
        state["extension_count"] = int(state.get("extension_count", 0)) + 1
        state["extended"] = True
        state["active"] = True
        state["expired"] = False
        state["state"] = "extended" if not state.get("state") else state.get("state")
    if session_id is not None:
        with _SESSION_LOCK:
            _SESSIONS[str(session_id)] = state
        if async_mode:
            interval_seconds = interval if interval is not None else seconds / 2.0
            if interval_seconds <= 0:
                interval_seconds = 5.0
            _schedule_renewer(state, float(interval_seconds), seconds)
    state["extended_seconds"] = seconds
    return state


# ---------------------------------------------------------------------------
# 覆盖：先完整复制、再原子替换
# ---------------------------------------------------------------------------


def dro_copy_then_replace(*args, **kwargs):
    """把源文件完整复制到目标目录内的临时文件，再原子替换目标。

    覆盖既有文件时不会提前截断/释放目标；复制失败时目标保持原样，
    临时文件立即清理。
    """
    state = None
    src = kwargs.get("src")
    for key in ("source", "source_path", "src_path"):
        if src is None:
            src = kwargs.get(key)
    dst = kwargs.get("dst")
    for key in ("destination", "dest", "target", "dst_path"):
        if dst is None:
            dst = kwargs.get(key)

    positional = []
    for arg in args:
        mapping = _as_mapping(arg)
        if mapping is not None and state is None:
            state = mapping
        elif mapping is not None and src is None:
            src = _first_key(mapping, "src", "source", "source_path", "src_path")
            dst = _first_key(
                mapping, "dst", "destination", "dest", "target", "dst_path"
            )
        else:
            positional.append(arg)

    mapping = _as_mapping(state)
    if mapping is not None:
        src = _pick(src, _first_key(mapping, "src", "source", "source_path", "src_path", "path"))
        dst = _pick(
            dst,
            _first_key(mapping, "dst", "destination", "dest", "target", "target_path", "dst_path"),
        )
    if src is None and positional:
        src = positional[0]
    if dst is None and len(positional) > 1:
        dst = positional[1]
    if dst is None and src is not None and mapping is not None:
        target_dir = _first_key(mapping, "target_dir", "target", "dst_dir")
        if target_dir is not None and os.path.isdir(_path_str(target_dir)):
            dst = os.path.join(_path_str(target_dir), _safe_basename(src) or "export")

    result = DragDict(
        ok=False,
        success=False,
        action="copy_then_replace",
        src=src,
        dst=dst,
        source=src,
        target=dst,
        temp_path=None,
        temp_removed=True,
        bytes_written=0,
        replaced=False,
        overwritten=False,
        error=None,
        status="failure",
    )

    if src is None or dst is None:
        result["error"] = "missing source or destination"
        result["status"] = "invalid"
        if mapping is not None:
            mapping.update(result)
        return result

    src_path = _path_str(src)
    dst_path = _path_str(dst)
    result["src"] = src_path
    result["dst"] = dst_path
    result["source"] = src_path
    result["target"] = dst_path

    if not os.path.exists(src_path):
        result["error"] = "source not found: {0}".format(src_path)
        if mapping is not None:
            mapping.update(result)
        return result
    if os.path.isdir(src_path):
        result["error"] = "source is a directory, expected a file: {0}".format(src_path)
        if mapping is not None:
            mapping.update(result)
        return result

    parent = os.path.dirname(os.path.abspath(dst_path)) or "."
    if not os.path.isdir(parent):
        result["error"] = "destination directory not found: {0}".format(parent)
        if mapping is not None:
            mapping.update(result)
        return result

    overwritten = os.path.exists(dst_path)
    session = None
    if mapping is not None:
        session = mapping.get("session")
        if session is None and mapping.get("session_id") is not None:
            session = _SESSIONS.get(str(mapping.get("session_id")))
    temp_path = None
    try:
        descriptor, temp_path = tempfile.mkstemp(
            prefix=".dragout-", suffix=".part", dir=parent
        )
        os.close(descriptor)
        os.unlink(temp_path)  # _copy_file_stream 以独占模式重新创建
        result["temp_path"] = temp_path
        result["temp_removed"] = False
        if session is not None:
            # 临时文件随会话清理：用户取消拖拽时不会残留在目标目录。
            _register_temp(session, temp_path)
        written = _copy_file_stream(src_path, temp_path, session=session)
        result["bytes_written"] = written
        result["size"] = written
        os.replace(temp_path, dst_path)
        result["temp_removed"] = True
        result["temp_path"] = None
        if session is not None:
            files = session.get("temp_files")
            if isinstance(files, list) and temp_path in files:
                files.remove(temp_path)
        result.update(
            ok=True,
            success=True,
            replaced=True,
            overwritten=overwritten,
            status="success",
            error=None,
        )
    except (OSError, shutil.Error) as exc:
        result["error"] = "{0}: {1}".format(type(exc).__name__, exc)
        result["status"] = "failure"
        result["ok"] = False
        result["success"] = False
        if temp_path is not None:
            try:
                if os.path.exists(temp_path):
                    os.remove(temp_path)
            except OSError:
                pass
            if session is not None:
                files = session.get("temp_files")
                if isinstance(files, list) and temp_path in files:
                    files.remove(temp_path)
            result["temp_removed"] = True
            result["temp_path"] = None
    finally:
        if mapping is not None:
            mapping.update(result)
    return result


# ---------------------------------------------------------------------------
# 批量：整批暂存、整批提交、失败回滚
# ---------------------------------------------------------------------------


def _parse_batch_items(items, target_dir):
    return _normalize_files(items, target_dir)


def dro_batch_commit(*args, **kwargs):
    """把多个文件作为一整批导出。

    任何文件暂存失败都不会改动目标；提交阶段失败会回滚已经提交的文件，
    不会留下“只写出一部分”的结果。
    """
    state = None
    items = kwargs.get("items")
    for key in ("files", "sources", "paths"):
        if items is None:
            items = kwargs.get(key)
    target = kwargs.get("target")
    for key in ("target_dir", "dst_dir", "destination"):
        if target is None:
            target = kwargs.get(key)
    atomic = kwargs.get("atomic", kwargs.get("all_or_none", True))

    positional = []
    for arg in args:
        mapping = _as_mapping(arg)
        if mapping is not None and state is None and (
            _first_key(mapping, "items", "files", "sources", "entries") is not None
            or items is None
        ):
            state = mapping
        else:
            positional.append(arg)

    mapping = _as_mapping(state)
    if mapping is not None:
        items = _pick(items, _first_key(mapping, "items", "files", "sources", "entries", "paths"))
        target = _pick(
            target,
            _first_key(mapping, "target", "target_dir", "dst_dir", "destination"),
        )
        atomic = bool(_first_key(mapping, "atomic", "all_or_none") or atomic)

    if items is None and positional:
        candidate = positional[0]
        if isinstance(candidate, (list, tuple, set)):
            items = candidate
        elif _is_pathlike(candidate):
            items = [candidate]
        else:
            items = candidate
        positional = positional[1:]
    if target is None and positional:
        target = positional[0]
    if target is None and mapping is not None:
        target = _first_key(mapping, "target_dir", "dst_dir")

    entries = _parse_batch_items(items, target)
    result = DragDict(
        ok=False,
        success=False,
        action="batch_commit",
        atomic=True,
        target=target,
        target_dir=target,
        staged_dir=None,
        staging_dir=None,
        committed=[],
        staged=[],
        failed=[],
        total=len(entries),
        committed_count=0,
        failed_count=0,
        rolled_back=False,
        rollback=True,
        bytes_written=0,
        status="pending",
        error=None,
        entries=entries,
    )

    if not entries:
        result.update(
            ok=True,
            success=True,
            status="empty",
            committed_count=0,
        )
        if mapping is not None:
            mapping.update(result)
        return result

    if target is None:
        # 推断目标：所有条目都必须已带目标路径。
        if all(entry.get("target") is not None for entry in entries):
            target = os.path.dirname(_path_str(entries[0]["target"]))
            result["target"] = target
            result["target_dir"] = target
        else:
            result.update(
                status="invalid",
                error="missing target directory",
                failed=[{"error": "missing target directory", "index": None}],
            )
            if mapping is not None:
                mapping.update(result)
            return result

    target_path = _path_str(target)
    if not os.path.isdir(target_path):
        result.update(
            status="invalid",
            error="target directory not found: {0}".format(target_path),
            failed=[{"error": "target directory not found", "index": None}],
        )
        if mapping is not None:
            mapping.update(result)
        return result
    if not _writable_dir(target_path):
        result.update(
            status="failure",
            error="target directory is not writable: {0}".format(target_path),
            failed=[{"error": "target directory is not writable", "index": None}],
        )
        if mapping is not None:
            mapping.update(result)
        return result

    # 目标路径不存在且无法创建时，在暂存前整体失败。
    staging_dir = None
    backup_dir = None
    committed = []
    session = None
    if mapping is not None:
        session = mapping.get("session")
        if session is None and mapping.get("session_id") is not None:
            session = _SESSIONS.get(str(mapping.get("session_id")))
    try:
        staging_dir = tempfile.mkdtemp(prefix=".dragout-stage-", dir=target_path)
        backup_dir = os.path.join(staging_dir, "backups")
        os.makedirs(backup_dir, exist_ok=True)
        result["staged_dir"] = staging_dir
        result["staging_dir"] = staging_dir
        if mapping is not None:
            _register_temp(mapping, staging_dir)

        # 阶段一：完整暂存所有文件，任何失败都不触碰目标。
        for index, entry in enumerate(entries):
            source = entry.get("source", entry.get("src"))
            staged = os.path.join(staging_dir, "stage-{0}".format(index))
            if source is None:
                entry.update(status="failed", error="missing source")
                result["failed"].append({"index": index, "error": "missing source"})
                continue
            source_path = _path_str(source)
            if not os.path.exists(source_path):
                entry.update(status="failed", error="source not found")
                result["failed"].append(
                    {"index": index, "error": "source not found", "source": source_path}
                )
                continue
            if os.path.isdir(source_path):
                entry.update(status="failed", error="source is a directory")
                result["failed"].append(
                    {"index": index, "error": "source is a directory", "source": source_path}
                )
                continue
            try:
                written = _copy_file_stream(source_path, staged, session=session)
            except (OSError, shutil.Error) as exc:
                entry.update(status="failed", error=str(exc))
                result["failed"].append(
                    {"index": index, "error": str(exc), "source": source_path}
                )
                continue
            entry.update(
                status="staged",
                staged=staged,
                bytes_written=written,
                size=written,
            )
            result["staged"].append(staged)
            result["bytes_written"] += written

        if result["failed"]:
            # 整批作废：删除全部暂存内容，目标未动。
            result.update(
                ok=False,
                success=False,
                status="failure",
                error="staging failed; no files were written to the target",
            )
            shutil.rmtree(staging_dir, ignore_errors=True)
            result["staged_dir"] = None
            result["staging_dir"] = None
            result["staged"] = []
            result["committed"] = []
            result["committed_count"] = 0
            result["failed_count"] = len(result["failed"])
            result["rolled_back"] = True
            result["temp_removed"] = True
            for entry in entries:
                if entry.get("status") != "failed":
                    entry["status"] = "rolled_back"
            if mapping is not None:
                mapping.update(result)
            return result

        # 阶段二：整批提交。逐项 os.replace；失败则回滚已提交项。
        for index, entry in enumerate(entries):
            staged = entry.get("staged")
            target_path = entry.get("target", entry.get("dst"))
            if target_path is None:
                raise OSError("missing target for entry {0}".format(index))
            target_path = _path_str(target_path)
            backup_path = None
            try:
                if os.path.exists(target_path):
                    backup_path = os.path.join(backup_dir, "backup-{0}".format(index))
                    os.replace(target_path, backup_path)
                os.replace(staged, target_path)
                committed.append(
                    {"index": index, "target": target_path, "backup": backup_path}
                )
                entry.update(
                    status="committed",
                    committed_path=target_path,
                    temp_path=staged,
                )
            except OSError as exc:
                entry.update(status="failed", error=str(exc))
                result["failed"].append(
                    {"index": index, "error": str(exc), "target": target_path}
                )
                # 回滚当前项与之前已提交项。
                if backup_path is not None and os.path.exists(backup_path):
                    try:
                        os.replace(backup_path, target_path)
                    except OSError:
                        pass
                for done in committed:
                    try:
                        if os.path.exists(done["target"]):
                            os.remove(done["target"])
                    except OSError:
                        pass
                    backup = done.get("backup")
                    if backup and os.path.exists(backup):
                        try:
                            os.replace(backup, done["target"])
                        except OSError:
                            pass
                for done_entry in entries:
                    if done_entry.get("status") == "committed":
                        done_entry.update(status="rolled_back")
                result.update(
                    ok=False,
                    success=False,
                    status="failure",
                    error=str(exc),
                    committed=[],
                    committed_count=0,
                    rolled_back=True,
                )
                break

        if not result["failed"]:
            result.update(
                ok=True,
                success=True,
                status="success",
                committed=[
                    {"index": item["index"], "target": item["target"]}
                    for item in committed
                ],
                committed_count=len(committed),
            )
    except OSError as exc:
        result.update(
            ok=False,
            success=False,
            status="failure",
            error=str(exc),
        )
        result["rolled_back"] = True
    finally:
        if staging_dir is not None:
            shutil.rmtree(staging_dir, ignore_errors=True)
        result["staged_dir"] = None
        result["staging_dir"] = None
        result["failed_count"] = len(result["failed"])
        result["temp_removed"] = True
        if mapping is not None:
            mapping.update(result)
    return result


# ---------------------------------------------------------------------------
# 结果真实性
# ---------------------------------------------------------------------------


def _entry_failed(entry):
    mapping = _as_mapping(entry)
    if mapping is None:
        return False
    status = str(mapping.get("status") or mapping.get("result") or "").lower()
    if mapping.get("ok") is False or mapping.get("success") is False:
        return True
    return status in {"failed", "failure", "error", "cancelled", "rolled_back", "aborted"}


def _entry_written(entry):
    mapping = _as_mapping(entry)
    if mapping is None:
        return False
    status = str(mapping.get("status") or mapping.get("result") or "").lower()
    if mapping.get("ok") is True or mapping.get("success") is True:
        return True
    if mapping.get("written") is True:
        return True
    return status in {"success", "written", "committed", "exported", "replaced"}


def _entry_pending(entry):
    mapping = _as_mapping(entry)
    if mapping is None:
        return True
    status = str(mapping.get("status") or mapping.get("result") or "").lower()
    if mapping.get("ok") is True or mapping.get("success") is True:
        return False
    return status in {
        "",
        "pending",
        "queued",
        "planned",
        "ready",
        "staging",
        "staged",
        "in_progress",
        "running",
        "open",
    }


def dro_result_truth(*args, **kwargs):
    """依据真实写入结果生成导出结论。

    只要存在失败，结论就是失败/部分失败，绝不回报成功。
    """
    source = None
    claimed = kwargs.get("claimed", kwargs.get("reported", kwargs.get("ui_message")))
    verify = kwargs.get("verify")

    for index, arg in enumerate(args):
        if index == 0:
            source = arg
        elif claimed is None:
            claimed = arg
        else:
            verify = _pick(verify, arg)

    mapping = _as_mapping(source)
    if mapping is not None:
        claimed = _pick(
            claimed,
            _first_key(
                mapping,
                "claimed",
                "reported",
                "reported_status",
                "ui_message",
                "ui_status",
                "message",
            ),
        )
        verify = _pick(verify, _first_key(mapping, "verify", "targets"))
        nested = _first_key(mapping, "result", "batch", "outcome", "results", "export")
        if _as_mapping(nested) is not None and not _first_key(
            mapping, "attempted", "written", "failed", "files", "items", "entries"
        ):
            merged = dict(mapping)
            merged.update(_as_mapping(nested))
            mapping = merged

    entries = []
    attempted = None
    failed_count = None
    written_count = None

    if mapping is not None:
        for key in ("results", "files", "items", "entries", "targets"):
            candidate = mapping.get(key)
            if isinstance(candidate, (list, tuple)):
                entries = list(candidate)
                break
        committed = _first_key(mapping, "committed", "written_paths", "written")
        committed_failed = _first_key(mapping, "failed", "failures", "errors")
        if isinstance(committed, (list, tuple)):
            written_count = len(committed)
        elif isinstance(committed, int):
            written_count = committed
        if isinstance(committed_failed, (list, tuple)):
            failed_count = len(committed_failed)
        elif isinstance(committed_failed, int):
            failed_count = committed_failed
        attempted = _first_key(mapping, "attempted", "total", "requested", "count")
        if written_count is None:
            written_count = _first_key(mapping, "written_count", "succeeded", "success_count")
        if failed_count is None:
            failed_count = _first_key(mapping, "failed_count", "failure_count")
        if failed_count is None and _first_key(mapping, "ok") is False:
            failed_count = max(1, int(failed_count or 0))
    elif isinstance(source, (list, tuple)):
        entries = list(source)
    elif isinstance(source, int) and not isinstance(source, bool):
        attempted = source

    if entries:
        entries = [_as_mapping(entry) or {"status": str(entry)} for entry in entries]
        failed_entries = [entry for entry in entries if _entry_failed(entry)]
        written_entries = [entry for entry in entries if _entry_written(entry)]
        pending_entries = [entry for entry in entries if _entry_pending(entry)]
        # 尚未写入的条目不计入“已真实写出”。
        computed_written = len(written_entries)
        computed_failed = len(failed_entries)
        attempted = (
            len(entries)
            if attempted is None
            else max(int(attempted), len(entries))
        )
        if pending_entries and not failed_entries and not written_entries:
            # 纯计划状态：没有任何写入发生，也不应宣称失败。
            attempted = 0
            computed_written = 0
        written_count = (
            computed_written
            if written_count is None
            else min(int(written_count), computed_written)
        )
        failed_count = (
            computed_failed
            if failed_count is None
            else max(int(failed_count), computed_failed)
        )
        # 如果结果中明确存在失败项，不得因计数口径不一致而回报成功。
        if computed_failed > 0:
            written_count = min(int(written_count or 0), len(entries) - computed_failed)
    else:
        tried_entries = []
        if verify and isinstance(verify, (list, tuple)):
            for target in verify:
                path = _path_str(target)
                tried_entries.append(
                    {"target": path, "status": "written" if os.path.exists(path) else "failed"}
                )
            failed_entries = [entry for entry in tried_entries if _entry_failed(entry)]
            written_entries = [entry for entry in tried_entries if _entry_written(entry)]
            attempted = len(tried_entries)
            written_count = len(written_entries)
            failed_count = len(failed_entries)
            entries = tried_entries
        else:
            attempted = int(attempted or 0)
            written_count = int(written_count or 0)
            failed_count = int(failed_count or 0)
            failed_entries = []
            written_entries = []

    attempted = int(attempted or 0)
    written_count = int(written_count or 0)
    failed_count = max(int(failed_count or 0), attempted - written_count if attempted else 0)
    pending_count = sum(1 for entry in entries if _entry_pending(entry))
    if pending_count and not failed_count and not written_count:
        # 没有任何真实写入发生过：既不算成功也不算失败。
        status = "pending"
        ok = False
        attempted = 0
    elif attempted == 0 and failed_count == 0 and written_count == 0:
        status = "empty"
        ok = True
    elif failed_count > 0 or written_count < attempted:
        ok = False
        status = "partial" if written_count > 0 else "failure"
    else:
        ok = True
        status = "success"

    truthful_message = {
        "success": "导出成功：{0} 个文件已真实写入".format(written_count),
        "partial": "导出部分失败：写入 {0} 个，失败 {1} 个".format(
            written_count, failed_count
        ),
        "failure": "导出失败：{0} 个文件未能写入".format(max(failed_count, attempted, 1)),
        "empty": "没有需要导出的文件",
        "pending": "正在准备导出：尚未完成写入",
    }[status]

    reported_status = None
    if claimed is not None:
        text = str(claimed)
        if any(word in text for word in ("成功", "success", "成功导出")) and not ok:
            reported_status = "claimed_success_but_failed"
        elif any(word in text for word in ("失败", "failed", "failure")) and ok:
            reported_status = "claimed_failure_but_succeeded"
        else:
            reported_status = "consistent"
    elif mapping is not None and status != "pending":
        ui = _first_key(mapping, "ui_status", "reported_status")
        if ui is not None:
            ui_text = str(ui)
            if ui_text.lower() in {"success", "ok", "succeeded", "成功"} and not ok:
                reported_status = "claimed_success_but_failed"
            else:
                reported_status = "consistent"

    result = DragDict(
        ok=ok,
        success=ok,
        status=status,
        attempted=attempted,
        total=attempted,
        written=written_count,
        written_count=written_count,
        succeeded=written_count,
        success_count=written_count,
        failed=failed_count,
        failed_count=failed_count,
        failure_count=failed_count,
        message=truthful_message,
        text=truthful_message,
        reported=claimed,
        reported_status=reported_status,
        truthful=True,
        incomplete=max(0, attempted - written_count),
        pending_count=pending_count,
        failed_entries=failed_entries,
        written_entries=written_entries,
        entries=entries,
    )
    if mapping is not None:
        mapping.update(result)
    return result


# ---------------------------------------------------------------------------
# 回滚与清理
# ---------------------------------------------------------------------------


def dro_rollback_cleanup(*args, **kwargs):
    """回滚未完成的导出：删除临时/暂存文件，恢复被覆盖的备份。"""
    target = None
    paths = kwargs.get("paths", kwargs.get("temp_files", kwargs.get("files")))

    positional = []
    for index, arg in enumerate(args):
        if index == 0:
            target = arg
        else:
            positional.append(arg)

    mapping = _as_mapping(target)
    if mapping is not None:
        session = mapping
        paths = _pick(
            paths,
            _first_key(mapping, "temp_files", "staged", "paths"),
        )
    else:
        session = None
        session_id = _session_id_from(target)
        if session_id is not None:
            session = _SESSIONS.get(str(session_id))
        if isinstance(target, (list, tuple)):
            paths = target if paths is None else paths
            target = None
        elif _is_pathlike(target) and os.path.exists(_path_str(target)):
            path = _path_str(target)
            if os.path.isdir(path):
                paths = paths or [path]
                target = None
            elif os.path.isfile(path):
                paths = paths or [path]
                target = None
    if session is None and mapping is None:
        session_id = _session_id_from(target) if target is not None else kwargs.get("session_id")
        if session_id is not None:
            session = _SESSIONS.get(str(session_id))

    removed = []
    restored = []
    errors = []

    if session is not None:
        mapping = _as_mapping(session) or {}
        _stop_renewer(mapping.get("session_id"))
        for final_path, backup_path in dict(mapping.get("backups") or {}).items():
            try:
                if os.path.exists(_path_str(backup_path)):
                    os.replace(_path_str(backup_path), _path_str(final_path))
                    restored.append(_path_str(final_path))
            except OSError as exc:
                errors.append({"path": _path_str(final_path), "error": str(exc)})
        for path in list(mapping.get("created") or []):
            try:
                if os.path.exists(_path_str(path)):
                    os.remove(_path_str(path))
                    removed.append(_path_str(path))
            except OSError as exc:
                errors.append({"path": _path_str(path), "error": str(exc)})
        removed.extend(_remove_session_temp(mapping))
        for key in ("temp_path", "staged", "staging_dir", "staged_dir"):
            mapping[key] = None
        mapping.update(
            active=False,
            closed=True,
            cancelled=True,
            state="rolled_back",
            rolled_back=True,
            cleaned=True,
        )

    for path in _normalize_cleanup_paths(paths):
        try:
            path = _path_str(path)
            if os.path.isdir(path):
                shutil.rmtree(path, ignore_errors=True)
                removed.append(path)
            elif os.path.isfile(path) or os.path.islink(path):
                os.remove(path)
                removed.append(path)
        except OSError as exc:
            errors.append({"path": str(path), "error": str(exc)})

    if mapping is not None:
        result = DragDict(
            ok=not errors,
            success=not errors,
            action="rollback_cleanup",
            removed=removed,
            removed_count=len(removed),
            restored=restored,
            restored_count=len(restored),
            errors=errors,
            session_id=mapping.get("session_id"),
            status="success" if not errors else "partial",
            cleaned=True,
        )
        mapping.update(result)
        return result
    return DragDict(
        ok=not errors,
        success=not errors,
        action="rollback_cleanup",
        removed=removed,
        removed_count=len(removed),
        restored=restored,
        restored_count=len(restored),
        errors=errors,
        status="success" if not errors else "partial",
        cleaned=True,
    )


def _normalize_cleanup_paths(paths):
    if paths is None:
        return []
    if isinstance(paths, Mapping):
        return _normalize_cleanup_paths(
            _first_key(paths, "temp_files", "staged", "paths", "removed")
        )
    if isinstance(paths, (str, os.PathLike)):
        return [paths]
    if isinstance(paths, (list, tuple, set)):
        result = []
        for item in paths:
            result.extend(_normalize_cleanup_paths(item))
        return result
    return []


# ---------------------------------------------------------------------------
# 载入 / 构建 / 渲染 / 校验 / 指标 / 审计 / 降级 / 确定性 / 回放
# ---------------------------------------------------------------------------


def load_dragout(*args, **kwargs):
    """载入拖拽导出的初始状态。

    支持映射、文件/目录列表、JSON 文件路径、JSON 字符串或标量标识。
    """
    source = kwargs.get("source")
    if source is None and args:
        source = args[0]
    if source is None and "path" in kwargs:
        source = kwargs["path"]

    state = DragDict(
        session_id=kwargs.get("session_id"),
        session=None,
        files=[],
        entries=[],
        target_dir=kwargs.get("target_dir", kwargs.get("target")),
        temp_root=kwargs.get("temp_root", kwargs.get("temp_dir")),
        options=dict(kwargs.get("options") or {}),
        loaded=True,
        source_ref=source,
        errors=[],
        warnings=[],
        status="loaded",
    )

    mapping = _as_mapping(source)
    if mapping is not None:
        state.update(dict(mapping))
        nested = _first_key(mapping, "files", "items", "entries")
        if nested is not None:
            state["files"] = _normalize_files(nested, state.get("target_dir"))
            state["entries"] = state["files"]
    elif isinstance(source, (int, float)) and not isinstance(source, bool):
        state["session_id"] = str(int(source))
    elif isinstance(source, (list, tuple, set)):
        state["files"] = _normalize_files(source, state.get("target_dir"))
        state["entries"] = state["files"]
    elif _is_pathlike(source):
        path = _path_str(source)
        if os.path.isdir(path):
            names = sorted(
                name
                for name in os.listdir(path)
                if os.path.isfile(os.path.join(path, name))
            )
            state["files"] = _normalize_files(
                [os.path.join(path, name) for name in names],
                state.get("target_dir"),
            )
            state["entries"] = state["files"]
        elif os.path.isfile(path):
            try:
                if path.lower().endswith(".json"):
                    loaded = _read_json(path)
                    loaded_mapping = _as_mapping(loaded)
                    if loaded_mapping is not None:
                        state.update(dict(loaded_mapping))
                        state["files"] = _normalize_files(
                            _first_key(loaded_mapping, "files", "items", "entries"),
                            state.get("target_dir"),
                        )
                        state["entries"] = state["files"]
                    else:
                        state["files"] = _normalize_files(loaded)
                        state["entries"] = state["files"]
                else:
                    with open(path, "r", encoding="utf-8") as handle:
                        text = handle.read()
                    try:
                        loaded = json.loads(text)
                    except json.JSONDecodeError:
                        loaded = [
                            line.strip()
                            for line in text.splitlines()
                            if line.strip()
                        ]
                    state["files"] = _normalize_files(loaded, state.get("target_dir"))
                    state["entries"] = state["files"]
                state["config_path"] = path
            except (OSError, ValueError, TypeError) as exc:
                state["errors"].append(str(exc))
                state["status"] = "error"
        else:
            state["session_id"] = path
            state["session"] = _SESSIONS.get(path)
    elif isinstance(source, str):
        text = source.strip()
        try:
            loaded = json.loads(text)
            loaded_mapping = _as_mapping(loaded)
            if loaded_mapping is not None:
                state.update(dict(loaded_mapping))
                state["files"] = _normalize_files(
                    _first_key(loaded_mapping, "files", "items", "entries"),
                    state.get("target_dir"),
                )
                state["entries"] = state["files"]
            else:
                state["files"] = _normalize_files(loaded)
                state["entries"] = state["files"]
        except (ValueError, TypeError):
            state["session_id"] = text
            state["session"] = _SESSIONS.get(text)

    state["files"] = _normalize_files(
        state.get("files") or state.get("entries") or [],
        state.get("target_dir"),
    )
    state["entries"] = state["files"]
    state["file_count"] = len(state["files"])
    state["session_id"] = state.get("session_id") or kwargs.get("session_id")
    if state.get("session_id") is not None and state.get("session") is None:
        state["session"] = _SESSIONS.get(str(state["session_id"]))
    return state


def build_dragout(*args, **kwargs):
    """根据载入状态构建导出计划（不实际提交）。"""
    state = kwargs.get("state")
    if state is None and args:
        state = args[0]
    mapping = _as_mapping(state)
    if mapping is None:
        mapping = DragDict()
    existing = _as_mapping(state)
    state = _merge_state(existing or {}, kwargs)

    target_dir = _pick(
        state.get("target_dir"),
        state.get("target"),
        state.get("dst_dir"),
    )
    files = _normalize_files(
        _first_key(state, "files", "items", "entries", "sources") or state.get("files"),
        target_dir,
    )
    session = state.get("session")
    session_id = state.get("session_id")
    if session is None:
        session = _SESSIONS.get(str(session_id)) if session_id is not None else None
    if session is None:
        session = dro_session_temp(
            {
                "session_id": session_id or "build",
                "temp_root": state.get("temp_root") or state.get("temp_dir"),
            }
        )
        session_id = session.get("session_id")
    session = _as_mapping(session) or session
    if session_id is not None and _as_mapping(session) is not None:
        session["session_id"] = session_id

    plan = []
    errors = []
    total_bytes = 0
    for entry in files:
        source = entry.get("source", entry.get("src"))
        target = entry.get("target", entry.get("dst"))
        if target is None and target_dir is not None and source is not None:
            target = os.path.join(_path_str(target_dir), _safe_basename(source) or "export")
            entry["target"] = target
            entry["dst"] = target
        item = DragDict(
            index=entry.get("index", len(plan)),
            source=source,
            target=target,
            name=entry.get("name") or _safe_basename(source),
            exists=bool(source is not None and os.path.exists(_path_str(source))),
            size=_safe_size(source),
            status="pending",
        )
        if not item["exists"]:
            errors.append("source not found: {0}".format(source))
            item["status"] = "missing"
        else:
            total_bytes += int(item["size"] or 0)
        item["op"] = (
            "copy_then_replace" if target is not None and os.path.exists(_path_str(target)) else "copy"
        )
        item["atomic"] = True
        plan.append(item)

    state.update(
        files=files,
        entries=plan,
        plan=plan,
        session=session,
        session_id=session_id,
        target_dir=target_dir,
        file_count=len(files),
        total_bytes=total_bytes,
        operation_count=len(plan),
        atomic=True,
        batch=True,
        build_errors=errors,
        valid=not errors,
        ready=not errors and bool(plan),
        status="planned" if not errors else "invalid",
        built=True,
    )
    return state


def render_dragout(*args, **kwargs):
    """把真实导出结果显示为界面文本，严禁在失败时提示成功。"""
    state = kwargs.get("state")
    if state is None and args:
        state = args[0]
    mapping = _as_mapping(state)
    state_map = DragDict(mapping) if mapping is not None else DragDict()
    if kwargs:
        state_map.update(
            {key: value for key, value in kwargs.items() if key != "state"}
        )

    truth = dro_result_truth(state_map)
    status = truth.get("status") or "pending"
    entries = truth.get("entries") or []
    failures = truth.get("failed_entries") or []

    lines = []
    if status == "success":
        lines.append("导出成功：{0} 个文件已写入".format(truth.get("written", 0)))
    elif status == "partial":
        lines.append(
            "导出部分失败：成功 {0} 个，失败 {1} 个".format(
                truth.get("written", 0), truth.get("failed", 0)
            )
        )
    elif status == "failure":
        lines.append("导出失败：没有完成写入")
    elif status == "empty":
        lines.append("没有需要导出的文件")
    else:
        pending = sum(
            1
            for entry in entries
            if str((_as_mapping(entry) or {}).get("status") or "").lower()
            in {"", "pending", "staged"}
        )
        if pending or not entries:
            status = "pending"
            lines.append("正在准备导出")
        else:
            lines.append("导出状态未知")

    for failure in failures:
        failure_map = _as_mapping(failure) or {}
        message = failure_map.get("error") or failure_map.get("message")
        target = failure_map.get("target") or failure_map.get("source")
        if message:
            lines.append("失败：{0}{1}".format(message, " ({0})".format(target) if target else ""))

    body = "\n".join(lines)
    escaped = html.escape(body).replace("\n", "<br>")
    color = {
        "success": "#1f7a1f",
        "partial": "#a35c00",
        "failure": "#b00020",
        "pending": "#444444",
        "empty": "#444444",
    }.get(status, "#444444")
    rendered = (
        '<div class="dragout result-{0}" style="color:{1}">{2}</div>'.format(
            html.escape(str(status)), color, escaped
        )
    )
    return DragDict(
        html=rendered,
        text=body,
        message=body,
        status=status,
        success=bool(truth.get("success")) if status in {"success", "failure", "partial"} else False,
        ok=bool(truth.get("ok")),
        truthful=True,
        truth=truth,
        lines=lines,
        rendered=rendered,
        failed_count=truth.get("failed", 0),
        written_count=truth.get("written", 0),
        reported_status=truth.get("reported_status"),
    )


def validate_dragout(*args, **kwargs):
    """校验导出计划中的源文件、目标目录与冲突情况。"""
    state = kwargs.get("state")
    if state is None and args:
        state = args[0]
    mapping = _as_mapping(state)
    state_map = DragDict(mapping) if mapping is not None else DragDict()
    state_map.update({k: v for k, v in kwargs.items() if k != "state"})

    target_dir = _pick(
        state_map.get("target_dir"),
        state_map.get("target"),
        state_map.get("dst_dir"),
    )
    entries = _normalize_files(
        _first_key(state_map, "files", "items", "entries", "plan") or [], target_dir
    )

    errors = []
    warnings = []
    checks = []
    if not entries:
        warnings.append("no files to export")
    if target_dir is not None and not os.path.isdir(_path_str(target_dir)):
        errors.append("target directory not found: {0}".format(target_dir))
    elif target_dir is not None and not _writable_dir(target_dir):
        errors.append("target directory is not writable: {0}".format(target_dir))

    seen_targets = {}
    for entry in entries:
        source = entry.get("source", entry.get("src"))
        target = entry.get("target", entry.get("dst"))
        entry_map = _as_mapping(entry) or {}
        status = str(entry_map.get("status") or "").lower()
        if source is None:
            errors.append("missing source at index {0}".format(entry.get("index")))
            continue
        if not os.path.exists(_path_str(source)):
            if status not in {"committed", "written", "success"}:
                errors.append("source not found: {0}".format(source))
        if target is None:
            errors.append("missing target for source: {0}".format(source))
            continue
        target = _path_str(target)
        parent = os.path.dirname(os.path.abspath(target)) or "."
        if not os.path.isdir(parent):
            errors.append("target directory not found: {0}".format(parent))
        elif not _writable_dir(parent):
            errors.append("target directory is not writable: {0}".format(parent))
        if target in seen_targets:
            errors.append("duplicate target: {0}".format(target))
        seen_targets[target] = entry
        checks.append(
            {
                "source": _path_str(source),
                "target": target,
                "source_exists": os.path.exists(_path_str(source)),
                "overwrite": os.path.exists(target),
                "needs_copy_then_replace": os.path.exists(target),
            }
        )

    session = state_map.get("session") or (
        _SESSIONS.get(str(state_map.get("session_id")))
        if state_map.get("session_id") is not None
        else None
    )
    session_map = _as_mapping(session) or {}
    if session_map:
        deadline = session_map.get("deadline")
        if deadline is not None and deadline < time.time() and session_map.get("active"):
            warnings.append("drag session lease has expired; extend before writing")
        if session_map.get("cancelled") or session_map.get("closed"):
            warnings.append("drag session is no longer active")

    valid = not errors
    result = DragDict(
        ok=valid,
        valid=valid,
        success=valid,
        errors=errors,
        warnings=warnings,
        checks=checks,
        file_count=len(entries),
        target_dir=target_dir,
        status="valid" if valid else "invalid",
    )
    state_map.update(result)
    return result


def metrics_dragout(*args, **kwargs):
    """导出过程的真实指标（不虚构成功数据）。"""
    state = kwargs.get("state")
    if state is None and args:
        state = args[0]
    mapping = _as_mapping(state)
    state_map = DragDict(mapping) if mapping is not None else DragDict()
    state_map.update({k: v for k, v in kwargs.items() if k != "state"})

    entries = _normalize_files(
        _first_key(state_map, "files", "items", "entries", "plan") or [], None
    )
    truth = dro_result_truth(state_map)
    total_files = len(entries) or int(truth.get("attempted") or 0)
    total_bytes = 0
    for entry in entries:
        entry_map = _as_mapping(entry) or {}
        size = entry_map.get("size")
        if size is None:
            size = _safe_size(entry_map.get("source") or entry_map.get("src"))
        try:
            total_bytes += int(size or 0)
        except (TypeError, ValueError):
            pass
    if not total_bytes:
        total_bytes = int(state_map.get("total_bytes") or 0)

    written_bytes = int(state_map.get("bytes_written") or 0)
    if not written_bytes and truth.get("success"):
        written_bytes = total_bytes
    failed_files = int(truth.get("failed") or 0)
    written_files = int(truth.get("written") or 0)
    attempted = int(truth.get("attempted") or total_files or 0)
    success_rate = (written_files / attempted) if attempted else 0.0
    duration = state_map.get("duration_seconds") or state_map.get("duration") or 0.0
    try:
        duration = float(duration)
    except (TypeError, ValueError):
        duration = 0.0
    throughput = written_bytes / duration if duration > 0 else None
    session_map = _as_mapping(state_map.get("session")) or {}
    extensions = state_map.get("extension_count", session_map.get("extension_count", 0))

    result = DragDict(
        total_files=total_files,
        file_count=total_files,
        total_bytes=total_bytes,
        written_files=written_files,
        written_bytes=written_bytes,
        failed_files=failed_files,
        attempted=attempted,
        success_rate=success_rate,
        success_rate_percent=round(success_rate * 100, 2),
        throughput_bytes_per_second=throughput,
        duration_seconds=duration,
        session_extensions=int(extensions or 0),
        session_extension_count=int(extensions or 0),
        status=truth.get("status"),
        ok=bool(truth.get("ok")),
        truthful=True,
    )
    state_map.update(result)
    return result


def audit_dragout(*args, **kwargs):
    """生成确定性的导出审计记录。"""
    state = kwargs.get("state")
    if state is None and args:
        state = args[0]
    mapping = _as_mapping(state)
    state_map = DragDict(mapping) if mapping is not None else DragDict()
    state_map.update({k: v for k, v in kwargs.items() if k != "state"})

    given_events = _first_key(state_map, "events", "audit", "logs", "history")
    entries = []
    if isinstance(given_events, (list, tuple)):
        for index, event in enumerate(given_events):
            if isinstance(event, Mapping):
                record = DragDict(dict(event))
            else:
                record = DragDict(action=str(event))
            record.setdefault("seq", index)
            entries.append(record)
    else:
        sequence = 0
        session_map = _as_mapping(state_map.get("session")) or {}
        if session_map:
            entries.append(
                DragDict(
                    seq=sequence,
                    action="session_created",
                    session_id=session_map.get("session_id"),
                    temp_dir=session_map.get("temp_dir"),
                )
            )
            sequence += 1
            if session_map.get("extension_count"):
                entries.append(
                    DragDict(
                        seq=sequence,
                        action="session_extended",
                        count=session_map.get("extension_count"),
                    )
                )
                sequence += 1
        files = _normalize_files(
            _first_key(state_map, "files", "items", "entries", "plan") or [], None
        )
        for entry in files:
            entry_map = _as_mapping(entry) or {}
            entries.append(
                DragDict(
                    seq=sequence,
                    action="file_" + str(entry_map.get("status") or "pending"),
                    source=entry_map.get("source") or entry_map.get("src"),
                    target=entry_map.get("target") or entry_map.get("dst"),
                    result=entry_map.get("status") or "pending",
                    error=entry_map.get("error"),
                )
            )
            sequence += 1
        if state_map.get("rolled_back") or state_map.get("cleaned"):
            entries.append(
                DragDict(seq=sequence, action="rollback_cleanup", result="cleaned")
            )
            sequence += 1
        if state_map.get("status") in {"success", "failure", "partial", "empty"}:
            entries.append(
                DragDict(seq=sequence, action="result", status=state_map.get("status"))
            )

    canonical = json.dumps(_canonical(entries), ensure_ascii=False, sort_keys=True)
    result = DragDict(
        entries=entries,
        events=entries,
        count=len(entries),
        entry_count=len(entries),
        audit_hash=hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        deterministic=True,
        status=state_map.get("status") or "audited",
    )
    state_map.update(result)
    return result


def fallback_dragout(*args, **kwargs):
    """失败时的降级与回滚策略。"""
    state = kwargs.get("state", kwargs.get("error_state"))
    if state is None and args:
        state = args[0]
    truth = dro_result_truth(state)
    state_map = _as_mapping(state)
    strategy = "retain_temp_retry"
    actions = []
    if truth.get("status") in {"failure", "partial"} or truth.get("ok") is False:
        strategy = "rollback_cleanup"
        mapping = state_map or {}
        cleanup = dro_rollback_cleanup(mapping if mapping else None)
        actions.append("rollback_cleanup")
        actions.append("report_truthful_failure")
        result = DragDict(
            ok=False,
            success=False,
            strategy=strategy,
            fallback="rollback",
            actions=actions,
            cleanup=cleanup,
            truthful=True,
            status="fallback_failed",
        )
    else:
        session_map = _as_mapping((state_map or {}).get("session")) or {}
        if session_map:
            actions.append("extend_session")
        actions.append("keep_copy_then_replace")
        result = DragDict(
            ok=True,
            success=True,
            strategy="retry_with_safe_overwrite",
            fallback="copy_then_replace",
            actions=actions,
            truthful=True,
            status="fallback_ready",
        )
    if state_map is not None:
        state_map.update(result)
    return result


def determinism_dragout(*args, **kwargs):
    """同一输入产生稳定一致的指纹，用于回放与去重。"""
    state = kwargs.get("state")
    if state is None and args:
        state = args[0]
    if state is None:
        state = kwargs
    canonical = _canonical(state)
    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    result = DragDict(
        fingerprint=digest,
        hash=digest,
        sha256=digest,
        deterministic=True,
        canonical=canonical,
        input_count=len(canonical) if isinstance(canonical, (dict, list)) else 0,
        algorithm="sha256",
    )
    mapping = _as_mapping(state)
    if mapping is not None:
        mapping.update(result)
    return result


def replay_dragout(*args, **kwargs):
    """按事件顺序确定性回放导出过程。"""
    source = kwargs.get("events", kwargs.get("state"))
    if source is None and args:
        source = args[0]
    events = []
    state = None
    if isinstance(source, (list, tuple)):
        events = list(source)
    else:
        mapping = _as_mapping(source)
        if mapping is not None:
            state = DragDict(mapping)
            candidate = _first_key(mapping, "events", "history", "audit", "logs")
            if isinstance(candidate, (list, tuple)):
                events = list(candidate)
        elif source is not None:
            events = [source]

    replayed_state = DragDict()
    executed = []
    errors = []
    for index, event in enumerate(events):
        mapping = _as_mapping(event) or DragDict(action=str(event))
        action = str(mapping.get("action", mapping.get("op", mapping.get("type", "event"))))
        record = DragDict(seq=index, action=action)
        if mapping.get("ok") is False or str(mapping.get("status", "")).lower() in {
            "failed",
            "failure",
            "error",
        }:
            record["ok"] = False
            errors.append({"index": index, "error": mapping.get("error") or action})
        else:
            record["ok"] = True
        executed.append(record)
        if action in {"batch_commit", "commit", "export", "copy_then_replace", "result"}:
            for key in ("committed", "written", "failed", "status", "ok"):
                if key in mapping:
                    replayed_state[key] = mapping[key]

    ok = not errors
    status = "success" if ok else "failure"
    result = DragDict(
        ok=ok,
        success=ok,
        replayed=True,
        replay_count=len(executed),
        event_count=len(events),
        events=executed,
        errors=errors,
        state=replayed_state,
        final_state=replayed_state,
        status=status,
    )
    if state is not None:
        state.update(result)
        return state
    return result
