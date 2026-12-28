"""Лабораторный канал именованного чтения OBS-04, не штатный вход и не песочница."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
from contextlib import ExitStack
from math import ceil, isfinite
from time import monotonic
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from common.read_port_lab import ReadPort

_REQUEST_MAX = 65_536   # Байты UTF-8 без завершающего LF.
_RESPONSE_MAX = 1_048_576
_ROLES = ("mcp", "enrich")
_ID_SET_OPS = ("existing_chunk_ids", "existing_entity_claim_ids")
_ERRORS = {"invalid": ValueError, "forbidden": PermissionError, "unavailable": RuntimeError}
_TEMP_KEYS = ("TMPDIR", "TMP", "TEMP")


def _check_role(role: str) -> None:
    if type(role) is not str or role not in _ROLES:
        raise ValueError("Недопустимая роль канала чтения")


def _check_json(value) -> None:
    # JSONEncoder иначе преобразует ключи и некоторые типы Python неявно;
    # JSONDecoder принимает одиночные суррогаты, если они записаны через \u.
    kind = type(value)
    if kind is str:
        value.encode("utf-8")
    elif kind is list:
        for item in value:
            _check_json(item)
    elif kind is dict:
        for key, item in value.items():
            if type(key) is not str:
                raise ValueError("Ключ JSON должен быть строкой")
            key.encode("utf-8")
            _check_json(item)
    elif kind is float:
        if not isfinite(value):
            raise ValueError("Неконечное число JSON")
    elif value is not None and kind not in (int, bool):
        raise ValueError("Недопустимый тип JSON")


def _unique_object(pairs) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Повторный ключ JSON")
        result[key] = value
    return result


def _reject_constant(_value: str):
    raise ValueError("Недопустимое число JSON")


def _decode(raw: bytes):
    if b"\r" in raw or b"\n" in raw:
        raise ValueError("Перенос строки внутри кадра")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object,
                       parse_constant=_reject_constant)
    _check_json(value)  # Включая переполнение float (например, 1e309).
    return value


def _encode(value, limit: int) -> bytes:
    _check_json(value)
    out = bytearray()
    encoder = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    for part in encoder.iterencode(value):
        data = part.encode("utf-8")
        if len(out) + len(data) > limit:
            raise ValueError("Кадр чтения превышает лимит")
        out.extend(data)
    return bytes(out)


def _write_frame(stream, raw: bytes) -> None:
    remaining = memoryview(raw + b"\n")
    while remaining:
        written = stream.write(remaining)
        if not written:
            raise OSError("Не удалось записать кадр")
        remaining = remaining[written:]
    stream.flush()


def _result_to_wire(op: str, result):
    # Только известные структуры именованного порта, без общего кодека объектов.
    if op == "node_kind" and type(result) is tuple:
        return list(result)
    if op in _ID_SET_OPS and type(result) is set:
        return sorted(result)
    if op == "chunk_neighbors" and type(result) is dict:
        if any(type(index) is not int for index in result):
            raise ValueError("Недопустимый индекс соседа")
        return {str(index): node_id for index, node_id in result.items()}
    return result


def _result_from_wire(op: str, result):
    if op == "node_kind" and result is not None:
        if type(result) is not list or len(result) != 2:
            raise ValueError("Неверный результат node_kind")
        return tuple(result)
    if op in _ID_SET_OPS:
        if type(result) is not list or any(type(item) is not str for item in result):
            raise ValueError("Неверный список идентификаторов")
        return set(result)
    if op == "chunk_neighbors":
        if type(result) is not dict:
            raise ValueError("Неверный результат chunk_neighbors")
        neighbors = {}
        for key, node_id in result.items():
            index = int(key)
            if not 0 <= index < 2**63 or str(index) != key or type(node_id) is not str:
                raise ValueError("Неверный сосед")
            neighbors[index] = node_id
        return neighbors
    return result


def _dispatch(port: ReadPort, role: str, raw: bytes) -> bytes:
    try:
        request = _decode(raw)
        if (type(request) is not dict or request.keys() != {"v", "op", "args"}
                or type(request["v"]) is not int or request["v"] != 1
                or type(request["op"]) is not str or type(request["args"]) is not dict):
            raise ValueError("Неверный формат запроса")
    except (ValueError, RecursionError):
        error = "invalid"
    else:
        op = request["op"]
        try:
            result = port.call(role, op, request["args"])
        except ValueError:
            error = "invalid"
        except PermissionError:
            error = "forbidden"
        except Exception:
            error = "unavailable"
        else:
            try:
                return _encode({"ok": True, "result": _result_to_wire(op, result)}, _RESPONSE_MAX)
            except (TypeError, ValueError, RecursionError):
                error = "unavailable"
    return _encode({"ok": False, "error": error}, _RESPONSE_MAX)


def serve(port: ReadPort, role: str) -> None:
    """Обслужить доверенный ReadPort на stdin/stdout с ролью запуска."""
    _check_role(role)
    source, target = sys.stdin.buffer, sys.stdout.buffer
    try:
        while line := source.readline(_REQUEST_MAX + 1):
            if not line.endswith(b"\n"):
                # Обрезанный кадр либо превышение лимита. Его хвост нельзя
                # принять за следующий запрос: завершаем канал без диспетчеризации.
                return
            _write_frame(target, _dispatch(port, role, line[:-1]))
    except OSError:
        return  # Обрыв; нет другого маршрута чтения.


def _child_env() -> dict[str, str]:
    env = {}
    if os.name == "nt":
        env["SystemRoot"] = os.environ["SystemRoot"]
    # Один локальный временный каталог, явно подготовленный испытателем.
    for key in _TEMP_KEYS:
        directory = os.environ.get(key)
        if not directory or not os.path.isabs(directory):
            continue
        if os.name == "nt":
            drive = os.path.splitdrive(directory)[0]
            if len(drive) != 2 or not drive.endswith(":"):
                continue
        if os.path.isdir(directory):
            env.update(dict.fromkeys(_TEMP_KEYS, directory))
            break
    return env


if os.name == "nt":
    import ctypes as _ct
    from ctypes import wintypes as _w

    _CREATE_SUSPENDED = 0x00000004
    _TH32CS_SNAPTHREAD = 0x00000004
    _THREAD_SUSPEND_RESUME = 0x0002
    _JOB_PROCESS_IDS = 3
    _ERROR_MORE_DATA = 234
    _ERROR_INVALID_PARAMETER = 87
    _QUERY_AND_SYNCHRONIZE = 0x00101000  # SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
    _kernel = _ct.WinDLL("kernel32", use_last_error=True)

    class _ThreadEntry(_ct.Structure):
        _fields_ = [("size", _w.DWORD), ("usage", _w.DWORD), ("thread_id", _w.DWORD),
                    ("owner_pid", _w.DWORD), ("base_priority", _w.LONG),
                    ("delta_priority", _w.LONG), ("flags", _w.DWORD)]

    def _bind(name, result, *args):
        function = getattr(_kernel, name)
        function.restype = result
        function.argtypes = args
        return function

    _create_job = _bind("CreateJobObjectW", _w.HANDLE, _ct.c_void_p, _w.LPCWSTR)
    _assign_job = _bind("AssignProcessToJobObject", _w.BOOL, _w.HANDLE, _w.HANDLE)
    _terminate_job = _bind("TerminateJobObject", _w.BOOL, _w.HANDLE, _w.UINT)
    _query_job = _bind("QueryInformationJobObject", _w.BOOL, _w.HANDLE, _ct.c_int,
                       _ct.c_void_p, _w.DWORD, _ct.c_void_p)
    _open_process = _bind("OpenProcess", _w.HANDLE, _w.DWORD, _w.BOOL, _w.DWORD)
    _in_job = _bind("IsProcessInJob", _w.BOOL, _w.HANDLE, _w.HANDLE, _ct.POINTER(_w.BOOL))
    _wait_handle = _bind("WaitForSingleObject", _w.DWORD, _w.HANDLE, _w.DWORD)
    _close_handle = _bind("CloseHandle", _w.BOOL, _w.HANDLE)
    _snapshot = _bind("CreateToolhelp32Snapshot", _w.HANDLE, _w.DWORD, _w.DWORD)
    _thread_first = _bind("Thread32First", _w.BOOL, _w.HANDLE, _ct.POINTER(_ThreadEntry))
    _thread_next = _bind("Thread32Next", _w.BOOL, _w.HANDLE, _ct.POINTER(_ThreadEntry))
    _open_thread = _bind("OpenThread", _w.HANDLE, _w.DWORD, _w.BOOL, _w.DWORD)
    _resume_thread = _bind("ResumeThread", _w.DWORD, _w.HANDLE)

    def _resume_child(pid: int) -> None:
        # Popen уже закрыл HANDLE первичного потока. До ResumeThread в
        # созданном приостановленным процессе есть только этот поток.
        snapshot = _snapshot(_TH32CS_SNAPTHREAD, 0)
        if snapshot == _w.HANDLE(-1).value:
            raise _ct.WinError(_ct.get_last_error())
        try:
            entry = _ThreadEntry()
            entry.size = _ct.sizeof(entry)
            found = _thread_first(snapshot, _ct.byref(entry))
            while found:
                if entry.owner_pid == pid:
                    thread = _open_thread(_THREAD_SUSPEND_RESUME, False, entry.thread_id)
                    if not thread:
                        raise _ct.WinError(_ct.get_last_error())
                    try:
                        if _resume_thread(thread) == 1:
                            return
                        raise OSError("Не удалось возобновить процесс чтения")
                    finally:
                        _close_handle(thread)
                found = _thread_next(snapshot, _ct.byref(entry))
            raise OSError("Не найден поток процесса чтения")
        finally:
            _close_handle(snapshot)

    class _WindowsJob:
        def __init__(self):
            self.handle = _create_job(None, None)
            if not self.handle:
                raise _ct.WinError(_ct.get_last_error())
            self.assigned = False

        def start(self, process: subprocess.Popen) -> None:
            if not _assign_job(self.handle, int(process._handle)):
                raise _ct.WinError(_ct.get_last_error())
            self.assigned = True
            _resume_child(process.pid)

        def _process_ids(self) -> list[int]:
            capacity = 4
            while True:
                class ProcessList(_ct.Structure):
                    _fields_ = [("assigned", _w.DWORD), ("listed", _w.DWORD),
                                ("pids", _ct.c_size_t * capacity)]

                data = ProcessList()
                if _query_job(self.handle, _JOB_PROCESS_IDS, _ct.byref(data), _ct.sizeof(data), None):
                    return data.pids[:data.listed]
                error = _ct.get_last_error()
                if error != _ERROR_MORE_DATA:
                    raise _ct.WinError(error)
                capacity = max(capacity * 2, data.assigned)

        def _process_handles(self, stack: ExitStack) -> list[int]:
            handles = []
            for pid in self._process_ids():
                handle = _open_process(_QUERY_AND_SYNCHRONIZE, False, pid)
                if not handle:
                    error = _ct.get_last_error()
                    if error == _ERROR_INVALID_PARAMETER:
                        continue  # Успел завершиться после снимка.
                    raise _ct.WinError(error)
                stack.callback(_close_handle, handle)
                member = _w.BOOL()
                if not _in_job(handle, self.handle, _ct.byref(member)):
                    raise _ct.WinError(_ct.get_last_error())
                if member.value:  # PID мог уже получить другой процесс.
                    handles.append(handle)
            return handles

        def close(self) -> None:
            try:
                if self.assigned:
                    # TerminateJobObject инициирует завершение; Popen.wait()
                    # ждёт только redirector, не запущенный им интерпретатор.
                    with ExitStack() as stack:
                        try:
                            handles = self._process_handles(stack)
                        finally:
                            if not _terminate_job(self.handle, 1):
                                raise _ct.WinError(_ct.get_last_error())
                        deadline = monotonic() + 1.0
                        for handle in handles:
                            remaining_ms = max(0, ceil((deadline - monotonic()) * 1_000))
                            if _wait_handle(handle, remaining_ms) != 0:
                                raise RuntimeError("Не подтверждено завершение процесса чтения")
            finally:
                _close_handle(self.handle)


class ReaderProcess:
    """Один канал на контекст; скрипт и роль выбирает только испытатель."""

    def __init__(self, script, role: str, timeout: float):
        _check_role(role)
        if type(timeout) not in (int, float) or not 0 < timeout <= threading.TIMEOUT_MAX:
            raise ValueError("Некорректный таймаут канала чтения")
        self._script = os.path.abspath(os.fsdecode(script))
        self._role = role
        self._timeout = timeout
        self._lock = threading.Lock()
        self._used = False
        self._process = None
        self._job = None
        self.pid = None

    def __enter__(self) -> ReaderProcess:
        with self._lock:
            if self._used:
                raise RuntimeError("Канал чтения нельзя открыть повторно")
            self._used = True
            try:
                if os.name == "nt":
                    # Сначала включаем redirector venv в Job: иначе его реальный
                    # Python может уже унаследовать каналы и пережить kill().
                    self._job = _WindowsJob()
                    options = {"creationflags": _CREATE_SUSPENDED}
                else:
                    options = {"start_new_session": True}
                self._process = subprocess.Popen(
                    [sys.executable, "-I", "-B", "-u", self._script, self._role],
                    env=_child_env(), shell=False, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, **options,
                )
                if self._job is not None:
                    self._job.start(self._process)
                self.pid = self._process.pid
            except BaseException as exc:
                self._stop()
                if isinstance(exc, (OSError, ValueError, KeyError)):
                    raise RuntimeError("Не удалось запустить процесс чтения") from None
                raise
        return self

    def _stop(self, worker: threading.Thread | None = None) -> None:
        process, self._process = self._process, None
        job, self._job = self._job, None
        # Убиваем владельцев дочерних концов pipe ДО join и close: иначе
        # BufferedReader/Writer может держать блокировку на зависшем I/O.
        try:
            if job is not None:
                job.close()
            elif process is not None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        finally:
            if process is not None:
                if job is not None and not job.assigned:
                    process.kill()  # Запуск остановился до привязки к Job.
                process.wait()
                if worker is not None and worker.ident is not None:
                    worker.join()
                for stream in (process.stdin, process.stdout):
                    try:
                        stream.close()
                    except OSError:
                        pass

    def __exit__(self, *_exc) -> None:
        with self._lock:
            self._stop()

    def exchange(self, raw: bytes) -> dict:
        """Передать один кадр без LF. Ошибка транспорта закрывает канал."""
        with self._lock:
            process = self._process
            if process is None:
                raise RuntimeError("Канал чтения закрыт")
            if type(raw) is not bytes or len(raw) > _REQUEST_MAX or b"\r" in raw or b"\n" in raw:
                raise ValueError("Недопустимый кадр запроса чтения")
            line = b""
            finished_at = None

            def io():
                nonlocal line, finished_at
                try:
                    _write_frame(process.stdin, raw)
                    line = process.stdout.readline(_RESPONSE_MAX + 1)
                except (OSError, ValueError):
                    pass  # Родитель вернёт ошибку канала без деталей I/O.
                finally:
                    finished_at = monotonic()

            worker = threading.Thread(target=io, name="hybrid-reader-io")
            try:
                deadline = monotonic() + self._timeout
                worker.start()
                worker.join(max(0, deadline - monotonic()))
                if worker.is_alive() or finished_at is None or finished_at > deadline:
                    raise RuntimeError("Таймаут канала чтения")
                if not line.endswith(b"\n"):
                    raise RuntimeError("Обрыв или превышен лимит ответа канала чтения")
                reply = _decode(line[:-1])
                if type(reply) is dict and type(reply.get("ok")) is bool:
                    if reply["ok"] and reply.keys() == {"ok", "result"}:
                        return reply
                    if (not reply["ok"] and reply.keys() == {"ok", "error"}
                            and type(reply["error"]) is str and reply["error"] in _ERRORS):
                        return reply
                raise ValueError("Неверный формат ответа")
            except BaseException as exc:
                self._stop(worker)
                if isinstance(exc, (ValueError, RecursionError, OSError)):
                    raise RuntimeError("Недопустимый ответ канала чтения") from None
                raise

    def call(self, op: str, args: dict):
        try:
            raw = _encode({"v": 1, "op": op, "args": args}, _REQUEST_MAX)
        except (ValueError, RecursionError):
            raise ValueError("invalid") from None
        reply = self.exchange(raw)
        if not reply["ok"]:
            error = reply["error"]
            raise _ERRORS[error](error)
        try:
            return _result_from_wire(op, reply["result"])
        except ValueError:
            raise RuntimeError("Недопустимый результат чтения") from None
