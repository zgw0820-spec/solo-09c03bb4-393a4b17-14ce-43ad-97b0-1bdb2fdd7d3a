"""换签存储引擎：WAL（预写日志）+ 磁盘台账索引。

wal.log 仍是一串帧，每帧格式：
    [4 字节小端 payload 长度][4 字节 crc32(payload)][payload(JSON)]

WAL 是唯一的耐久来源；启动时逐帧校验，遇到半写/校验失败的尾记录即截断丢弃。
完整的换签记录、按单号/旧签号的索引落在同目录的 ledger.db（SQLite），
常驻内存里只保留仪表当前绑定和封签盒这类与单量无关的小状态。
因此查单、原单重试都是从磁盘索引做点查，既不通读 WAL，也不会随历史单量吃内存。

只有真正改变状态的“换签成功”才写 WAL 并 fsync；
幂等重放、冲突退回、缺号保留均不产生新的 WAL 同步。
"""
from __future__ import annotations

import json
import os
import sqlite3
import struct
import threading
import time
import zlib
from pathlib import Path

FRAME_HEADER = struct.Struct("<II")  # (payload_len, crc32)
MAX_PAYLOAD = 1_000_000

# 台账镜像：只存磁盘，不把整张单表读进常驻内存。
# instruments / pool 是当前状态，数量由实际仪表和封签盒决定，与历史单量无关。
_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_no   TEXT PRIMARY KEY,
    instrument TEXT NOT NULL,
    old_seal   TEXT NOT NULL,
    new_seal   TEXT NOT NULL,
    ts         REAL NOT NULL,
    seq        INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS orders_seq_idx ON orders(seq);

CREATE TABLE IF NOT EXISTS voided (
    old_seal TEXT PRIMARY KEY,
    by_order TEXT NOT NULL,
    new_seal TEXT NOT NULL,
    ts       REAL NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS instruments (
    code  TEXT PRIMARY KEY,
    seal  TEXT NOT NULL,
    model TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS pool (
    seal      TEXT PRIMARY KEY,
    status    TEXT NOT NULL,
    added_seq INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
"""

# 单号/旧签号查询只按主键点查；统计里的台账列表按 seq 取最近一段。
_ORDER_COLS = "order_no, instrument, old_seal, new_seal, ts, seq"


class Store:
    def __init__(self, data_dir: str, preset_path: str):
        self.lock = threading.Lock()
        self.data_dir = Path(data_dir)
        self.wal_path = self.data_dir / "wal.log"
        self.ledger_path = self.data_dir / "ledger.db"
        # 常驻内存：只保留当前状态（与历史单量无关）
        self.instruments: dict[str, dict] = {}  # 仪表号 -> {"seal","model"}
        self.seal_index: dict[str, str] = {}    # 当前绑定封签 -> 仪表号
        self.pool: dict[str, str] = {}          # 预印封签 -> "unused" | "used"
        # 历史单据、旧签作废索引都在 ledger.db 中按需点查，不驻留内存
        self._db: sqlite3.Connection | None = None
        self._wal = None
        self.wal_offset = 0                     # 已写入 WAL 的末尾偏移
        # 统计
        self.wal_records = 0                    # WAL 中有效记录总数（含历史）
        self.sync_count = 0                     # 本进程实际 fsync 次数
        self.recovery = {"applied": 0, "discarded_bytes": 0, "torn": False, "seeded": False}
        self._open(preset_path)

    # ---------------- 打开与恢复 ----------------

    def _open(self, preset_path: str) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._open_ledger()
        current = self._meta_int("wal_records", 0)
        self.wal_records = current
        initialized = self._meta("initialized") == "1"
        checkpoint = self._meta_int("wal_checkpoint", None)
        size = self.wal_path.stat().st_size if self.wal_path.exists() else 0

        if size > 0:
            # 先按盘上共有的当前状态恢复小表（与单量无关），再补 WAL 尾部。
            if initialized:
                self._load_current_state()
            # 没有检查点 = ledger.db 还从未索引过这份 WAL（旧版存档或台账丢失）：
            # 一次性建索引；之后正常重启只处理检查点之后的帧。
            if checkpoint is None or not (0 <= checkpoint <= size):
                checkpoint = 0
            if checkpoint < size:
                # 从 0 重扫说明现有索引可能来自另一份 WAL（或被删改过），先清空派生表。
                self._index_wal(start=checkpoint, reset=checkpoint == 0 and initialized)
            if not initialized:
                self._load_current_state()
            self._wal = open(self.wal_path, "ab", buffering=0)
        else:
            # WAL 为空而台账还说“已索引”，说明 WAL 被替换/清空过：台账不可信，重建。
            reset = initialized
            self._wal = open(self.wal_path, "wb", buffering=0)
            self._seed(preset_path, reset=reset)
        self.wal_offset = self.wal_path.stat().st_size

    def _open_ledger(self) -> None:
        # ledger.db 只是 WAL 的派生索引：主文件不在时丢掉孤立的 -wal/-shm，
        # 打开失败（损坏）时挪走重建，稍后由 WAL 全量重扫补回来。
        if not self.ledger_path.exists():
            for suffix in ("-wal", "-shm", "-journal"):
                Path(str(self.ledger_path) + suffix).unlink(missing_ok=True)
        for attempt in (0, 1):
            # isolation_level=None：事务边界由 _index_wal/_seed/replace 显式控制，
            # 避免 sqlite3 模块隐式开事务与显式 BEGIN 打架。
            self._db = sqlite3.connect(str(self.ledger_path), check_same_thread=False,
                                       isolation_level=None)
            self._db.row_factory = sqlite3.Row
            try:
                # 回滚日志模式（而非 WAL）：Docker Compose 把 ./data 绑定挂载进容器，
                # WAL 模式依赖 -shm 共享内存映射，在部分宿主/网络文件系统上不可靠。
                # ledger.db 只是 WAL 的派生索引，损坏也能由 WAL 重建。
                self._db.execute("PRAGMA journal_mode=DELETE")
                self._db.execute("PRAGMA synchronous=FULL")
                # 常驻页缓存设上限，避免台账规模把内存顶起来。
                self._db.execute("PRAGMA cache_size=-2048")   # 2 MiB
                self._db.execute("PRAGMA temp_store=FILE")
                self._db.executescript(_SCHEMA)
                self._db.execute("SELECT 1 FROM meta LIMIT 1")
                self._db.commit()
                return
            except sqlite3.DatabaseError:
                self._db.close()
                if attempt == 1:
                    raise
                for suffix in ("", "-wal", "-shm", "-journal"):
                    src = Path(str(self.ledger_path) + suffix)
                    if src.exists():
                        src.replace(Path(str(self.ledger_path) + suffix + ".corrupt"))

    def _load_current_state(self) -> None:
        """只恢复与单量无关的当前状态；历史单据按需从表里点查。"""
        self.instruments = {}
        self.seal_index = {}
        self.pool = {}
        for row in self._db.execute("SELECT code, seal, model FROM instruments"):
            self.instruments[row["code"]] = {"seal": row["seal"], "model": row["model"]}
            self.seal_index[row["seal"]] = row["code"]
        for row in self._db.execute("SELECT seal, status FROM pool ORDER BY added_seq"):
            self.pool[row["seal"]] = row["status"]

    def _index_wal(self, start: int, reset: bool = False) -> None:
        """从 start 偏移校验并索引 WAL。

        start 通常是盘上检查点：正常重启只处理检查点之后的新帧。
        旧版 WAL 没有检查点、或索引与 WAL 对不上时 start=0，
        只做一次迁移/重建；正常重启不再通读整份 WAL。
        第一个坏帧（半写、长度/CRC 不符）处截断，之后的记录永远不会进台账。
        """
        size = self.wal_path.stat().st_size
        good_end = start
        torn = False
        applied = 0
        last_seq = 0 if reset else (self._meta_int("wal_records", 0) or 0)
        self._db.execute("BEGIN")
        try:
            if reset:
                # 台账与 WAL 对不上：派生表连同常驻小状态一起从 WAL 重建。
                self.instruments.clear()
                self.seal_index.clear()
                self.pool.clear()
                for table in ("orders", "voided", "instruments", "pool"):
                    self._db.execute(f"DELETE FROM {table}")
            with open(self.wal_path, "rb") as f:
                f.seek(start)
                while True:
                    header = f.read(FRAME_HEADER.size)
                    if len(header) == 0:
                        break  # 正好读到帧边界，干净结束
                    if len(header) < FRAME_HEADER.size:
                        torn = True
                        break
                    length, crc = FRAME_HEADER.unpack(header)
                    if not (0 < length <= MAX_PAYLOAD):
                        torn = True
                        break
                    payload = f.read(length)
                    if len(payload) < length or (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                        torn = True
                        break
                    rec = json.loads(payload.decode("utf-8"))
                    seq = rec.get("seq")
                    if not isinstance(seq, int) or seq <= 0:
                        seq = last_seq + 1
                        rec["seq"] = seq
                    last_seq = seq
                    self._db_apply(rec)
                    self._mem_apply(rec)
                    applied += 1
                    good_end = f.tell()
            self._set_meta("wal_checkpoint", str(good_end))
            # 从检查点续接时沿用盘上已有的计数；全量重扫则从 0 重新计数。
            base = 0 if reset else (self._meta_int("wal_records", 0) or 0)
            self.wal_records = max(base, last_seq)
            self._set_meta("wal_records", str(self.wal_records))
            self._set_meta("initialized", "1")
            self._db.execute("COMMIT")
        except BaseException:
            self._db.execute("ROLLBACK")
            raise

        if torn and good_end < size:
            with open(self.wal_path, "r+b") as f:
                f.truncate(good_end)
            self.recovery["torn"] = True
            self.recovery["discarded_bytes"] = size - good_end
        self.recovery["applied"] += applied

    def _seed(self, preset_path: str, reset: bool = False) -> None:
        preset = json.loads(Path(preset_path).read_text(encoding="utf-8"))
        self._db.execute("BEGIN")
        try:
            if reset:
                self.instruments.clear()
                self.seal_index.clear()
                self.pool.clear()
                for table in ("orders", "voided", "instruments", "pool"):
                    self._db.execute(f"DELETE FROM {table}")
            for inst in preset["instruments"]:
                rec = self._append({"type": "instrument", "code": inst["code"],
                                    "seal": inst["seal"], "model": inst.get("model", "")})
                self._db_apply(rec)
                self._mem_apply(rec)
            for seal in preset["pool"]:
                rec = self._append({"type": "pool_seal", "seal": seal})
                self._db_apply(rec)
                self._mem_apply(rec)
            self._set_meta("wal_checkpoint", str(self.wal_offset))
            self._set_meta("wal_records", str(self.wal_records))
            self._set_meta("initialized", "1")
            self._db.execute("COMMIT")
        except BaseException:
            self._db.execute("ROLLBACK")
            raise
        self.recovery["seeded"] = True

    # ---------------- 持久化 ----------------

    @staticmethod
    def _encode(rec: dict) -> bytes:
        payload = json.dumps(rec, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return FRAME_HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload

    def _append(self, rec: dict) -> dict:
        """写 WAL 并 fsync，落盘成功后才算数。调用方须持锁/事务。"""
        rec = dict(rec)
        rec["seq"] = self.wal_records + 1
        frame = self._encode(rec)
        self._wal.write(frame)
        os.fsync(self._wal.fileno())
        self.sync_count += 1
        self.wal_records = rec["seq"]
        self.wal_offset += len(frame)
        return rec

    def _meta(self, key: str) -> str | None:
        row = self._db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return None if row is None else row["value"]

    def _meta_int(self, key: str, default: int | None) -> int | None:
        raw = self._meta(key)
        if raw is None:
            return default
        try:
            return int(raw)
        except ValueError:
            return default

    def _set_meta(self, key: str, value: str) -> None:
        self._db.execute("INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)", (key, value))

    def _db_apply(self, rec: dict) -> None:
        """把一条已经耐久落盘的记录同步进磁盘台账。"""
        t = rec["type"]
        if t == "instrument":
            self._db.execute(
                "INSERT INTO instruments(code, seal, model) VALUES (?, ?, ?) "
                "ON CONFLICT(code) DO UPDATE SET seal=excluded.seal, model=excluded.model",
                (rec["code"], rec["seal"], rec.get("model", "")))
        elif t == "pool_seal":
            self._db.execute(
                "INSERT OR IGNORE INTO pool(seal, status, added_seq) VALUES (?, 'unused', ?)",
                (rec["seal"], rec.get("seq", 0)))
        elif t == "replace":
            inst, old, new = rec["instrument"], rec["old_seal"], rec["new_seal"]
            self._db.execute("UPDATE instruments SET seal = ? WHERE code = ?", (new, inst))
            self._db.execute("UPDATE pool SET status = 'used' WHERE seal = ?", (new,))
            self._db.execute(
                f"INSERT OR REPLACE INTO orders({_ORDER_COLS}) VALUES (?, ?, ?, ?, ?, ?)",
                (rec["order_no"], inst, old, new, rec["ts"], rec.get("seq", 0)))
            self._db.execute(
                "INSERT OR REPLACE INTO voided(old_seal, by_order, new_seal, ts) VALUES (?, ?, ?, ?)",
                (old, rec["order_no"], new, rec["ts"]))

    def _mem_apply(self, rec: dict) -> None:
        """只改与历史单量无关的常驻状态。"""
        t = rec["type"]
        if t == "instrument":
            self.instruments[rec["code"]] = {"seal": rec["seal"], "model": rec.get("model", "")}
            self.seal_index[rec["seal"]] = rec["code"]
        elif t == "pool_seal":
            self.pool.setdefault(rec["seal"], "unused")
        elif t == "replace":
            inst, old, new = rec["instrument"], rec["old_seal"], rec["new_seal"]
            self.pool[new] = "used"
            self.seal_index.pop(old, None)
            self.seal_index[new] = inst
            if inst in self.instruments:
                self.instruments[inst]["seal"] = new

    # ---------------- 台账点查 ----------------

    def _order_row(self, order_no: str) -> dict | None:
        row = self._db.execute(
            f"SELECT {_ORDER_COLS} FROM orders WHERE order_no = ?", (order_no,)).fetchone()
        return None if row is None else dict(row)

    def _voided_row(self, old_seal: str) -> dict | None:
        row = self._db.execute(
            "SELECT by_order, new_seal, ts FROM voided WHERE old_seal = ?", (old_seal,)).fetchone()
        return None if row is None else dict(row)

    # ---------------- 业务操作 ----------------

    def replace(self, order_no: str, old_seal: str, t0: float) -> tuple[int, dict]:
        """换签主流程。返回 (HTTP 状态码, 响应体)。"""
        with self.lock:
            wait_ms = (time.perf_counter() - t0) * 1000
            base = {"order_no": order_no, "old_seal": old_seal, "wait_ms": round(wait_ms, 2)}

            # 1) 单号幂等：按单号在磁盘索引点查，原单重试 -> 取回当次新号
            existing = self._order_row(order_no)
            if existing is not None:
                if existing["old_seal"] != old_seal:
                    return 409, {**base, "status": "order_mismatch", "wal_synced": 0,
                                 "message": "该换签单已用于另一个封签号，退回",
                                 "existing": {"old_seal": existing["old_seal"],
                                              "new_seal": existing["new_seal"]}}
                return 200, {**base, "status": "ok", "replayed": True, "wal_synced": 0,
                             "instrument": existing["instrument"],
                             "new_seal": existing["new_seal"],
                             "message": "原单重试，取回当次的新号"}

            # 2) 旧签必须还是某台仪表的当前绑定；已作废的按旧签号点查
            inst = self.seal_index.get(old_seal)
            if inst is None:
                v = self._voided_row(old_seal)
                if v is not None:
                    return 409, {**base, "status": "already_replaced", "wal_synced": 0,
                                 "message": "该旧封签已被其他换签单换过",
                                 "replaced_by": v["by_order"], "new_seal": v["new_seal"]}
                return 404, {**base, "status": "unknown_seal", "wal_synced": 0,
                             "message": "旧封签号不在任何仪表的当前绑定上"}

            # 3) 盒里没余号 -> 保留原绑定，不写 WAL，单号不消耗
            new_seal = next((s for s, st in self.pool.items() if st == "unused"), None)
            if new_seal is None:
                return 409, {**base, "status": "no_stock", "wal_synced": 0,
                             "message": "盒里没余号，保留原绑定", "instrument": inst}

            # 4) 作废旧号 + 绑定新号：同一条 WAL 记录，一次落盘；
            #    回执前先把台账索引提交，保证“成功回执一到就能查到该单”。
            rec = self._append({"type": "replace", "order_no": order_no, "instrument": inst,
                                "old_seal": old_seal, "new_seal": new_seal, "ts": time.time()})
            try:
                self._db.execute("BEGIN IMMEDIATE")
                self._db_apply(rec)
                # 台账索引与 WAL 位置同一事务提交：崩溃后要么重放这一帧（幂等），
                # 要么确认它已入索引，不会丢单。
                self._set_meta("wal_checkpoint", str(self.wal_offset))
                self._set_meta("wal_records", str(self.wal_records))
                self._db.execute("COMMIT")
            except BaseException:
                # WAL 已耐久落盘；台账索引没跟上时宁可重启，由恢复流程按 WAL 补索引。
                os._exit(1)
            self._mem_apply(rec)
            return 200, {**base, "status": "ok", "replayed": False, "wal_synced": 1,
                         "instrument": inst, "new_seal": new_seal, "seq": rec["seq"]}

    # ---------------- 查询 ----------------

    def get_order(self, order_no: str) -> tuple[int, dict]:
        with self.lock:
            rec = self._order_row(order_no)
            if rec is None:
                return 404, {"order_no": order_no, "status": "not_found"}
            return 200, {"status": "ok", "order": rec}

    def seal_info(self, seal: str) -> tuple[int, dict]:
        with self.lock:
            if seal in self.seal_index:
                return 200, {"seal": seal, "where": "bound",
                             "instrument": self.seal_index[seal]}
            v = self._voided_row(seal)
            if v is not None:
                return 200, {"seal": seal, "where": "voided", "void": v}
            if seal in self.pool:
                return 200, {"seal": seal, "where": "pool_unused"}
            return 404, {"seal": seal, "where": "unknown"}

    def stats(self, orders_limit: int | None = None) -> dict:
        with self.lock:
            count = self._db.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
            if orders_limit is None or orders_limit <= 0:
                rows = self._db.execute(
                    f"SELECT {_ORDER_COLS} FROM orders ORDER BY seq").fetchall()
            else:
                # 页面只看最近一段；历史旧单仍按单号点查。
                rows = self._db.execute(
                    f"SELECT {_ORDER_COLS} FROM orders ORDER BY seq DESC LIMIT ?",
                    (orders_limit,)).fetchall()[::-1]
            return {
                "pid": os.getpid(),
                "instruments": [{"code": c, "seal": d["seal"], "model": d["model"]}
                                for c, d in self.instruments.items()],
                "pool": [{"seal": s, "status": st} for s, st in self.pool.items()],
                "pool_remaining": sum(1 for st in self.pool.values() if st == "unused"),
                "orders": [dict(r) for r in rows],
                "orders_count": count,
                "ledger": {"backend": "sqlite", "order_count": count,
                           "size_bytes": self.ledger_path.stat().st_size
                           if self.ledger_path.exists() else 0},
                "wal": {"records": self.wal_records,
                        "sync_count": self.sync_count,
                        "size_bytes": self.wal_path.stat().st_size,
                        "recovery": dict(self.recovery)},
            }

    # ---------------- 故障演练 ----------------

    def hard_crash(self) -> None:
        """已落盘后立刻崩溃：回执永远送不到客户端。"""
        os._exit(1)

    def torn_exit(self) -> None:
        """模拟半写退出：写半条帧并 fsync 后崩溃，留给恢复流程截断。"""
        ghost = {"type": "replace", "order_no": "GHOST-NEVER-COMMITTED",
                 "instrument": "PG-XXX", "old_seal": "SL-9999",
                 "new_seal": "SL-9998", "ts": time.time()}
        frame = self._encode(ghost)
        half = frame[:FRAME_HEADER.size + len(frame) // 3]  # 头完整、payload 只写了一半
        with self.lock:
            self._wal.write(half)
            os.fsync(self._wal.fileno())
        os._exit(1)
