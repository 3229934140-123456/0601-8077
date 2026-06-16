"""
MVCC 内存 KV 存储 - 支持快照隔离

核心特性:
1. 多版本并发控制 (MVCC) - 读写互不阻塞
2. 快照隔离 (Snapshot Isolation) - 每个事务看到事务开始时刻的一致视图
3. 自动垃圾回收 - 安全回收不再被任何活跃事务需要的旧版本
"""

import threading
import time
from typing import Any, Optional, Dict, List, Tuple, Set
from dataclasses import dataclass, field
from collections import deque
import uuid


@dataclass(order=True)
class Version:
    """
    版本链节点 - 存储 key 的一个历史版本
    
    每个 key 维护一个按 commit_ts 降序排列的版本链表 (最新版本在前)
    这样读事务从链表头开始遍历，第一个满足可见性条件的版本就是目标版本
    """
    commit_ts: int = field(compare=True)
    value: Any = field(compare=False)
    is_deletion: bool = field(compare=False, default=False)
    next: Optional['Version'] = field(compare=False, default=None)


class TimestampOracle:
    """
    时间戳预言机 - 分配单调递增的时间戳
    
    事务时间戳的两个关键概念:
    - start_ts: 事务开始时获取, 定义了该事务的"可见性边界"
    - commit_ts: 事务提交时获取, 标记该事务产生的版本对后续事务可见
    
    时间戳单调递增是保证快照隔离正确性的基础
    """
    
    def __init__(self):
        self._ts = 0
        self._lock = threading.Lock()
    
    def next(self) -> int:
        """获取下一个单调递增的时间戳"""
        with self._lock:
            self._ts += 1
            return self._ts
    
    def current(self) -> int:
        """获取当前最新的时间戳 (不递增)"""
        with self._lock:
            return self._ts


class ActiveTransactionTracker:
    """
    活跃事务追踪器 - 追踪最老活跃事务，用于界定垃圾回收水位
    
    这是整个MVCC中最棘手的部分之一。我们需要知道:
    哪些旧版本可以安全回收而不破坏仍在运行的长事务的快照视图
    
    核心原理:
    - 一个版本如果它的 commit_ts < 所有活跃事务的最小 start_ts
    - 那么没有任何活跃事务能看到这个版本 (活跃事务的快照是从它们的 start_ts 开始的)
    - 因此这个版本可以被安全回收
    
    数据结构选择:
    - 使用有序集合 (sorted set) 保存活跃事务的 start_ts
    - min(start_ts) 就是 GC 水位线 (low water mark)
    - 所有 commit_ts < min_start_ts 的版本都可以被回收
    """
    
    def __init__(self):
        self._active_txns: Dict[int, Set[int]] = {}  # start_ts -> {txn_id1, txn_id2, ...}
        self._sorted_starts: List[int] = []  # 维护有序的 start_ts 列表
        self._lock = threading.Lock()
    
    def register(self, txn_id: int, start_ts: int) -> None:
        """
        注册一个新的活跃事务
        
        Args:
            txn_id: 事务唯一标识
            start_ts: 事务的开始时间戳
        """
        with self._lock:
            if start_ts not in self._active_txns:
                self._active_txns[start_ts] = set()
                # 维护有序列表 (二分查找插入)
                lo, hi = 0, len(self._sorted_starts)
                while lo < hi:
                    mid = (lo + hi) // 2
                    if self._sorted_starts[mid] < start_ts:
                        lo = mid + 1
                    else:
                        hi = mid
                self._sorted_starts.insert(lo, start_ts)
            self._active_txns[start_ts].add(txn_id)
    
    def unregister(self, txn_id: int, start_ts: int) -> None:
        """
        注销一个已完成的事务
        
        Args:
            txn_id: 事务唯一标识
            start_ts: 事务的开始时间戳
        """
        with self._lock:
            if start_ts in self._active_txns:
                self._active_txns[start_ts].discard(txn_id)
                if not self._active_txns[start_ts]:
                    del self._active_txns[start_ts]
                    self._sorted_starts.remove(start_ts)
    
    def get_min_active_start_ts(self) -> Optional[int]:
        """
        获取当前最老活跃事务的 start_ts
        
        Returns:
            最小的活跃 start_ts，如果没有活跃事务则返回 None
        """
        with self._lock:
            return self._sorted_starts[0] if self._sorted_starts else None
    
    def get_gc_watermark(self) -> Optional[int]:
        """
        获取垃圾回收水位线
        
        所有 commit_ts < gc_watermark 的版本都可以被安全回收
        因为没有任何活跃事务能看到这些版本
        
        Returns:
            GC 水位线，如果没有活跃事务则返回当前时间戳 (可以回收所有旧版本)
        """
        min_start = self.get_min_active_start_ts()
        return min_start


class Transaction:
    """
    事务对象 - 代表一个用户事务
    
    支持两种事务类型:
    1. 只读事务: 只获取 start_ts，不需要 commit
    2. 读写事务: 获取 start_ts 和 commit_ts，写入时进行冲突检测
    """
    
    def __init__(self, store: 'MVCCStore', read_only: bool = False):
        self._store = store
        self.read_only = read_only
        self.id = uuid.uuid4().int & 0xFFFFFFFFFFFFFFFF  # 64位事务ID
        self.start_ts = store._ts_oracle.next()
        
        # 注册到活跃事务追踪器
        store._active_tracker.register(self.id, self.start_ts)
        
        # 本事务的写入集合 (用于事务提交时的原子性保证)
        self._writes: Dict[str, Any] = {}
        self._deletions: Set[str] = set()
        self._finished = False
    
    def get(self, key: str) -> Optional[Any]:
        """
        读取操作 - 基于快照隔离
        
        读取逻辑:
        1. 遍历该 key 的版本链 (从最新到最旧)
        2. 找到第一个 commit_ts <= self.start_ts 且不是被当前事务删除的版本
        3. 如果版本标记为删除，则返回 None
        4. 否则返回该版本的值
        """
        self._check_not_finished()
        
        # 先检查本事务的本地写入 (Read-Your-Writes)
        if key in self._deletions:
            return None
        if key in self._writes:
            return self._writes[key]
        
        # 从存储中读取可见版本
        return self._store._get_visible(key, self.start_ts)
    
    def put(self, key: str, value: Any) -> None:
        """写入操作 - 先暂存到本地缓冲区"""
        self._check_not_finished()
        if self.read_only:
            raise ValueError("Read-only transaction cannot write")
        self._writes[key] = value
        self._deletions.discard(key)
    
    def delete(self, key: str) -> None:
        """删除操作 - 先暂存到本地缓冲区"""
        self._check_not_finished()
        if self.read_only:
            raise ValueError("Read-only transaction cannot delete")
        self._deletions.add(key)
        self._writes.pop(key, None)
    
    def commit(self) -> bool:
        """
        提交事务
        
        提交逻辑:
        1. 如果是只读事务，直接完成 (不需要写入)
        2. 如果没有写入，直接完成
        3. 执行 First-Committer-Wins 冲突检测:
           - 检查是否有其他事务在本事务 start_ts 之后提交了对相同 key 的修改
           - 如果有冲突，中止本事务
        4. 原子地将所有写入应用到存储 (获取 commit_ts)
        5. 标记事务完成，从活跃事务追踪器中注销
        
        Returns:
            True 表示提交成功，False 表示因冲突中止
        """
        self._check_not_finished()
        
        try:
            if self.read_only or (not self._writes and not self._deletions):
                return True
            
            # 冲突检测 (First-Committer-Wins)
            if not self._store._check_conflicts(self._writes.keys() | self._deletions, self.start_ts):
                return False
            
            # 获取提交时间戳
            commit_ts = self._store._ts_oracle.next()
            
            # 原子应用所有写入
            self._store._apply_writes(self._writes, self._deletions, commit_ts)
            
            return True
        finally:
            self._finished = True
            self._store._active_tracker.unregister(self.id, self.start_ts)
    
    def rollback(self) -> None:
        """回滚事务 - 丢弃所有本地写入"""
        self._check_not_finished()
        self._finished = True
        self._store._active_tracker.unregister(self.id, self.start_ts)
    
    def _check_not_finished(self) -> None:
        if self._finished:
            raise RuntimeError("Transaction already finished")
    
    def __enter__(self) -> 'Transaction':
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        if not self._finished:
            if exc_type is None:
                self.commit()
            else:
                self.rollback()
        return False  # 不抑制异常


class MVCCStore:
    """
    MVCC KV 存储主类
    
    核心数据结构:
    - _kv: Dict[str, Version]  -> key -> 版本链表头 (最新版本)
    - _ts_oracle: TimestampOracle -> 时间戳分配
    - _active_tracker: ActiveTransactionTracker -> 活跃事务追踪
    - _gc_lock: 保护版本链的锁 (仅用于GC和写入，读取无锁)
    
    并发保证:
    - 读取操作: 完全无锁 (只读取不可变的版本链和时间戳)
    - 写入操作: 每个 key 独立加锁 (细粒度锁，不影响其他 key)
    - 读永不阻塞写，写永不阻塞读
    """
    
    def __init__(self, gc_enabled: bool = True, gc_interval: float = 0.5):
        self._kv: Dict[str, Version] = {}
        self._ts_oracle = TimestampOracle()
        self._active_tracker = ActiveTransactionTracker()
        self._key_locks: Dict[str, threading.Lock] = {}
        self._key_locks_lock = threading.Lock()
        
        # GC 相关
        self._gc_enabled = gc_enabled
        self._gc_interval = gc_interval
        self._gc_thread: Optional[threading.Thread] = None
        self._gc_stop_event = threading.Event()
        self._gc_stats = {
            'collected_versions': 0,
            'runs': 0,
            'last_run_ts': 0
        }
        
        if gc_enabled:
            self._start_gc()
    
    def _get_key_lock(self, key: str) -> threading.Lock:
        """获取指定 key 的锁 (懒加载)"""
        with self._key_locks_lock:
            if key not in self._key_locks:
                self._key_locks[key] = threading.Lock()
            return self._key_locks[key]
    
    def begin(self, read_only: bool = False) -> Transaction:
        """开始一个新事务"""
        return Transaction(self, read_only=read_only)
    
    def _get_visible(self, key: str, read_ts: int) -> Optional[Any]:
        """
        核心: 可见性判断
        
        可见性规则 (快照隔离):
        一个版本对某个事务可见，当且仅当:
        1. 版本的 commit_ts <= 事务的 start_ts (该版本在事务开始前就已提交)
        2. 该版本是满足条件 1 的最新版本
        
        遍历顺序: 从最新版本向旧版本遍历 (版本链按 commit_ts 降序排列)
        第一个满足 commit_ts <= read_ts 的版本就是目标版本
        
        Args:
            key: 要读取的 key
            read_ts: 读取事务的 start_ts (快照时间点)
        
        Returns:
            可见的值，如果 key 不存在或已删除则返回 None
        """
        # 无锁读取 - 读取操作永不被阻塞
        head = self._kv.get(key)
        if head is None:
            return None
        
        # 遍历版本链，找到第一个可见的版本
        current = head
        while current is not None:
            # 关键判断: 版本提交时间 <= 读取时间戳
            if current.commit_ts <= read_ts:
                # 找到了可见版本
                if current.is_deletion:
                    return None
                return current.value
            current = current.next
        
        # 没有找到可见版本 (所有版本都比当前事务新)
        return None
    
    def _check_conflicts(self, keys: Set[str], start_ts: int) -> bool:
        """
        冲突检测 - First-Committer-Wins 策略
        
        检查是否有其他事务在本事务开始 (start_ts) 之后提交了对这些 key 的修改
        
        Returns:
            True 表示无冲突，可以提交
            False 表示有冲突，应该中止
        """
        for key in keys:
            head = self._kv.get(key)
            if head is not None and head.commit_ts > start_ts:
                # 有更新的版本提交了，冲突
                return False
        return True
    
    def _apply_writes(self, writes: Dict[str, Any], deletions: Set[str], commit_ts: int) -> None:
        """
        原子应用所有写入到存储
        
        为了保证原子性:
        1. 按 key 字典序获取所有锁 (避免死锁)
        2. 一次性应用所有修改
        3. 按相反顺序释放锁
        """
        all_keys = list(writes.keys() | deletions)
        all_keys.sort()  # 按字典序加锁，避免死锁
        
        # 获取所有锁
        locks = []
        try:
            for key in all_keys:
                lock = self._get_key_lock(key)
                lock.acquire()
                locks.append((key, lock))
            
            # 应用写入
            for key, value in writes.items():
                self._append_version(key, value, commit_ts, is_deletion=False)
            
            # 应用删除
            for key in deletions:
                self._append_version(key, None, commit_ts, is_deletion=True)
        finally:
            # 释放锁 (逆序)
            for key, lock in reversed(locks):
                lock.release()
    
    def _append_version(self, key: str, value: Any, commit_ts: int, is_deletion: bool) -> None:
        """
        在版本链头部追加新版本
        
        版本链始终按 commit_ts 降序排列 (最新版本在前)
        因为 commit_ts 是单调递增的，新写入的版本永远是最新的
        所以直接插在链表头部即可
        """
        old_head = self._kv.get(key)
        new_version = Version(
            commit_ts=commit_ts,
            value=value,
            is_deletion=is_deletion,
            next=old_head
        )
        self._kv[key] = new_version
    
    def _start_gc(self) -> None:
        """启动后台GC线程"""
        self._gc_thread = threading.Thread(target=self._gc_loop, daemon=True)
        self._gc_thread.start()
    
    def _gc_loop(self) -> None:
        """GC 主循环 - 定期运行垃圾回收"""
        while not self._gc_stop_event.is_set():
            time.sleep(self._gc_interval)
            try:
                self._run_gc()
            except Exception as e:
                print(f"GC error: {e}")
    
    def _run_gc(self) -> None:
        """
        核心: 运行一次垃圾回收
        
        回收逻辑 (这是MVCC最棘手的部分):
        1. 获取 GC 水位线 = 最老活跃事务的 start_ts
           - 如果没有活跃事务，水位线 = 当前时间戳 (可以回收所有旧版本)
        2. 对于每个 key 的版本链:
           - 保留所有 commit_ts >= 水位线的版本
           - 回收所有 commit_ts < 水位线的版本
           - 但至少保留一个版本 (即使它低于水位线) 以确保能回答"key不存在"的查询
           - 如果最新版本是删除标记且低于水位线，可以完全删除整个 key
        
        安全保证:
        - 所有 commit_ts < 水位线 的版本，没有任何活跃事务能看到它们
        - 因为活跃事务的 start_ts >= 水位线
        - 它们只会看到 commit_ts <= start_ts 的版本
        - 所以 commit_ts < 水位线 <= start_ts 的版本一定满足 commit_ts < start_ts
        - 等等，这里需要更仔细的思考...
        
        正确的可见性分析:
        设 gc_watermark = min_active_start_ts
        对于任意活跃事务 T，有 T.start_ts >= gc_watermark
        
        T 能看到的版本 V 必须满足: V.commit_ts <= T.start_ts
        
        现在考虑版本 V_old 满足 V_old.commit_ts < gc_watermark:
        - V_old.commit_ts < gc_watermark <= T.start_ts
        - 所以 V_old.commit_ts < T.start_ts，即 V_old.commit_ts <= T.start_ts (整数)
        - 这意味着 V_old 对 T 是可见的！
        
        啊哈！这是关键的洞察力！我们不能回收 commit_ts < gc_watermark 的版本。
        正确的回收条件应该是:
        版本 V 可以被回收，当且仅当:
        存在一个比 V 更新的版本 V'，使得 V'.commit_ts <= gc_watermark
        
        换句话说:
        我们需要保留的版本是那些 "在某个活跃事务的快照中可能是最新的可见版本" 的版本。
        
        让我们重新设计:
        
        对于版本链: Vn -> Vn-1 -> ... -> V2 -> V1 -> V0 (Vn 最新)
        
        对于活跃事务 T (start_ts = S):
        T 能看到的最新版本是最大的 i 满足 Vi.commit_ts <= S
        
        假设 gc_watermark = min_S (所有活跃事务的最小 S)
        
        版本 Vi 可以被安全回收，当且仅当:
        存在 j > i (Vj 比 Vi 更新) 使得 Vj.commit_ts <= gc_watermark
        
        证明:
        对于任意活跃事务 T，其 start_ts = S >= gc_watermark
        如果 Vj.commit_ts <= gc_watermark，那么 Vj.commit_ts <= S
        所以 T 至少能看到 Vj，而 Vj 比 Vi 更新
        因此 Vi 不可能是任何活跃事务能看到的最新版本
        所以 Vi 可以被安全回收！
        
        这才是正确的回收条件！
        
        简化实现:
        找到第一个 (最新的) 满足 V.commit_ts <= gc_watermark 的版本
        这个版本之前的所有版本 (比它更旧的) 都可以被回收
        因为这个版本已经比它们都新，且对所有活跃事务可见
        """
        # 获取 GC 水位线
        gc_watermark = self._active_tracker.get_gc_watermark()
        if gc_watermark is None:
            # 没有活跃事务，可以回收所有旧版本，只保留最新版本
            gc_watermark = self._ts_oracle.current() + 1
        
        collected = 0
        keys_to_process = list(self._kv.keys())
        
        for key in keys_to_process:
            lock = self._get_key_lock(key)
            with lock:
                head = self._kv.get(key)
                if head is None:
                    continue
                
                # 找到第一个 (最新的) 满足 commit_ts <= gc_watermark 的版本
                # 这个版本和它之后的版本需要保留
                # 这个版本之前的版本 (链表中在它后面的) 可以被回收
                
                current = head
                prev = None
                first_visible_to_all = None
                first_visible_prev = None
                
                while current is not None:
                    if current.commit_ts <= gc_watermark:
                        first_visible_to_all = current
                        first_visible_prev = prev
                        break
                    prev = current
                    current = current.next
                
                if first_visible_to_all is None:
                    # 所有版本的 commit_ts 都 > gc_watermark
                    # 没有版本可以回收
                    continue
                
                # first_visible_to_all 是对所有活跃事务都可见的最新版本
                # 它之后的所有版本 (更旧的) 都可以被安全回收
                # 因为任何活跃事务能看到的最新版本一定是这个版本或更新的版本
                
                # 统计要回收的版本数
                to_collect = 0
                cur = first_visible_to_all.next
                while cur is not None:
                    to_collect += 1
                    cur = cur.next
                
                collected += to_collect
                
                # 截断链表 - first_visible_to_all 之后的版本全部丢弃
                first_visible_to_all.next = None
                
                # 检查是否可以完全删除这个 key
                # 如果 first_visible_to_all 是删除标记，且是链表头
                # 意味着最新版本就是删除，且对所有活跃事务可见
                # 这时可以安全删除整个 key
                if first_visible_to_all is head and first_visible_to_all.is_deletion:
                    del self._kv[key]
        
        # 更新 GC 统计
        self._gc_stats['collected_versions'] += collected
        self._gc_stats['runs'] += 1
        self._gc_stats['last_run_ts'] = time.time()
    
    def get_gc_stats(self) -> Dict[str, Any]:
        """获取 GC 统计信息"""
        return dict(self._gc_stats)
    
    def get_version_count(self, key: str) -> int:
        """获取指定 key 的版本数量 (用于调试和测试)"""
        head = self._kv.get(key)
        count = 0
        current = head
        while current is not None:
            count += 1
            current = current.next
        return count
    
    def get_all_version_counts(self) -> Dict[str, int]:
        """获取所有 key 的版本数量 (用于调试和测试)"""
        return {key: self.get_version_count(key) for key in self._kv}
    
    def shutdown(self) -> None:
        """关闭存储，停止GC线程"""
        if self._gc_enabled and self._gc_thread is not None:
            self._gc_stop_event.set()
            self._gc_thread.join(timeout=2.0)
    
    def __del__(self):
        self.shutdown()
