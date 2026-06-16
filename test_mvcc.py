"""
MVCC KV 存储测试套件

测试覆盖:
1. 基本CRUD操作
2. 快照隔离 - 并发读事务看到各自的一致视图
3. 读写不阻塞 - 读永不阻塞写，写永不阻塞读
4. GC安全回收 - 长事务存在时不破坏其快照视图
5. First-Committer-Wins 冲突检测
6. 高并发压力测试
"""

import threading
import time
import random
from typing import List, Dict
from mvcc_kv import MVCCStore, Transaction


def test_basic_crud():
    """测试基本的CRUD操作"""
    print("=== 测试1: 基本CRUD操作 ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        # 写入
        with store.begin() as txn:
            txn.put("key1", "value1")
            txn.put("key2", "value2")
        
        # 读取
        with store.begin(read_only=True) as txn:
            assert txn.get("key1") == "value1"
            assert txn.get("key2") == "value2"
            assert txn.get("key3") is None
        
        # 更新
        with store.begin() as txn:
            txn.put("key1", "value1_updated")
        
        with store.begin(read_only=True) as txn:
            assert txn.get("key1") == "value1_updated"
        
        # 删除
        with store.begin() as txn:
            txn.delete("key2")
        
        with store.begin(read_only=True) as txn:
            assert txn.get("key2") is None
        
        # 验证版本链
        assert store.get_version_count("key1") == 2
        assert store.get_version_count("key2") == 2  # 删除也创建版本
        
        print("✓ 基本CRUD测试通过")
    finally:
        store.shutdown()


def test_snapshot_isolation():
    """
    测试快照隔离
    
    场景:
    - 事务T1开始，读取key="balance"的值
    - 在T1执行过程中，事务T2修改balance并提交
    - T1继续读取，应该仍然看到旧值 (快照视图)
    - 新事务T3开始，应该看到新值
    """
    print("\n=== 测试2: 快照隔离 ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        # 初始值
        with store.begin() as txn:
            txn.put("balance", 100)
        
        # 捕获T1的开始时间戳
        t1_values = []
        t1_start_ts = None
        t1_commit_ts = None
        
        # T1: 长事务，先读一次，等待T2修改后再读一次
        def run_t1():
            nonlocal t1_start_ts, t1_commit_ts
            with store.begin(read_only=True) as t1:
                t1_start_ts = t1.start_ts
                # 第一次读取
                val1 = t1.get("balance")
                t1_values.append(val1)
                
                # 等待T2完成修改
                time.sleep(0.3)
                
                # 第二次读取 - 应该仍然看到旧值 (快照隔离)
                val2 = t1.get("balance")
                t1_values.append(val2)
                t1_commit_ts = t1.start_ts
        
        # T2: 修改balance
        t2_values = []
        def run_t2():
            time.sleep(0.1)  # 确保T1先开始
            with store.begin() as t2:
                current = t2.get("balance")
                t2.put("balance", current + 50)  # 100 -> 150
            t2_values.append(150)
        
        # 启动线程
        t1_thread = threading.Thread(target=run_t1)
        t2_thread = threading.Thread(target=run_t2)
        
        t1_thread.start()
        t2_thread.start()
        t1_thread.join()
        t2_thread.join()
        
        # 验证T1的快照视图 - 两次都应该读到100
        print(f"  T1 start_ts: {t1_start_ts}")
        print(f"  T1 读取值: {t1_values}")
        print(f"  T2 写入值: {t2_values}")
        
        assert t1_values == [100, 100], f"T1 快照隔离失败: {t1_values}"
        assert t2_values == [150]
        
        # T3: 新事务应该看到新值150
        with store.begin(read_only=True) as t3:
            t3_val = t3.get("balance")
            assert t3_val == 150, f"T3 应该看到新值: {t3_val}"
        
        print(f"  T3 读取值: {t3_val}")
        print("✓ 快照隔离测试通过")
    finally:
        store.shutdown()


def test_read_your_writes():
    """测试 Read-Your-Writes 语义 - 事务能看到自己的写入"""
    print("\n=== 测试3: Read-Your-Writes ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        with store.begin() as txn:
            txn.put("key", "v1")
            assert txn.get("key") == "v1"  # 看到自己的写入
            
            txn.put("key", "v2")
            assert txn.get("key") == "v2"  # 看到更新的写入
            
            txn.delete("key")
            assert txn.get("key") is None  # 看到自己的删除
        
        print("✓ Read-Your-Writes 测试通过")
    finally:
        store.shutdown()


def test_first_committer_wins():
    """
    测试 First-Committer-Wins 冲突检测
    
    场景:
    - 事务T1和T2几乎同时开始，都要修改同一个key
    - 先提交的事务成功，后提交的事务因冲突中止
    """
    print("\n=== 测试4: First-Committer-Wins 冲突检测 ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        # 初始值
        with store.begin() as txn:
            txn.put("counter", 0)
        
        results = {'t1': None, 't2': None}
        barriers = {'t1_ready': threading.Event(), 't2_ready': threading.Event()}
        
        def run_txn(txn_name: str, increment: int):
            # 两个事务同时开始
            with store.begin() as txn:
                # 读取当前值
                current = txn.get("counter")
                
                # 等待另一个事务也读到了旧值
                barriers[f'{txn_name}_ready'].set()
                other_barrier = 't2_ready' if txn_name == 't1' else 't1_ready'
                barriers[other_barrier].wait(timeout=1.0)
                
                # 修改
                txn.put("counter", current + increment)
                
                # 提交 - 应该有一个失败
                committed = txn.commit()
                results[txn_name] = committed
        
        t1 = threading.Thread(target=run_txn, args=('t1', 1))
        t2 = threading.Thread(target=run_txn, args=('t2', 10))
        
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        
        # 应该恰好一个成功，一个失败
        print(f"  T1 提交结果: {results['t1']}")
        print(f"  T2 提交结果: {results['t2']}")
        
        assert results['t1'] != results['t2'], "应该恰好一个事务成功"
        
        # 检查最终值
        with store.begin(read_only=True) as txn:
            final_val = txn.get("counter")
            expected = 1 if results['t1'] else 10
            assert final_val == expected, f"最终值错误: {final_val}, 期望: {expected}"
            print(f"  最终值: {final_val}")
        
        print("✓ First-Committer-Wins 测试通过")
    finally:
        store.shutdown()


def test_gc_safety_with_long_transaction():
    """
    测试GC安全回收 - 最棘手的部分
    
    场景:
    - 写入多个版本 (v1, v2, v3, v4, v5)
    - 启动一个长事务T1，此时它的快照应该看到v2
    - 在T1运行期间，继续写入新版本 (v6, v7)
    - 运行GC，确保T1需要的v2不会被回收
    - 同时v1应该被安全回收 (因为v2对所有活跃事务可见)
    """
    print("\n=== 测试5: GC安全回收 (最棘手的部分) ===")
    store = MVCCStore(gc_enabled=False)  # 手动控制GC
    
    try:
        # 写入v1-v5
        versions_written = []
        for i in range(1, 6):
            with store.begin() as txn:
                txn.put("key", f"v{i}")
                versions_written.append(f"v{i}")
        
        assert store.get_version_count("key") == 5
        print(f"  写入v1-v5完成，版本数: {store.get_version_count('key')}")
        
        # 启动长事务T1
        t1_snapshot = []
        t1_finished = threading.Event()
        
        def run_long_txn():
            with store.begin(read_only=True) as t1:
                print(f"  长事务T1开始，start_ts: {t1.start_ts}")
                # 此时T1的快照应该看到v5 (最新版本)
                val = t1.get("key")
                t1_snapshot.append(val)
                print(f"  T1第一次读取: {val}")
                
                # 在T1运行期间，继续写入新版本
                time.sleep(0.2)
                
                # 再次读取，应该还是v5
                val2 = t1.get("key")
                t1_snapshot.append(val2)
                print(f"  T1第二次读取: {val2}")
                
                # 等待GC运行
                time.sleep(0.5)
                
                # GC运行后再次读取，仍然应该是v5
                val3 = t1.get("key")
                t1_snapshot.append(val3)
                print(f"  T1第三次读取(GC后): {val3}")
                
                t1_finished.set()
                
                # 继续保持事务活跃一段时间
                time.sleep(0.3)
        
        # 启动长事务
        t1_thread = threading.Thread(target=run_long_txn)
        t1_thread.start()
        
        # 等待T1开始后，写入v6-v8
        time.sleep(0.1)
        for i in range(6, 9):
            with store.begin() as txn:
                txn.put("key", f"v{i}")
            print(f"  写入v{i}")
        
        print(f"  写入v6-v8后，版本数: {store.get_version_count('key')}")
        
        # 现在版本链是: v8 -> v7 -> v6 -> v5 -> v4 -> v3 -> v2 -> v1
        # GC水位线 = T1的start_ts
        # 可以回收所有在 "对所有活跃事务可见的最新版本" 之后的版本
        # 
        # 假设T1的start_ts对应的可见版本是v5
        # 那么v1-v4都可以被回收 (因为v5比它们都新，且对所有活跃事务可见)
        # v5-v8必须保留
        
        # 手动运行GC
        print(f"  运行GC...")
        store._run_gc()
        
        gc_stats = store.get_gc_stats()
        versions_after_gc = store.get_version_count("key")
        print(f"  GC后版本数: {versions_after_gc}")
        print(f"  GC回收版本数: {gc_stats['collected_versions']}")
        
        # 验证T1仍然能正确读取
        t1_finished.wait()
        t1_thread.join()
        
        # T1所有读取都应该是v5
        assert all(v == "v5" for v in t1_snapshot), f"T1读取错误: {t1_snapshot}"
        
        # 验证GC正确回收了v1-v4，保留了v5-v8 (4个版本)
        assert versions_after_gc == 4, f"GC后应该保留4个版本，实际: {versions_after_gc}"
        
        # 验证新事务能读到最新版本v8
        with store.begin(read_only=True) as txn:
            assert txn.get("key") == "v8"
        
        print(f"  T1的所有读取: {t1_snapshot}")
        print("✓ GC安全回收测试通过")
    finally:
        store.shutdown()


def test_read_write_non_blocking():
    """
    测试读写互不阻塞
    
    场景:
    - 启动一个持续写入的线程
    - 启动多个持续读取的线程
    - 验证读取操作永远不会被写入阻塞
    - 验证写入操作永远不会被读取阻塞
    """
    print("\n=== 测试6: 读写互不阻塞 ===")
    store = MVCCStore(gc_enabled=True, gc_interval=0.1)
    
    try:
        # 初始值
        with store.begin() as txn:
            txn.put("counter", 0)
        
        stop_event = threading.Event()
        write_times: List[float] = []
        read_times: List[float] = []
        write_errors = 0
        read_errors = 0
        
        def writer():
            nonlocal write_errors
            while not stop_event.is_set():
                try:
                    start = time.time()
                    with store.begin() as txn:
                        current = txn.get("counter") or 0
                        txn.put("counter", current + 1)
                        # 部分提交失败是正常的 (冲突)
                    elapsed = time.time() - start
                    write_times.append(elapsed)
                    time.sleep(0.001)  # 稍微限速
                except Exception as e:
                    write_errors += 1
        
        def reader():
            nonlocal read_errors
            while not stop_event.is_set():
                try:
                    start = time.time()
                    with store.begin(read_only=True) as txn:
                        val = txn.get("counter")
                        # 验证值的合理性
                        assert val is None or isinstance(val, int)
                    elapsed = time.time() - start
                    read_times.append(elapsed)
                    time.sleep(0.0005)  # 稍微限速
                except Exception as e:
                    read_errors += 1
        
        # 启动1个写线程，5个读线程
        threads = []
        threads.append(threading.Thread(target=writer))
        for _ in range(5):
            threads.append(threading.Thread(target=reader))
        
        for t in threads:
            t.start()
        
        # 运行2秒
        time.sleep(2.0)
        stop_event.set()
        
        for t in threads:
            t.join()
        
        # 统计
        avg_write = sum(write_times) / len(write_times) if write_times else 0
        max_write = max(write_times) if write_times else 0
        avg_read = sum(read_times) / len(read_times) if read_times else 0
        max_read = max(read_times) if read_times else 0
        
        print(f"  写入次数: {len(write_times)}, 平均: {avg_write*1000:.2f}ms, 最大: {max_write*1000:.2f}ms")
        print(f"  读取次数: {len(read_times)}, 平均: {avg_read*1000:.2f}ms, 最大: {max_read*1000:.2f}ms")
        print(f"  写入错误: {write_errors}, 读取错误: {read_errors}")
        print(f"  GC统计: {store.get_gc_stats()}")
        
        # 验证: 读取操作应该非常快 (无锁)
        assert avg_read < 0.01, f"读取平均时间过长: {avg_read*1000:.2f}ms"
        # 验证: 没有读取错误
        assert read_errors == 0, f"有 {read_errors} 个读取错误"
        # 验证: 写入也应该比较快
        assert avg_write < 0.05, f"写入平均时间过长: {avg_write*1000:.2f}ms"
        
        print("✓ 读写互不阻塞测试通过")
    finally:
        store.shutdown()


def test_concurrent_snapshot_consistency():
    """
    测试高并发下的快照一致性
    
    场景:
    - 多个事务并发写入不同的key
    - 多个只读事务并发读取
    - 每个只读事务在其生命周期内看到的视图应该一致
    """
    print("\n=== 测试7: 高并发快照一致性 ===")
    store = MVCCStore(gc_enabled=True, gc_interval=0.1)
    
    try:
        # 初始化一些key
        num_keys = 10
        with store.begin() as txn:
            for i in range(num_keys):
                txn.put(f"key_{i}", 0)
        
        stop_event = threading.Event()
        inconsistencies = []
        snapshots_taken = 0
        
        def writer():
            while not stop_event.is_set():
                try:
                    with store.begin() as txn:
                        key_idx = random.randint(0, num_keys - 1)
                        key = f"key_{key_idx}"
                        current = txn.get(key) or 0
                        txn.put(key, current + 1)
                except:
                    pass  # 冲突是正常的
                time.sleep(0.001)
        
        def snapshot_reader():
            nonlocal snapshots_taken
            while not stop_event.is_set():
                try:
                    with store.begin(read_only=True) as txn:
                        # 读取所有key，记录它们的值
                        snapshot1 = {}
                        for i in range(num_keys):
                            snapshot1[f"key_{i}"] = txn.get(f"key_{i}")
                        
                        # 稍微等待，再次读取
                        time.sleep(0.01)
                        
                        snapshot2 = {}
                        for i in range(num_keys):
                            snapshot2[f"key_{i}"] = txn.get(f"key_{i}")
                        
                        # 两次快照应该完全一致 (同一个事务的快照视图)
                        if snapshot1 != snapshot2:
                            inconsistencies.append((snapshot1, snapshot2))
                        
                        snapshots_taken += 1
                except Exception as e:
                    print(f"Reader error: {e}")
        
        # 启动3个写线程，5个快照读线程
        threads = []
        for _ in range(3):
            threads.append(threading.Thread(target=writer))
        for _ in range(5):
            threads.append(threading.Thread(target=snapshot_reader))
        
        for t in threads:
            t.start()
        
        # 运行3秒
        time.sleep(3.0)
        stop_event.set()
        
        for t in threads:
            t.join()
        
        print(f"  快照数量: {snapshots_taken}")
        print(f"  不一致数量: {len(inconsistencies)}")
        print(f"  GC统计: {store.get_gc_stats()}")
        
        if inconsistencies:
            print(f"  第一个不一致: {inconsistencies[0]}")
        
        assert len(inconsistencies) == 0, f"发现 {len(inconsistencies)} 个快照不一致"
        
        print("✓ 高并发快照一致性测试通过")
    finally:
        store.shutdown()


def test_gc_watermark_progression():
    """
    测试GC水位线随事务完成而推进
    
    场景:
    - 有长事务T1运行时，GC水位线停留在T1的start_ts
    - T1完成后，GC水位线推进，可以回收更多版本
    """
    print("\n=== 测试8: GC水位线推进 ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        # 写入初始版本
        for i in range(5):
            with store.begin() as txn:
                txn.put("key", f"v{i}")
        
        # 启动长事务T1
        t1 = store.begin(read_only=True)
        t1_start_ts = t1.start_ts
        print(f"  T1 start_ts: {t1_start_ts}")
        
        # 验证T1能读到v4
        assert t1.get("key") == "v4"
        
        # 写入更多版本
        for i in range(5, 10):
            with store.begin() as txn:
                txn.put("key", f"v{i}")
        
        print(f"  写入v5-v9后，版本数: {store.get_version_count('key')}")
        
        # 运行GC - 水位线是t1_start_ts
        # 只能回收那些在"对所有活跃事务可见的最新版本"之后的版本
        store._run_gc()
        versions_after_first_gc = store.get_version_count("key")
        print(f"  T1活跃时GC后版本数: {versions_after_first_gc}")
        
        # 此时T1应该仍然能读到v4
        assert t1.get("key") == "v4"
        
        # 完成T1
        t1.commit()
        
        # 现在没有活跃事务了，运行GC应该能回收更多
        store._run_gc()
        versions_after_second_gc = store.get_version_count("key")
        print(f"  T1完成后GC后版本数: {versions_after_second_gc}")
        
        # 应该只保留最新版本 (v9)
        assert versions_after_second_gc == 1, f"应该只保留1个版本，实际: {versions_after_second_gc}"
        
        # 新事务能读到v9
        with store.begin(read_only=True) as txn:
            assert txn.get("key") == "v9"
        
        print("✓ GC水位线推进测试通过")
    finally:
        store.shutdown()


def test_atomic_commit():
    """
    测试事务提交的原子性
    
    场景:
    - 事务写入多个key
    - 要么全部成功，要么全部失败
    """
    print("\n=== 测试9: 事务原子性 ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        # 初始化
        with store.begin() as txn:
            txn.put("a", 1)
            txn.put("b", 2)
        
        # 尝试提交一个会冲突的事务
        # 先启动T1读取a和b
        t1 = store.begin()
        assert t1.get("a") == 1
        assert t1.get("b") == 2
        
        # 在T1提交前，T2修改a并提交
        with store.begin() as t2:
            t2.put("a", 100)
        
        # 现在T1尝试修改a和b，应该因冲突而全部回滚
        t1.put("a", 10)
        t1.put("b", 20)
        committed = t1.commit()
        
        assert committed == False, "T1应该因冲突而中止"
        
        # 验证a和b都没有被T1修改
        with store.begin(read_only=True) as txn:
            assert txn.get("a") == 100  # T2的修改
            assert txn.get("b") == 2    # 保持原值
        
        print("✓ 事务原子性测试通过")
    finally:
        store.shutdown()


def test_read_only_optimization():
    """
    测试只读事务优化
    
    只读事务不需要获取commit_ts，也不需要冲突检测
    """
    print("\n=== 测试10: 只读事务优化 ===")
    store = MVCCStore(gc_enabled=False)
    
    try:
        with store.begin() as txn:
            txn.put("key", "value")
        
        # 只读事务应该很快完成
        start = time.time()
        for _ in range(1000):
            with store.begin(read_only=True) as txn:
                txn.get("key")
        elapsed = time.time() - start
        
        print(f"  1000个只读事务耗时: {elapsed*1000:.2f}ms")
        assert elapsed < 1.0, "只读事务太慢了"
        
        print("✓ 只读事务优化测试通过")
    finally:
        store.shutdown()


def main():
    """运行所有测试"""
    print("=" * 60)
    print("MVCC KV 存储测试套件")
    print("=" * 60)
    
    tests = [
        test_basic_crud,
        test_snapshot_isolation,
        test_read_your_writes,
        test_first_committer_wins,
        test_gc_safety_with_long_transaction,
        test_read_write_non_blocking,
        test_concurrent_snapshot_consistency,
        test_gc_watermark_progression,
        test_atomic_commit,
        test_read_only_optimization,
    ]
    
    passed = 0
    failed = 0
    
    for test in tests:
        try:
            test()
            passed += 1
        except AssertionError as e:
            print(f"\n✗ {test.__name__} 失败: {e}")
            failed += 1
        except Exception as e:
            print(f"\n✗ {test.__name__} 异常: {e}")
            import traceback
            traceback.print_exc()
            failed += 1
    
    print("\n" + "=" * 60)
    print(f"测试结果: {passed} 通过, {failed} 失败")
    print("=" * 60)
    
    return failed == 0


if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
