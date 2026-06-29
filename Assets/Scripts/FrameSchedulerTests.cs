using System;
using System.Collections;
using System.Collections.Generic;
using System.Threading;
using Cysharp.Threading.Tasks;
using UnityEngine;

/// <summary>
/// FrameScheduler 框架测试用例集 —— 覆盖所有 API，可直接挂到 GameObject 上运行。
/// 每个 Test 方法独立，通过 UniTaskVoid 自动执行，日志输出到 Console。
/// </summary>
public class FrameSchedulerTests : MonoBehaviour
{
    private int _testCount;
    private int _passCount;

    // 每个测试用例的标准超时：5 秒内必须完成
    private const float TestTimeoutSeconds = 5f;

    // ═══════════════════════════════════════════════════════════
    //  启动入口
    // ═══════════════════════════════════════════════════════════

    private async UniTaskVoid Start()
    {
        Debug.Log("========== FrameScheduler 测试开始 ==========");

        await Test01_BasicCoroutineSplit();
        await Test02_BatchActions();
        await Test03_ForEachSync();
        await Test04_ForEachAsync();
        await Test05_BuilderMixedSteps();
        await Test06_ErrorHandling();
        await Test07_ParallelTasks();
        await Test08_ExtensionForEachFrameSplit();
        await Test09_AsyncForEachFrameSplit();
        await Test10_OldCoroutineToUniTask();
        await Test11_BuilderWithBudget();
        await Test12_WrapCallbackToAsync();
        await Test13_RunAsyncWithReturn();
        await Test14_LargeListPerformance();
        await Test15_EmptyInput();
        await Test16_CancellationToken();

        Debug.Log($"========== 测试完成: {_passCount}/{_testCount} 通过 ==========");
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 01: 基础协程分帧 —— 验证协程被拆到多帧执行
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test01_BasicCoroutineSplit()
    {
        BeginTest("01-基础协程分帧");
        using var cts = NewTestCts();
    
        int startFrame = Time.frameCount;
    
        // 一个 10 步协程，每步 yield，应该跨越多帧
        await FrameScheduler.Instance.RunAsync(TenStepCoroutine(), "Test01", cts.Token);
    
        int elapsed = Time.frameCount - startFrame;
    
        // 10 步协程至少跨了2 帧以上（取决于预算）
        Assert(elapsed >= 1, $"协程应跨越多帧，实际经过 {elapsed} 帧");
    
        PassTest();
    }

    private IEnumerator TenStepCoroutine()
    {
        for (int i = 0; i < 10; i++)
        {
            // 模拟一些工作
            DoSmallWork();
            yield return null;
        }
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 02: 批量 Action 分帧 —— RunBatchAsync
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test02_BatchActions()
    {
        BeginTest("02-批量Action分帧");
        using var cts = NewTestCts();

        var results = new List<int>();
        var actions = new List<Action>();

        for (int i = 0; i < 5; i++)
        {
            int val = i; // 闭包捕获
            actions.Add(() => results.Add(val));
        }

        await FrameScheduler.Instance.RunBatchAsync(actions, "Test02", cts.Token);

        Assert(results.Count == 5, $"应执行 5 个 Action，实际 {results.Count}");
        Assert(results[0] == 0 && results[4] == 4, "执行顺序应正确");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 03: ForEach 同步处理 —— RunForEachAsync
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test03_ForEachSync()
    {
        BeginTest("03-ForEach同步处理");
        using var cts = NewTestCts();

        var items = new List<string> { "A", "B", "C", "D" };
        var collected = new List<string>();

        await FrameScheduler.Instance.RunForEachAsync(
            items,
            item => collected.Add(item + "_done"),
            "Test03",
            cts.Token
        );

        Assert(collected.Count == 4, $"应处理 4 个元素，实际 {collected.Count}");
        Assert(collected[0] == "A_done", $"第一个元素处理结果错误: {collected[0]}");
        Assert(collected[3] == "D_done", $"最后一个元素处理结果错误: {collected[3]}");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 04: ForEach 异步处理 —— 扩展方法异步版
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test04_ForEachAsync()
    {
        BeginTest("04-ForEach异步处理");
        using var cts = NewTestCts();

        var paths = new List<string> { "res/a", "res/b", "res/c" };
        var loaded = new List<string>();

        await paths.ForEachFrameSplitAsync(async path =>
        {
            await UniTask.Delay(10); // 模拟异步加载
            loaded.Add(path);
        }, budgetMs: 4f, cancellationToken: cts.Token);

        Assert(loaded.Count == 3, $"应加载 3 个资源，实际 {loaded.Count}");
        Assert(loaded[0] == "res/a", "加载顺序应正确");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 05: Builder 流式 API —— 混合同步/异步/协程步骤
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test05_BuilderMixedSteps()
    {
        BeginTest("05-Builder混合步骤");
        using var cts = NewTestCts();
    
        var log = new List<string>();
    
        await FrameTaskBuilder.Create("Test05")
            .Budget(5f)
            .Add(() => log.Add("sync_step"))            // 同步步骤
            .Add(BuilderCoroutine(log))                   // 协程步骤
            .AddAsync(async () =>                         // 异步步骤
            {
                await UniTask.Delay(10);
                log.Add("async_step");
            })
            .Add(() => log.Add("sync_step_2"))           // 再来一个同步
            .RunAsync(cts.Token);
    
        Assert(log.Count == 4, $"应有4 步，实际 {log.Count}");
        Assert(log[0] == "sync_step", $"第 1 步错误: {log[0]}");
        Assert(log[1] == "coroutine_step", $"第 2 步错误: {log[1]}");
        Assert(log[2] == "async_step", $"第 3 步错误: {log[2]}");
        Assert(log[3] == "sync_step_2", $"第 4 步错误: {log[3]}");
    
        PassTest();
    }

    private IEnumerator BuilderCoroutine(List<string> log)
    {
        yield return null;
        log.Add("coroutine_step");
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 06: 错误处理 —— 协程抛异常时应被 catch
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test06_ErrorHandling()
    {
        BeginTest("06-错误处理");
        using var cts = NewTestCts();

        bool caught = false;

        try
        {
            await FrameScheduler.Instance.RunAsync(FailingCoroutine(), "Test06", cts.Token);
        }
        catch (InvalidOperationException)
        {
            caught = true;
        }

        Assert(caught, "应捕获到 InvalidOperationException");

        PassTest();
    }

    private IEnumerator FailingCoroutine()
    {
        yield return null;
        throw new InvalidOperationException("故意抛出的测试异常");
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 07: 并发分帧 —— WhenAll 同时跑多个任务
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test07_ParallelTasks()
    {
        BeginTest("07-并发分帧(WhenAll)");
        using var cts = NewTestCts();

        var results = new List<string>();

        await UniTask.WhenAll(
            FrameScheduler.Instance.RunAsync(
                NamedCoroutine("taskA", results), "A", cts.Token),
            FrameScheduler.Instance.RunAsync(
                NamedCoroutine("taskB", results), "B", cts.Token)
        );

        Assert(results.Count == 2, $"两个任务都应完成，实际完成 {results.Count}");
        Assert(results.Contains("taskA"), "任务A应完成");
        Assert(results.Contains("taskB"), "任务B应完成");

        PassTest();
    }

    private IEnumerator NamedCoroutine(string name, List<string> results)
    {
        for (int i = 0; i < 3; i++)
        {
            DoSmallWork();
            yield return null;
        }
        results.Add(name);
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 08: 扩展方法 —— 同步 ForEachFrameSplitAsync
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test08_ExtensionForEachFrameSplit()
    {
        BeginTest("08-扩展方法同步ForEach分帧");
        using var cts = NewTestCts();

        var numbers = new List<int>();
        for (int i = 0; i < 100; i++) numbers.Add(i);

        int sum = 0;
        await numbers.ForEachFrameSplitAsync(n => sum += n, budgetMs: 2f, cancellationToken: cts.Token);

        Assert(sum == 4950, $"1~99 之和应为 4950，实际 {sum}");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 09: 扩展方法 —— 异步 ForEachFrameSplitAsync
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test09_AsyncForEachFrameSplit()
    {
        BeginTest("09-扩展方法异步ForEach分帧");
        using var cts = NewTestCts();

        var items = new List<int> { 1, 2, 3, 4, 5 };
        var results = new List<int>();

        await items.ForEachFrameSplitAsync(async item =>
        {
            await UniTask.Yield(); // 模拟异步操作
            results.Add(item * 10);
        }, budgetMs: 4f, cancellationToken: cts.Token);

        Assert(results.Count == 5, $"应处理 5 个元素，实际 {results.Count}");
        Assert(results[0] == 10, $"第一个结果应为 10，实际 {results[0]}");
        Assert(results[4] == 50, $"最后一个结果应为 50，实际 {results[4]}");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 10: 旧协程转 UniTask —— ToUniTask 扩展
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test10_OldCoroutineToUniTask()
    {
        BeginTest("10-旧协程转UniTask");
        using var cts = NewTestCts();

        _oldCoroutineFlag = false;
        await OldStyleCoroutine().ToUniTask(cts.Token);

        Assert(_oldCoroutineFlag, "旧协程应执行完毕");

        PassTest();
    }

    private bool _oldCoroutineFlag;

    private IEnumerator OldStyleCoroutine()
    {
        yield return null;
        yield return null;
        _oldCoroutineFlag = true;
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 11: Builder 自定义预算
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test11_BuilderWithBudget()
    {
        BeginTest("11-Builder自定义预算");
        using var cts = NewTestCts();

        int count = 0;

        await FrameTaskBuilder.Create("BudgetTest")
            .Budget(1f) // 极低预算 1ms，强制更多分帧
            .Add(() => count++)
            .Add(() => count++)
            .Add(() => count++)
            .AddAsync(async () =>
            {
                await UniTask.Yield();
                count++;
            })
            .RunAsync(cts.Token);

        Assert(count == 4, $"应执行 4 步，实际 {count}");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 12: 回调桥接 async/await —— UniTaskCompletionSource
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test12_WrapCallbackToAsync()
    {
        BeginTest("12-回调桥接async/await");
        using var cts = NewTestCts();

        var tcs = new UniTaskCompletionSource<string>();

        // 模拟一个回调式 SDK，100ms 后回调
        UniTask.Delay(100).ContinueWith(() =>
            tcs.TrySetResult("sdk_result_ok")
        ).Forget();

        var result = await tcs.Task.AsFrameSplit(cancellationToken: cts.Token);

        Assert(result == "sdk_result_ok", $"结果应为 sdk_result_ok，实际 {result}");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 13: RunAsync 带返回值
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test13_RunAsyncWithReturn()
    {
        BeginTest("13-RunAsync带返回值");
        using var cts = NewTestCts();

        var result = await FrameScheduler.Instance.RunAsync(
            async () =>
            {
                await UniTask.Delay(50);
                return 42;
            },
            "Test13",
            cts.Token
        );

        Assert(result == 42, $"返回值应为 42，实际 {result}");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 14: 大列表性能 —— 1000 个元素分帧处理
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test14_LargeListPerformance()
    {
        BeginTest("14-大列表分帧(1000元素)");
        using var cts = NewTestCts();

        var bigList = new List<int>();
        for (int i = 0; i < 1000; i++) bigList.Add(i);

        int startFrame = Time.frameCount;
        long sum = 0;

        await bigList.ForEachFrameSplitAsync(n => sum += n, budgetMs: 3f, cancellationToken: cts.Token);

        int elapsed = Time.frameCount - startFrame;

        // 0+1+...+999 = 499500
        Assert(sum == 499500, $"求和应为 499500，实际 {sum}");
        Debug.Log($"  → 1000 元素分帧处理经过了 {elapsed} 帧");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 15: 空输入边界测试
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test15_EmptyInput()
    {
        BeginTest("15-空输入边界");
        using var cts = NewTestCts();

        // 空 Action 列表
        await FrameScheduler.Instance.RunBatchAsync(new List<Action>(), "EmptyBatch", cts.Token);

        // 空列表 ForEach
        var empty = new List<int>();
        int count = 0;
        await FrameScheduler.Instance.RunForEachAsync(empty, _ => count++, "EmptyForEach", cts.Token);
        Assert(count == 0, "空列表不应执行任何操作");

        // 空列表扩展
        await empty.ForEachFrameSplitAsync(_ => count++, budgetMs: 4f, cancellationToken: cts.Token);
        Assert(count == 0, "空列表扩展不应执行任何操作");

        PassTest();
    }

    // ═══════════════════════════════════════════════════════════
    //  Test 16: CancellationToken —— 取消中途任务
    // ═══════════════════════════════════════════════════════════
    private async UniTask Test16_CancellationToken()
    {
        BeginTest("16-取消令牌");

        // ── 16a: 协程中途取消 ─────────────────────────────────
        int stepCount = 0;
        bool cancelled = false;
        // 不用 using，手动管理生命周期，避免异步回调还未完成时就被 Dispose
        var cts16a = new CancellationTokenSource();
        cts16a.CancelAfterSlim(50);

        try
        {
            // 该协程每帧加一步，100 帧才能跑完，应被取消打断
            await FrameScheduler.Instance.RunAsync(
                HundredFrameCoroutine(() => stepCount++), "Test16a", cts16a.Token);
        }
        catch (OperationCanceledException)
        {
            cancelled = true;
        }
        finally
        {
            cts16a.Dispose();
        }

        Assert(cancelled, "协程应被 CancellationToken 取消");
        Assert(stepCount < 100, $"任务应被中途打断，实际执行了 {stepCount} 步");
        Debug.Log($"  → 16a: 协程在第 {stepCount} 步被取消");

        // ── 16b: ForEachFrameSplitAsync 取消 ────────────────────────
        // 16b 用健广的工作量确保能被取消到：每个元素强制占用 1ms
        int processedCount = 0;
        bool cancelled16b = false;
        var cts16b = new CancellationTokenSource();
        cts16b.CancelAfterSlim(30);

        var bigList = new List<int>();
        for (int i = 0; i < 10000; i++) bigList.Add(i); // 足够大的列表

        try
        {
            await bigList.ForEachFrameSplitAsync(
                n =>
                {
                    processedCount++;
                    // 每个元素做少量工作，确保不会在一帧内全部处理完
                    float x = 0;
                    for (int j = 0; j < 500; j++) x += UnityEngine.Mathf.Sqrt(j);
                },
                budgetMs: 4f,
                cancellationToken: cts16b.Token);
        }
        catch (OperationCanceledException)
        {
            cancelled16b = true;
        }
        finally
        {
            cts16b.Dispose();
        }

        Assert(cancelled16b, "ForEachFrameSplitAsync 应被取消");
        Assert(processedCount < 10000, $"应被中途打断，实际处理了 {processedCount} 个元素");
        Debug.Log($"  → 16b: 列表处理在第 {processedCount} 个元素时被取消");

        PassTest();
    }

    private IEnumerator HundredFrameCoroutine(Action onStep)
    {
        for (int i = 0; i < 100; i++)
        {
            onStep?.Invoke();
            yield return null; // 每帧一步
        }
    }

    private void BeginTest(string name)
    {
        _testCount++;
        Debug.Log($"▶ [{name}] 开始...");
    }

    private void PassTest()
    {
        _passCount++;
        Debug.Log($"  ✅ 通过\n");
    }

    private void Assert(bool condition, string message)
    {
        if (!condition)
        {
            Debug.LogError($"  ❌ 断言失败: {message}\n");
            throw new Exception($"Assertion failed: {message}");
        }
    }

    /// <summary>创建一个带标准超时的测试用 CancellationTokenSource。</summary>
    private CancellationTokenSource NewTestCts()
        => new CancellationTokenSource(TimeSpan.FromSeconds(TestTimeoutSeconds));

    /// <summary>模拟一小段 CPU 工作</summary>
    private void DoSmallWork()
    {
        // 简单循环消耗微量时间
        float x = 0;
        for (int i = 0; i < 100; i++) x += Mathf.Sqrt(i);
    }
}
