using System;
using System.Collections;
using System.Collections.Generic;
using System.Threading;
using Cysharp.Threading.Tasks;
using UnityEngine;

/// <summary>
/// 分帧辅助扩展 —— UniTask 版本。
/// </summary>
public static class FrameSplitExtensions
{
    // ═══════════════════════════════════════════════════════════
    //  UniTask 扩展
    // ═══════════════════════════════════════════════════════════

    /// <summary>
    /// 将任意 UniTask 包装成“可分帧等待”版本。
    /// await 期间会按帧预算让出，避免长时间阻塞主线程。
    ///
    /// 用法：
    ///   await someUniTask.AsFrameSplit();
    /// </summary>
    public static async UniTask AsFrameSplit(this UniTask task, float budgetMs = 4f,
                                              CancellationToken cancellationToken = default)
    {
        bool done = false;
        Exception caught = null;
    
        task.ContinueWith(() => done = true)
            .Forget(ex => { caught = ex; done = true; });
    
        while (!done)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await UniTask.Yield(PlayerLoopTiming.Update);
        }
    
        if (caught != null) throw caught;
    }

    /// <summary>
    /// 带返回值版本。
    /// </summary>
    public static async UniTask<T> AsFrameSplit<T>(this UniTask<T> task, float budgetMs = 4f,
                                                    CancellationToken cancellationToken = default)
    {
        bool done = false;
        T result = default;
        Exception caught = null;

        task.ContinueWith(r => { result = r; done = true; })
            .Forget(ex => { caught = ex; done = true; });

        while (!done)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await UniTask.Yield(PlayerLoopTiming.Update);
        }

        if (caught != null) throw caught;
        return result;
    }

    /// <summary>
    /// 对列表按时间预算分帧处理，返回 UniTask。
    ///
    /// 用法：
    ///   await bigList.ForEachFrameSplitAsync(item => Process(item), budgetMs: 3f);
    /// </summary>
    public static async UniTask ForEachFrameSplitAsync<T>(
        this IList<T> list,
        Action<T> processor,
        float budgetMs = 4f,
        CancellationToken cancellationToken = default)
    {
        float budget = budgetMs / 1000f;
        float deadline = Time.realtimeSinceStartup + budget;

        foreach (var item in list)
        {
            cancellationToken.ThrowIfCancellationRequested();
            processor(item);

            if (Time.realtimeSinceStartup >= deadline)
            {
                await UniTask.Yield(PlayerLoopTiming.Update);
                deadline = Time.realtimeSinceStartup + budget;
            }
        }
    }

    /// <summary>
    /// 异步版本：每个元素可以是异步操作，按帧预算切片。
    ///
    /// 用法：
    ///   await assetPaths.ForEachFrameSplitAsync(async path => {
    ///       var asset = await LoadAssetAsync(path);
    ///       Register(asset);
    ///   });
    /// </summary>
    public static async UniTask ForEachFrameSplitAsync<T>(
        this IList<T> list,
        Func<T, UniTask> asyncProcessor,
        float budgetMs = 4f,
        CancellationToken cancellationToken = default)
    {
        float budget = budgetMs / 1000f;
        float deadline = Time.realtimeSinceStartup + budget;

        foreach (var item in list)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await asyncProcessor(item);

            if (Time.realtimeSinceStartup >= deadline)
            {
                await UniTask.Yield(PlayerLoopTiming.Update);
                deadline = Time.realtimeSinceStartup + budget;
            }
        }
    }

    // ═══════════════════════════════════════════════════════════
    //  IEnumerator 扩展
    // ═══════════════════════════════════════════════════════════

    /// <summary>
    /// 将协程转成 UniTask，可直接 await。
    ///
    /// 用法：
    ///   await MyCoroutine().ToUniTask();
    /// </summary>
    public static UniTask ToUniTask(this IEnumerator coroutine,
                                    CancellationToken cancellationToken = default)
    {
        return FrameScheduler.Instance.RunAsync(coroutine, cancellationToken: cancellationToken);
    }
}

/// <summary>
/// UniTask 版 Builder —— 流式 API，混合同步/异步步骤。
///
/// 用法：
///   await FrameTaskBuilder.Create("GameInit")
///       .Add(LoadConfigCoroutine())
///       .AddAsync(async () => await DownloadPatchAsync())
///       .Add(() => InitUI())
///       .RunAsync();
/// </summary>
public class FrameTaskBuilder
{
    private readonly List<Func<UniTask>> _steps = new List<Func<UniTask>>();
    private string _tag = "builder";
    private float _budgetMs = 4f;

    public static FrameTaskBuilder Create(string tag = "builder") =>
        new FrameTaskBuilder { _tag = tag };

    /// <summary>添加协程步骤（自动转 UniTask）。</summary>
    public FrameTaskBuilder Add(IEnumerator coroutine)
    {
        _steps.Add(() => coroutine.ToUniTask());
        return this;
    }

    /// <summary>添加同步步骤。</summary>
    public FrameTaskBuilder Add(Action syncStep)
    {
        _steps.Add(() =>
        {
            syncStep?.Invoke();
            return UniTask.CompletedTask;
        });
        return this;
    }

    /// <summary>添加异步步骤。</summary>
    public FrameTaskBuilder AddAsync(Func<UniTask> asyncStep)
    {
        _steps.Add(asyncStep);
        return this;
    }

    /// <summary>添加带返回值的异步步骤（结果丢弃，只等完成）。</summary>
    public FrameTaskBuilder AddAsync<T>(Func<UniTask<T>> asyncStep)
    {
        _steps.Add(async () => await asyncStep());
        return this;
    }

    /// <summary>设置每帧时间预算（毫秒）。</summary>
    public FrameTaskBuilder Budget(float ms)
    {
        _budgetMs = ms;
        return this;
    }

    /// <summary>
    /// 异步执行所有步骤，可直接 await。
    ///
    /// 用法：
    ///   await FrameTaskBuilder.Create().Add(...).AddAsync(...).RunAsync();
    ///   Debug.Log("全部完成");
    /// </summary>
    public async UniTask RunAsync(CancellationToken cancellationToken = default)
    {
        FrameScheduler.Instance.BudgetSeconds = _budgetMs / 1000f;
        foreach (var step in _steps)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await step();
        }
    }
}
