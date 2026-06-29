using System;
using System.Collections;
using System.Collections.Generic;
using System.Threading;
using Cysharp.Threading.Tasks;
using UnityEngine;

/// <summary>
/// 分帧任务调度器 —— 将耗时操作拆分到多帧执行，避免单帧卡顿。
/// 提供 UniTask async/await 接口，用 await 替代回调，代码线性可读。
/// 挂载到场景中任意持久 GameObject 上（或通过 FrameScheduler.Instance 自动创建）。
/// </summary>
public class FrameScheduler : MonoBehaviour
{
    #region 单例

    private static FrameScheduler _instance;

    public static FrameScheduler Instance
    {
        get
        {
            if (_instance == null)
            {
                var go = new GameObject("[FrameScheduler]");
                DontDestroyOnLoad(go);
                _instance = go.AddComponent<FrameScheduler>();
            }
            return _instance;
        }
    }

    private void Awake()
    {
        if (_instance != null && _instance != this)
        {
            Destroy(gameObject);
            return;
        }
        _instance = this;
        DontDestroyOnLoad(gameObject);
    }

    #endregion

    #region 配置

    [Header("每帧最大执行时间 (ms)，超出则挂起到下帧")]
    [SerializeField] private float maxMsPerFrame = 4f;

    [Header("单任务执行超过此时间(s)输出警告，0=不限制")]
    [SerializeField] private float warnAfterSeconds = 10f;

    /// <summary>每帧预算（秒）</summary>
    public float BudgetSeconds
    {
        get => maxMsPerFrame / 1000f;
        set => maxMsPerFrame = Mathf.Max(0.1f, value * 1000f);
    }

    #endregion

    #region 内部队列

    private readonly Queue<ScheduledTask> _taskQueue = new Queue<ScheduledTask>();
    private bool _isRunning;

    private struct ScheduledTask
    {
        public IEnumerator Enumerator;
        public Action OnComplete;
        public Action<Exception> OnError;
        public string Tag;
        public CancellationToken CancellationToken;
    }

    #endregion

    // ═══════════════════════════════════════════════════════════
    //  UniTask API
    // ═══════════════════════════════════════════════════════════

    /// <summary>
    /// 将一个协程包装成可 await 的 UniTask，按帧预算切片执行。
    ///
    /// 用法：
    ///   await FrameScheduler.Instance.RunAsync(LoadConfigCoroutine());
    ///   Debug.Log("配置加载完毕");
    /// </summary>
    public UniTask RunAsync(IEnumerator task, string tag = "",
                            CancellationToken cancellationToken = default)
    {
        var tcs = new UniTaskCompletionSource();
        Enqueue(
            task,
            onComplete: () => tcs.TrySetResult(),
            onError: ex => tcs.TrySetException(ex),
            tag: tag,
            cancellationToken: cancellationToken
        );
        return tcs.Task;
    }

    /// <summary>
    /// 将一个异步方法包装成分帧执行。
    /// 适合把已有的 UniTask 方法纳入分帧队列串行执行。
    ///
    /// 用法：
    ///   await FrameScheduler.Instance.RunAsync(async () => {
    ///       var data = await LoadRemoteConfig();
    ///       ApplyConfig(data);
    ///   });
    /// </summary>
    public UniTask RunAsync(Func<UniTask> asyncFunc, string tag = "",
                            CancellationToken cancellationToken = default)
    {
        var tcs    = new UniTaskCompletionSource();
        var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, this.GetCancellationTokenOnDestroy());
        int disposed = 0; // 防止双重 Dispose
        void DisposeLinked() { if (System.Threading.Interlocked.Exchange(ref disposed, 1) == 0) linked.Dispose(); }

        asyncFunc().ContinueWith(() => { DisposeLinked(); tcs.TrySetResult(); })
                   .AttachExternalCancellation(linked.Token)
                   .Forget(ex => { DisposeLinked(); tcs.TrySetException(ex); });
        return tcs.Task;
    }

    /// <summary>
    /// 带返回值的分帧异步执行。
    ///
    /// 用法：
    ///   var result = await FrameScheduler.Instance.RunAsync(LoadDataCoroutine&lt;MyData&gt;());
    /// </summary>
    public UniTask<T> RunAsync<T>(Func<UniTask<T>> asyncFunc, string tag = "",
                                   CancellationToken cancellationToken = default)
    {
        var tcs    = new UniTaskCompletionSource<T>();
        var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, this.GetCancellationTokenOnDestroy());
        int disposed = 0;
        void DisposeLinked() { if (System.Threading.Interlocked.Exchange(ref disposed, 1) == 0) linked.Dispose(); }

        asyncFunc().ContinueWith(result => { DisposeLinked(); tcs.TrySetResult(result); })
                   .AttachExternalCancellation(linked.Token)
                   .Forget(ex => { DisposeLinked(); tcs.TrySetException(ex); });
        return tcs.Task;
    }

    /// <summary>
    /// 批量 Action 分帧执行，返回可 await 的 UniTask。
    ///
    /// 用法：
    ///   await FrameScheduler.Instance.RunBatchAsync(initSteps);
    ///   EnterGame();
    /// </summary>
    public UniTask RunBatchAsync(IList<Action> actions, string tag = "batch",
                                  CancellationToken cancellationToken = default)
    {
        return RunAsync(BatchEnumerator(actions), tag, cancellationToken);
    }

    /// <summary>
    /// 对集合分帧处理，返回可 await 的 UniTask。
    ///
    /// 用法：
    ///   await FrameScheduler.Instance.RunForEachAsync(npcDataList, data => SpawnNpc(data));
    ///   Debug.Log("全部 NPC 生成完毕");
    /// </summary>
    public UniTask RunForEachAsync<T>(IList<T> items, Action<T> processor, string tag = "forEach",
                                       CancellationToken cancellationToken = default)
    {
        return RunAsync(ForEachEnumerator(items, processor), tag, cancellationToken);
    }

    // ═══════════════════════════════════════════════════════════
    //  内部实现
    // ═══════════════════════════════════════════════════════════

    private void Enqueue(IEnumerator task,
                         Action onComplete,
                         Action<Exception> onError,
                         string tag,
                         CancellationToken cancellationToken)
    {
        _taskQueue.Enqueue(new ScheduledTask
        {
            Enumerator        = task,
            OnComplete        = onComplete,
            OnError           = onError,
            Tag               = tag,
            CancellationToken = cancellationToken
        });

        if (!_isRunning)
            StartCoroutine(RunLoop());
    }

    private IEnumerator RunLoop()
    {
        _isRunning = true;
        while (_taskQueue.Count > 0)
        {
            var task = _taskQueue.Dequeue();
            yield return StartCoroutine(SingleTaskCoroutine(
                task.Enumerator, task.OnComplete, task.OnError, task.Tag, task.CancellationToken));
        }
        _isRunning = false;
    }

    private IEnumerator SingleTaskCoroutine(IEnumerator task,
                                            Action onComplete,
                                            Action<Exception> onError,
                                            string tag,
                                            CancellationToken cancellationToken = default)
    {
        float deadline    = Time.realtimeSinceStartup + BudgetSeconds;
        float startTime   = Time.realtimeSinceStartup;
        float nextWarnAt  = warnAfterSeconds > 0f ? startTime + warnAfterSeconds : float.MaxValue;
        bool  hasNext     = true;

        while (hasNext)
        {
            // ── 取消检测 ──────────────────────────────────────────
            if (cancellationToken.IsCancellationRequested)
            {
                Debug.LogWarning($"[FrameScheduler] Task '{tag}' was cancelled.");
                onError?.Invoke(new OperationCanceledException(cancellationToken));
                yield break;
            }

            try
            {
                hasNext = task.MoveNext();
            }
            catch (Exception ex)
            {
                Debug.LogError($"[FrameScheduler] Task '{tag}' threw: {ex}");
                onError?.Invoke(ex);
                yield break;
            }

            if (!hasNext) break;

            // ── 长时间执行警告 ────────────────────────────────────
#if UNITY_EDITOR || DEVELOPMENT_BUILD
            float now = Time.realtimeSinceStartup;
            if (warnAfterSeconds > 0f && now >= nextWarnAt)
            {
                float totalElapsed = now - startTime;
                Debug.LogWarning(
                    $"[FrameScheduler] Task '{tag}' has been running for {totalElapsed:F1}s. " +
                    $"Possible infinite loop or heavy workload!");
                nextWarnAt = now + warnAfterSeconds; // 每隔 warnAfterSeconds 再警告一次
            }
#endif

            // ── 协程显式 yield return null 或超预算则切帧 ─────────
            bool yieldedNull = task.Current == null;
            if (yieldedNull || Time.realtimeSinceStartup >= deadline)
            {
                yield return null;
                deadline = Time.realtimeSinceStartup + BudgetSeconds;
            }
        }

        onComplete?.Invoke();
    }

    private static IEnumerator BatchEnumerator(IList<Action> actions)
    {
        foreach (var action in actions)
        {
            action?.Invoke();
            yield return null;
        }
    }

    private static IEnumerator ForEachEnumerator<T>(IList<T> items, Action<T> processor)
    {
        foreach (var item in items)
        {
            processor?.Invoke(item);
            yield return null;
        }
    }
}
