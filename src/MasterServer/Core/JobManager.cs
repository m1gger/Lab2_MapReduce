using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace MasterServer.Core;

// ──────────────────────────────────────────────
//  Перечисления статусов
// ──────────────────────────────────────────────
public enum JobStatus    { Pending, Mapping, Reducing, Completed, Failed }
public enum TaskStatus   { Pending, InProgress, Completed }

// ──────────────────────────────────────────────
//  Модели задач
// ──────────────────────────────────────────────
public class MapTask
{
    public string TaskId    { get; set; } = Guid.NewGuid().ToString("N")[..8];
    public string JobId     { get; set; } = "";
    public string TextChunk { get; set; } = "";
    public TaskStatus Status     { get; set; } = TaskStatus.Pending;
    public string? AssignedTo    { get; set; }
    public Dictionary<string, int>? Result { get; set; }
}

public class ReduceTask
{
    public string TaskId   { get; set; } = Guid.NewGuid().ToString("N")[..8];
    public string JobId    { get; set; } = "";
    /// <summary>Промежуточные данные: слово → список частичных счётчиков</summary>
    public Dictionary<string, List<int>> IntermediateData { get; set; } = new();
    public TaskStatus Status  { get; set; } = TaskStatus.Pending;
    public string? AssignedTo { get; set; }
    public Dictionary<string, int>? Result { get; set; }
}

public class Job
{
    public string    JobId     { get; set; } = "";
    public string    ClientId  { get; set; } = "";
    public JobStatus Status    { get; set; } = JobStatus.Pending;
    public List<MapTask>    MapTasks    { get; set; } = new();
    public List<ReduceTask> ReduceTasks { get; set; } = new();
    public Dictionary<string, int> FinalResult { get; set; } = new();
    public DateTime CreatedAt  { get; set; } = DateTime.UtcNow;
    public DateTime? CompletedAt { get; set; }
}

// ──────────────────────────────────────────────
//  Менеджер заданий
// ──────────────────────────────────────────────
public class JobManager
{
    private readonly Dictionary<string, Job>    _jobs             = new();
    private readonly Queue<string>              _pendingMapTasks    = new();
    private readonly Queue<string>              _pendingReduceTasks = new();
    private readonly Dictionary<string, string> _taskJobMap        = new();   // taskId → jobId
    private readonly object                     _lock              = new();
    private readonly ILogger<JobManager>        _logger;

    public JobManager(ILogger<JobManager> logger) => _logger = logger;

    // ── Отправка задания от клиента ──────────────────────────────────────
    public string SubmitJob(string clientId, string textContent, int numChunks)
    {
        lock (_lock)
        {
            var jobId = Guid.NewGuid().ToString("N")[..8];
            var job   = new Job { JobId = jobId, ClientId = clientId, Status = JobStatus.Mapping };

            var chunks = SplitText(textContent, Math.Max(1, numChunks));
            foreach (var chunk in chunks)
            {
                var task = new MapTask { JobId = jobId, TextChunk = chunk };
                job.MapTasks.Add(task);
                _taskJobMap[task.TaskId] = jobId;
                _pendingMapTasks.Enqueue(task.TaskId);
            }

            _jobs[jobId] = job;
            _logger.LogInformation("[JobManager] Задание {JobId} принято: {N} map-задач, клиент={ClientId}",
                jobId, chunks.Count, clientId);
            return jobId;
        }
    }

    // ── Выдача задачи Worker'у ────────────────────────────────────────────
    public (string? taskId, string? jobId, string? taskType, string? data)
        GetNextTask(string workerId, string workerType)
    {
        lock (_lock)
        {
            if (workerType == "Map" && _pendingMapTasks.Count > 0)
            {
                var taskId = _pendingMapTasks.Dequeue();
                if (_taskJobMap.TryGetValue(taskId, out var jId) && _jobs.TryGetValue(jId, out var job))
                {
                    var task = job.MapTasks.FirstOrDefault(t => t.TaskId == taskId);
                    if (task != null)
                    {
                        task.Status     = TaskStatus.InProgress;
                        task.AssignedTo = workerId;
                        _logger.LogInformation(
                            "[JobManager] Map-задача {TaskId} задания {JobId} → worker {WorkerId}",
                            taskId, jId, workerId);
                        return (taskId, jId, "Map", task.TextChunk);
                    }
                }
            }
            else if (workerType == "Reduce" && _pendingReduceTasks.Count > 0)
            {
                var taskId = _pendingReduceTasks.Dequeue();
                if (_taskJobMap.TryGetValue(taskId, out var jId) && _jobs.TryGetValue(jId, out var job))
                {
                    var task = job.ReduceTasks.FirstOrDefault(t => t.TaskId == taskId);
                    if (task != null)
                    {
                        task.Status     = TaskStatus.InProgress;
                        task.AssignedTo = workerId;
                        var data = JsonSerializer.Serialize(task.IntermediateData);
                        _logger.LogInformation(
                            "[JobManager] Reduce-задача {TaskId} задания {JobId} → worker {WorkerId}",
                            taskId, jId, workerId);
                        return (taskId, jId, "Reduce", data);
                    }
                }
            }
            return (null, null, null, null);
        }
    }

    // ── Приём результата Map ──────────────────────────────────────────────
    public void SubmitMapResult(string taskId, Dictionary<string, int> result)
    {
        lock (_lock)
        {
            if (!_taskJobMap.TryGetValue(taskId, out var jobId) ||
                !_jobs.TryGetValue(jobId, out var job)) return;

            var task = job.MapTasks.FirstOrDefault(t => t.TaskId == taskId);
            if (task == null) return;

            task.Result = result;
            task.Status = TaskStatus.Completed;
            _logger.LogInformation(
                "[JobManager] Map-задача {TaskId} завершена: {N} уникальных слов",
                taskId, result.Count);

            if (job.MapTasks.All(t => t.Status == TaskStatus.Completed))
            {
                _logger.LogInformation(
                    "[JobManager] Все Map-задачи задания {JobId} завершены → переход к Reduce", jobId);
                PrepareReduceTasks(job);
            }
        }
    }

    // ── Подготовка Reduce-задач ───────────────────────────────────────────
    private void PrepareReduceTasks(Job job)
    {
        // Объединяем все частичные результаты: слово → [count1, count2, ...]
        var intermediate = new Dictionary<string, List<int>>(StringComparer.OrdinalIgnoreCase);
        foreach (var mapTask in job.MapTasks)
        {
            if (mapTask.Result == null) continue;
            foreach (var (word, count) in mapTask.Result)
            {
                if (!intermediate.ContainsKey(word))
                    intermediate[word] = new List<int>();
                intermediate[word].Add(count);
            }
        }

        if (intermediate.Count == 0)
        {
            job.Status      = JobStatus.Completed;
            job.CompletedAt = DateTime.UtcNow;
            return;
        }

        // Одна Reduce-задача с промежуточными данными
        var reduceTask = new ReduceTask { JobId = job.JobId, IntermediateData = intermediate };
        job.ReduceTasks.Add(reduceTask);
        _taskJobMap[reduceTask.TaskId] = job.JobId;
        _pendingReduceTasks.Enqueue(reduceTask.TaskId);
        job.Status = JobStatus.Reducing;
        _logger.LogInformation(
            "[JobManager] Создана Reduce-задача {TaskId} для задания {JobId} ({N} уникальных слов)",
            reduceTask.TaskId, job.JobId, intermediate.Count);
    }

    // ── Приём результата Reduce ───────────────────────────────────────────
    public void SubmitReduceResult(string taskId, Dictionary<string, int> result)
    {
        lock (_lock)
        {
            if (!_taskJobMap.TryGetValue(taskId, out var jobId) ||
                !_jobs.TryGetValue(jobId, out var job)) return;

            var task = job.ReduceTasks.FirstOrDefault(t => t.TaskId == taskId);
            if (task == null) return;

            task.Result = result;
            task.Status = TaskStatus.Completed;
            _logger.LogInformation(
                "[JobManager] Reduce-задача {TaskId} завершена: {N} слов", taskId, result.Count);

            if (job.ReduceTasks.All(t => t.Status == TaskStatus.Completed))
            {
                foreach (var rt in job.ReduceTasks)
                {
                    if (rt.Result == null) continue;
                    foreach (var (word, count) in rt.Result)
                        job.FinalResult[word] = job.FinalResult.GetValueOrDefault(word) + count;
                }
                job.Status      = JobStatus.Completed;
                job.CompletedAt = DateTime.UtcNow;
                _logger.LogInformation(
                    "[JobManager] Задание {JobId} ЗАВЕРШЕНО. Итого уникальных слов: {N}",
                    jobId, job.FinalResult.Count);
            }
        }
    }

    // ── Получение статуса/результата задания ─────────────────────────────
    public (JobStatus status, Dictionary<string, int>? result) GetJobStatus(string jobId)
    {
        lock (_lock)
        {
            if (_jobs.TryGetValue(jobId, out var job))
                return (job.Status, job.Status == JobStatus.Completed ? job.FinalResult : null);
            return (JobStatus.Failed, null);
        }
    }

    // ── Разбивка текста на чанки ──────────────────────────────────────────
    private static List<string> SplitText(string text, int numChunks)
    {
        var lines     = text.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        if (lines.Length == 0) return new List<string> { text };

        var chunkSize = Math.Max(1, (int)Math.Ceiling((double)lines.Length / numChunks));
        var chunks    = new List<string>();

        for (int i = 0; i < lines.Length; i += chunkSize)
            chunks.Add(string.Join('\n', lines.Skip(i).Take(chunkSize)));

        return chunks;
    }
}
