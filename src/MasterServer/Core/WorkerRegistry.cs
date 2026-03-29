using Microsoft.Extensions.Logging;

namespace MasterServer.Core;

public class WorkerInfo
{
    public string   WorkerId     { get; set; } = "";
    public string   WorkerType   { get; set; } = "";   // "Map" или "Reduce"
    public string   Host         { get; set; } = "";
    public int      Port         { get; set; }
    public string   Status       { get; set; } = "Idle";
    public DateTime RegisteredAt { get; set; } = DateTime.UtcNow;
    public DateTime LastSeen     { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Реестр зарегистрированных Worker-узлов. Потокобезопасен.
/// </summary>
public class WorkerRegistry
{
    private readonly Dictionary<string, WorkerInfo> _workers = new();
    private readonly object                         _lock    = new();
    private readonly ILogger<WorkerRegistry>        _logger;

    public WorkerRegistry(ILogger<WorkerRegistry> logger) => _logger = logger;

    public void Register(string workerId, string workerType, string host, int port)
    {
        lock (_lock)
        {
            _workers[workerId] = new WorkerInfo
            {
                WorkerId   = workerId,
                WorkerType = workerType,
                Host       = host,
                Port       = port
            };
            _logger.LogInformation(
                "[WorkerRegistry] Worker зарегистрирован: {WorkerId} ({Type}) @ {Host}:{Port}",
                workerId, workerType, host, port);
        }
    }

    public void UpdateStatus(string workerId, string status)
    {
        lock (_lock)
        {
            if (_workers.TryGetValue(workerId, out var worker))
            {
                worker.Status   = status;
                worker.LastSeen = DateTime.UtcNow;
            }
        }
    }

    public List<WorkerInfo> GetAll(string? type = null)
    {
        lock (_lock)
        {
            return _workers.Values
                .Where(w => type == null || w.WorkerType == type)
                .ToList();
        }
    }

    public int CountByType(string type)
    {
        lock (_lock)
        {
            return _workers.Values.Count(w => w.WorkerType == type);
        }
    }
}
