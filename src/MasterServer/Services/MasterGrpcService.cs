using Grpc.Core;
using MapReduce.Shared;
using MasterServer.Core;
using System.Text.Json;

namespace MasterServer.Services;

/// <summary>
/// gRPC-сервис Master Server.
/// Обрабатывает запросы от Client и Worker.
/// </summary>
public class MasterGrpcService : MapReduce.Shared.MasterService.MasterServiceBase
{
    private readonly JobManager      _jobManager;
    private readonly WorkerRegistry  _workerRegistry;
    private readonly ILogger<MasterGrpcService> _logger;

    public MasterGrpcService(
        JobManager jobManager,
        WorkerRegistry workerRegistry,
        ILogger<MasterGrpcService> logger)
    {
        _jobManager     = jobManager;
        _workerRegistry = workerRegistry;
        _logger         = logger;
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Регистрация Worker
    // ─────────────────────────────────────────────────────────────────────
    public override Task<WorkerRegistrationResponse> RegisterWorker(
        WorkerRegistrationRequest request, ServerCallContext context)
    {
        _logger.LogInformation(
            "[Master] Регистрация Worker: id={Id}, тип={Type}, адрес={Host}:{Port}",
            request.WorkerId, request.WorkerType, request.Host, request.Port);

        _workerRegistry.Register(request.WorkerId, request.WorkerType,
                                 request.Host, request.Port);

        return Task.FromResult(new WorkerRegistrationResponse
        {
            Success = true,
            Message = $"Worker '{request.WorkerId}' ({request.WorkerType}) успешно зарегистрирован"
        });
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Приём задания от Client
    // ─────────────────────────────────────────────────────────────────────
    public override Task<JobSubmitResponse> SubmitJob(
        JobRequest request, ServerCallContext context)
    {
        _logger.LogInformation(
            "[Master] Задание от клиента '{ClientId}': {Len} символов, {N} чанков",
            request.ClientId, request.TextContent.Length, request.NumChunks);

        int numChunks = request.NumChunks > 0 ? request.NumChunks : 4;
        var jobId     = _jobManager.SubmitJob(request.ClientId, request.TextContent, numChunks);

        return Task.FromResult(new JobSubmitResponse
        {
            JobId    = jobId,
            Accepted = true,
            Message  = $"Задание принято. ID={jobId}"
        });
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Запрос результата от Client
    // ─────────────────────────────────────────────────────────────────────
    public override Task<JobResultResponse> GetJobResult(
        JobResultRequest request, ServerCallContext context)
    {
        var (status, result) = _jobManager.GetJobStatus(request.JobId);

        var response = new JobResultResponse
        {
            JobId     = request.JobId,
            Completed = status == JobStatus.Completed,
            Status    = status.ToString()
        };

        if (result != null)
        {
            foreach (var (word, count) in result.OrderByDescending(x => x.Value))
                response.WordCounts.Add(new WordCount { Word = word, Count = count });
        }

        return Task.FromResult(response);
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Выдача задачи Worker (polling)
    // ─────────────────────────────────────────────────────────────────────
    public override Task<TaskAssignment> PollTask(
        PollTaskRequest request, ServerCallContext context)
    {
        _workerRegistry.UpdateStatus(request.WorkerId, "Polling");

        var (taskId, jobId, taskType, data) =
            _jobManager.GetNextTask(request.WorkerId, request.WorkerType);

        if (taskId == null)
            return Task.FromResult(new TaskAssignment { HasTask = false });

        _logger.LogInformation(
            "[Master] Выдача {Type}-задачи {TaskId} worker'у {WorkerId}",
            taskType, taskId, request.WorkerId);

        return Task.FromResult(new TaskAssignment
        {
            HasTask  = true,
            TaskId   = taskId,
            JobId    = jobId,
            TaskType = taskType,
            Data     = data
        });
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Приём результата от Worker
    // ─────────────────────────────────────────────────────────────────────
    public override Task<TaskResultResponse> SubmitTaskResult(
        TaskResultRequest request, ServerCallContext context)
    {
        _logger.LogInformation(
            "[Master] Результат {Type}-задачи {TaskId} от worker '{WorkerId}'",
            request.TaskType, request.TaskId, request.WorkerId);

        try
        {
            var result = JsonSerializer.Deserialize<Dictionary<string, int>>(request.ResultJson)
                         ?? new Dictionary<string, int>();

            if (request.TaskType == "Map")
                _jobManager.SubmitMapResult(request.TaskId, result);
            else if (request.TaskType == "Reduce")
                _jobManager.SubmitReduceResult(request.TaskId, result);

            _workerRegistry.UpdateStatus(request.WorkerId, "Idle");

            return Task.FromResult(new TaskResultResponse
                { Success = true, Message = "Результат принят" });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "[Master] Ошибка обработки результата задачи {TaskId}", request.TaskId);
            return Task.FromResult(new TaskResultResponse
                { Success = false, Message = ex.Message });
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Обновление статуса Worker
    // ─────────────────────────────────────────────────────────────────────
    public override Task<StatusUpdateResponse> UpdateStatus(
        WorkerStatusUpdate request, ServerCallContext context)
    {
        _workerRegistry.UpdateStatus(request.WorkerId, request.Status);
        _logger.LogDebug("[Master] Worker {WorkerId} → статус: {Status}",
            request.WorkerId, request.Status);
        return Task.FromResult(new StatusUpdateResponse { Acknowledged = true });
    }
}
