using System.Text.Json;
using System.Text.RegularExpressions;
using Grpc.Net.Client;
using MapReduce.Shared;
using Microsoft.Extensions.Logging;

namespace WorkerApp;

/// <summary>
/// Worker-узел: регистрируется на Master, получает задачи через polling,
/// выполняет Map или Reduce, возвращает результат.
/// </summary>
public class MapReduceWorker
{
    private readonly string   _workerId;
    private readonly string   _workerType;    // "Map" или "Reduce"
    private readonly string   _masterAddress;
    private readonly ILogger  _logger;
    private readonly MasterService.MasterServiceClient _client;

    public MapReduceWorker(
        string workerId, string workerType,
        string masterAddress, ILogger logger)
    {
        _workerId      = workerId;
        _workerType    = workerType;
        _masterAddress = masterAddress;
        _logger        = logger;

        // HTTP/2 без TLS (для разработки/лабораторной)
        AppContext.SetSwitch(
            "System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);

        var channel = GrpcChannel.ForAddress(masterAddress);
        _client     = new MasterService.MasterServiceClient(channel);
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Главный цикл
    // ─────────────────────────────────────────────────────────────────────
    public async Task RunAsync(CancellationToken ct)
    {
        await RegisterAsync(ct);

        _logger.LogInformation(
            "[Worker {Id}] Запуск цикла опроса задач (тип: {Type})", _workerId, _workerType);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                var assignment = await _client.PollTaskAsync(
                    new PollTaskRequest
                    {
                        WorkerId   = _workerId,
                        WorkerType = _workerType
                    },
                    cancellationToken: ct);

                if (assignment.HasTask)
                {
                    _logger.LogInformation(
                        "[Worker {Id}] Получена {Type}-задача {TaskId} (задание {JobId})",
                        _workerId, assignment.TaskType, assignment.TaskId, assignment.JobId);

                    await ReportStatusAsync("Busy", ct);
                    await ProcessTaskAsync(assignment, ct);
                    await ReportStatusAsync("Idle", ct);
                }
                else
                {
                    // Нет задач — ждём 1 секунду
                    await Task.Delay(1000, ct);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[Worker {Id}] Ошибка в цикле опроса", _workerId);
                await Task.Delay(2000, ct);
            }
        }

        _logger.LogInformation("[Worker {Id}] Остановлен.", _workerId);
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Регистрация на Master
    // ─────────────────────────────────────────────────────────────────────
    private async Task RegisterAsync(CancellationToken ct)
    {
        _logger.LogInformation(
            "[Worker {Id}] Регистрация на Master ({Master})", _workerId, _masterAddress);

        // Повторяем до успеха (Master может ещё не запуститься)
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var resp = await _client.RegisterWorkerAsync(
                    new WorkerRegistrationRequest
                    {
                        WorkerId   = _workerId,
                        WorkerType = _workerType,
                        Host       = "localhost",
                        Port       = 0
                    },
                    cancellationToken: ct);

                _logger.LogInformation(
                    "[Worker {Id}] Регистрация: {Message}", _workerId, resp.Message);
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    "[Worker {Id}] Не удалось зарегистрироваться: {Err}. Повтор через 3 сек.",
                    _workerId, ex.Message);
                await Task.Delay(3000, ct);
            }
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Обработка задачи
    // ─────────────────────────────────────────────────────────────────────
    private async Task ProcessTaskAsync(TaskAssignment assignment, CancellationToken ct)
    {
        Dictionary<string, int> result;

        if (assignment.TaskType == "Map")
        {
            result = ExecuteMap(assignment.Data);
            _logger.LogInformation(
                "[Worker {Id}] Map завершён: {N} уникальных слов в чанке", _workerId, result.Count);
        }
        else if (assignment.TaskType == "Reduce")
        {
            var intermediate =
                JsonSerializer.Deserialize<Dictionary<string, List<int>>>(assignment.Data)
                ?? new Dictionary<string, List<int>>();
            result = ExecuteReduce(intermediate);
            _logger.LogInformation(
                "[Worker {Id}] Reduce завершён: {N} финальных счётчиков", _workerId, result.Count);
        }
        else
        {
            _logger.LogWarning("[Worker {Id}] Неизвестный тип задачи: {T}", _workerId, assignment.TaskType);
            return;
        }

        // Отправляем результат Master
        var submitResp = await _client.SubmitTaskResultAsync(
            new TaskResultRequest
            {
                TaskId     = assignment.TaskId,
                WorkerId   = _workerId,
                JobId      = assignment.JobId,
                TaskType   = assignment.TaskType,
                ResultJson = JsonSerializer.Serialize(result)
            },
            cancellationToken: ct);

        _logger.LogInformation(
            "[Worker {Id}] Результат отправлен: {Msg}", _workerId, submitResp.Message);
    }

    private async Task ReportStatusAsync(string status, CancellationToken ct)
    {
        try
        {
            await _client.UpdateStatusAsync(
                new WorkerStatusUpdate { WorkerId = _workerId, Status = status },
                cancellationToken: ct);
        }
        catch { /* игнорируем ошибки статуса */ }
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Map: подсчёт слов в чанке текста
    // ─────────────────────────────────────────────────────────────────────
    private static Dictionary<string, int> ExecuteMap(string text)
    {
        var counts = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        var words  = Regex.Split(text.ToLowerInvariant(), @"[^a-zа-яёa-z0-9]+")
                          .Where(w => w.Length > 0);
        foreach (var word in words)
            counts[word] = counts.GetValueOrDefault(word) + 1;
        return counts;
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Reduce: суммирование частичных счётчиков
    // ─────────────────────────────────────────────────────────────────────
    private static Dictionary<string, int> ExecuteReduce(
        Dictionary<string, List<int>> intermediate)
    {
        return intermediate.ToDictionary(
            kvp => kvp.Key,
            kvp => kvp.Value.Sum(),
            StringComparer.OrdinalIgnoreCase);
    }
}
