using Grpc.Net.Client;
using MapReduce.Shared;
using Microsoft.Extensions.Logging;

namespace ClientApp;

/// <summary>
/// Клиент для взаимодействия с Master Server через gRPC.
/// Логирует все сообщения в консоль и в файл.
/// </summary>
public class MasterClientService : IDisposable
{
    private readonly string   _clientId;
    private readonly ILogger  _logger;
    private readonly StreamWriter? _logWriter;
    private readonly MasterService.MasterServiceClient _grpc;

    public MasterClientService(
        string clientId, string masterAddress,
        string? logFilePath, ILogger logger)
    {
        _clientId = clientId;
        _logger   = logger;

        AppContext.SetSwitch(
            "System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);

        var channel = GrpcChannel.ForAddress(masterAddress);
        _grpc       = new MasterService.MasterServiceClient(channel);

        if (logFilePath != null)
        {
            _logWriter = new StreamWriter(logFilePath, append: true) { AutoFlush = true };
            Log($"=== Сессия начата: {DateTime.Now:yyyy-MM-dd HH:mm:ss} ===");
            Log($"ClientId={clientId}, Master={masterAddress}");
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Отправка задания
    // ─────────────────────────────────────────────────────────────────────
    public async Task<string> SubmitJobAsync(string text, int numChunks)
    {
        Log($"[→ Master] SubmitJob: длина текста={text.Length} символов, чанков={numChunks}");

        var response = await _grpc.SubmitJobAsync(new JobRequest
        {
            ClientId    = _clientId,
            TextContent = text,
            NumChunks   = numChunks
        });

        Log($"[← Master] SubmitJob ответ: Accepted={response.Accepted}, JobId={response.JobId}, Message={response.Message}");

        if (!response.Accepted)
            throw new Exception("Задание не принято: " + response.Message);

        return response.JobId;
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Ожидание результата (polling)
    // ─────────────────────────────────────────────────────────────────────
    public async Task<JobResultResponse> WaitForResultAsync(
        string jobId,
        int pollIntervalMs = 2000,
        int timeoutSeconds = 300)
    {
        Log($"[→ Master] Ожидание результата задания {jobId}...");
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);

        while (DateTime.UtcNow < deadline)
        {
            var result = await _grpc.GetJobResultAsync(new JobResultRequest { JobId = jobId });
            Log($"[← Master] GetJobResult: JobId={result.JobId}, Status={result.Status}, Completed={result.Completed}");

            if (result.Completed)
            {
                Log($"[← Master] Задание {jobId} завершено. Уникальных слов: {result.WordCounts.Count}");
                return result;
            }

            await Task.Delay(pollIntervalMs);
        }

        throw new TimeoutException(
            $"Задание {jobId} не завершилось за {timeoutSeconds} секунд.");
    }

    // ─────────────────────────────────────────────────────────────────────
    //  Логирование (консоль + файл)
    // ─────────────────────────────────────────────────────────────────────
    private void Log(string message)
    {
        var line = $"[{DateTime.Now:HH:mm:ss.fff}] {message}";
        _logger.LogInformation("{Msg}", message);
        _logWriter?.WriteLine(line);
    }

    public void Dispose()
    {
        _logWriter?.WriteLine($"=== Сессия завершена: {DateTime.Now:yyyy-MM-dd HH:mm:ss} ===");
        _logWriter?.Dispose();
    }
}
