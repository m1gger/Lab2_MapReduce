using Microsoft.Extensions.Logging;
using WorkerApp;

// ─────────────────────────────────────────────────────────────────
//  Использование:
//    Worker <Map|Reduce> <masterAddress> [workerId]
//
//  Примеры:
//    Worker Map    http://localhost:5000
//    Worker Reduce http://localhost:5000 reduce-1
// ─────────────────────────────────────────────────────────────────
Console.WriteLine("╔══════════════════════════════════════╗");
Console.WriteLine("║     MAP-REDUCE  WORKER NODE          ║");
Console.WriteLine("╚══════════════════════════════════════╝");

string workerType, masterAddress, workerId;

if (args.Length >= 2)
{
    workerType    = args[0];
    masterAddress = args[1];
    workerId      = args.Length >= 3
        ? args[2]
        : $"{workerType.ToLower()}-{Guid.NewGuid().ToString("N")[..6]}";
}
else
{
    Console.Write("Тип worker'а (Map/Reduce): ");
    workerType = Console.ReadLine()?.Trim() ?? "Map";

    Console.Write("Адрес Master (по умолчанию http://localhost:5000): ");
    var addr  = Console.ReadLine()?.Trim();
    masterAddress = string.IsNullOrEmpty(addr) ? "http://localhost:5000" : addr;

    Console.Write($"ID worker'а (по умолчанию авто): ");
    var id = Console.ReadLine()?.Trim();
    workerId = string.IsNullOrEmpty(id)
        ? $"{workerType.ToLower()}-{Guid.NewGuid().ToString("N")[..6]}"
        : id;
}

if (workerType is not ("Map" or "Reduce"))
{
    Console.Error.WriteLine($"Неизвестный тип worker'а: '{workerType}'. Допустимо: Map, Reduce");
    return;
}

Console.WriteLine($"Worker ID   : {workerId}");
Console.WriteLine($"Тип         : {workerType}");
Console.WriteLine($"Master      : {masterAddress}");
Console.WriteLine("Нажмите Ctrl+C для остановки.");
Console.WriteLine();

using var loggerFactory = LoggerFactory.Create(b =>
    b.AddConsole().SetMinimumLevel(LogLevel.Information));
var logger = loggerFactory.CreateLogger<MapReduceWorker>();

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    Console.WriteLine("\n[Worker] Получен сигнал остановки...");
    cts.Cancel();
};

var worker = new MapReduceWorker(workerId, workerType, masterAddress, logger);
await worker.RunAsync(cts.Token);

Console.WriteLine("[Worker] Завершён.");
