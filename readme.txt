==================================================
  ЛАБОРАТОРНАЯ РАБОТА №2 — MAP-REDUCE
  Подсчёт слов в тексте (распределённые вычисления)
==================================================

ОПИСАНИЕ
--------
Реализована распределённая система Map-Reduce для подсчёта слов в тексте.
Использует протокол gRPC (HTTP/2) для межпроцессного взаимодействия.

АРХИТЕКТУРА
-----------
Система состоит из трёх компонент:

1. MasterServer — менеджер вычислений
   - Регистрирует Worker-узлы двух типов: Map и Reduce
   - Принимает задания от Client (текст + количество чанков)
   - Разбивает текст на N частей и раздаёт Map-workers
   - Собирает промежуточные результаты и формирует Reduce-задачи
   - Собирает финальные результаты и отдаёт Client

2. Worker — вычислительный узел
   - Регистрируется на Master при запуске
   - Циклически запрашивает задачи (polling каждую секунду)
   - Map-worker: считает слова в чанке → возвращает {слово: кол-во}
   - Reduce-worker: суммирует частичные счётчики → возвращает {слово: итого}
   - Сообщает Master своё состояние (Idle / Busy)

3. Client — клиентское приложение
   - Читает текстовый файл
   - Отправляет текст на Master Server
   - Ожидает завершения задания (polling)
   - Выводит топ слов на экран
   - Логирует все запросы/ответы в файл

АЛГОРИТМ MAP-REDUCE
-------------------
Шаг Map:
  - Master разбивает текст на N строк-чанков (N = numChunks)
  - Каждый чанк отправляется Map-worker'у
  - Worker считает слова регулярным выражением (\b\w+\b)
  - Возвращает словарь {слово → кол-во_в_чанке}

Шаг Reduce:
  - Master объединяет все Map-результаты в формат {слово → [c1, c2, ...]}
  - Отправляет Reduce-worker'у
  - Worker суммирует списки → финальный {слово → итого}
  - Результат возвращается Client'у

БЫСТРЫЙ СТАРТ
-------------
1. Создать solution и собрать:
   setup.bat

2. Запустить демонстрацию (откроет 5 окон):
   run_demo.bat

ИЛИ ВРУЧНУЮ:
  Окно 1 — Master Server:
    dotnet run --project src\MasterServer -- 5000

  Окно 2 — Map Worker:
    dotnet run --project src\Worker -- Map http://localhost:5000 worker-map-1

  Окно 3 — Map Worker:
    dotnet run --project src\Worker -- Map http://localhost:5000 worker-map-2

  Окно 4 — Reduce Worker:
    dotnet run --project src\Worker -- Reduce http://localhost:5000 worker-reduce-1

  Окно 5 — Client:
    dotnet run --project src\Client -- sample_text.txt http://localhost:5000 4 client.log

АРГУМЕНТЫ КОМАНДНОЙ СТРОКИ
--------------------------
MasterServer:
  MasterServer [port]
    port    — TCP-порт (по умолчанию 5000)

Worker:
  Worker <Map|Reduce> <masterAddress> [workerId]
    Map|Reduce      — тип worker'а
    masterAddress   — адрес Master Server (http://host:port)
    workerId        — идентификатор (необязательно, генерируется автоматически)

Client:
  Client <textFile> <masterAddress> [numChunks] [logFile]
    textFile        — путь к текстовому файлу для обработки
    masterAddress   — адрес Master Server
    numChunks       — на сколько частей разбить текст (по умолчанию 4)
    logFile         — файл для записи лога (по умолчанию client.log)

Если аргументы не указаны — программы переходят в интерактивный режим
и запрашивают параметры через консоль.

СТРУКТУРА ПРОЕКТА
-----------------
src/
  Shared/           — общий proto-файл и сгенерированные gRPC-клиент/сервер
  MasterServer/     — ASP.NET Core gRPC-сервер
    Core/
      JobManager.cs     — логика распределения задач
      WorkerRegistry.cs — реестр worker-узлов
    Services/
      MasterGrpcService.cs — gRPC-обработчики
  Worker/           — консольный процесс-worker
    MapReduceWorker.cs    — polling-цикл и логика Map/Reduce
  Client/           — консольный клиент
    MasterClientService.cs — gRPC-клиент с логированием
bin/
  (zip-архив с исполняемыми файлами)

ТРЕБОВАНИЯ
----------
- .NET 8.0 SDK
- Интернет-соединение для NuGet (при первой сборке)

ЛОГИРОВАНИЕ
-----------
- Все три приложения выводят подробный лог в консоль
- Client дополнительно пишет лог в файл (client.log по умолчанию)
- В лог-файле записываются все gRPC-запросы и ответы с временными метками

ТЕХНОЛОГИИ
----------
- gRPC / Protocol Buffers — сетевое взаимодействие
- ASP.NET Core Kestrel    — HTTP/2 сервер
- System.Text.Json        — сериализация промежуточных данных
- Microsoft.Extensions.Logging — структурированное логирование
- Multithreading          — конкурентный доступ через lock
- Reflection (в proto-кодогенерации Grpc.Tools)
==================================================
