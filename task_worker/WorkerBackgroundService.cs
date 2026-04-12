using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration;
using System;
using System.Collections.Generic;

namespace task_worker
{
    /// <summary>
    /// Фоновая служба-воркер, реализованная поверх Redis Streams (consumer group).
    /// Читает записи из stream'а, dispatch'ит их на worker'ы, ACK'ит и записывает результаты
    /// в исходящий stream или в dead-letter при ошибках. Также обновляет per-task статус.
    /// </summary>
    public sealed class WorkerBackgroundService : BackgroundService
    {
        private readonly ILogger<WorkerBackgroundService> _logger;
        private readonly IConnectionMultiplexer _redis;
        private readonly TaskDispatcher _dispatcher;
        private readonly string _streamKey;
        private readonly string _groupName;
        private readonly string _consumerName;
        private readonly string _outgoingStreamKey;
        private readonly string _deadLetterStreamKey;
        private readonly int _readBlockMs;
        private readonly int _readCount;
        private readonly TimeSpan _statusTtl; // TTL для ключа task:status
        private readonly TimeSpan _attemptsTtl; // TTL для ключа task:attempts

        /// <summary>
        /// Конструктор фоновой службы воркера. Считывает конфигурацию и настраивает параметры чтения streams.
        /// </summary>
        public WorkerBackgroundService(
            ILogger<WorkerBackgroundService> logger,
            IConnectionMultiplexer redis,
            TaskDispatcher dispatcher,
            IConfiguration config)
        {
            _logger = logger;
            _redis = redis;
            _dispatcher = dispatcher;

            // Ключи и параметры из конфигурации (appsettings или переменные окружения).
            _streamKey = config["Redis:StreamKey"] ?? "tasks:stream";
            _groupName = config["Redis:GroupName"] ?? "task_consumers";
            // consumerName должен быть уникальным для каждого экземпляра воркера; используем имя хоста + GUID.
            _consumerName = Environment.MachineName + ":" + Guid.NewGuid().ToString("N");

            _outgoingStreamKey = config["Redis:OutgoingStreamKey"] ?? "tasks:outgoing";
            _deadLetterStreamKey = config["Redis:DeadLetterStreamKey"] ?? "tasks:dead";

            _readBlockMs = int.TryParse(config["Redis:ReadBlockMs"], out var b) ? b : 5000; // блокировать XREADGROUP на 5s
            _readCount = int.TryParse(config["Redis:ReadCount"], out var c) ? c : 1; // читать по 1 записи за раз

            // TTL конфигурация: сколько хранить status/attempts после финального состояния (в днях).
            var statusDays = int.TryParse(config["Reclaim:StatusTtlDays"], out var sd) ? sd : 7;
            var attemptsDays = int.TryParse(config["Reclaim:AttemptsTtlDays"], out var ad) ? ad : 7;
            _statusTtl = TimeSpan.FromDays(statusDays);
            _attemptsTtl = TimeSpan.FromDays(attemptsDays);
        }

        /// <summary>
        /// Основной цикл фоновой службы: читает новые записи из stream через XREADGROUP, обрабатывает их через dispatcher,
        /// записывает результат в исходящий stream и ACK'ит оригинальную запись, либо перемещает в DLQ при ошибке.
        /// </summary>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var db = _redis.GetDatabase();

            _logger.LogInformation("WorkerBackgroundService (streams) started. Stream={Stream}, Group={Group}, Consumer={Consumer}", _streamKey, _groupName, _consumerName);

            // Попытка создать consumer group — если группа уже существует, игнорируем ошибку BUSYGROUP.
            try
            {
                await db.ExecuteAsync("XGROUP", "CREATE", _streamKey, _groupName, "$", "MKSTREAM");
                _logger.LogInformation("Created consumer group {Group} on stream {Stream}", _groupName, _streamKey);
            }
            catch (RedisServerException ex)
            {
                // BUSYGROUP ошибка означает, что группа уже существует — это нормально.
                if (ex.Message is null || !ex.Message.Contains("BUSYGROUP", StringComparison.OrdinalIgnoreCase))
                {
                    _logger.LogWarning(ex, "Unexpected error while creating consumer group");
                }
                else
                {
                    _logger.LogInformation("Consumer group {Group} already exists", _groupName);
                }
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // Храним результат XREADGROUP в RedisResult и потом парсим.
                    var result = await db.ExecuteAsync(
                        "XREADGROUP",
                        "GROUP", _groupName, _consumerName,
                        "BLOCK", _readBlockMs,
                        "COUNT", _readCount,
                        "STREAMS", _streamKey, ">");

                    if (result.IsNull)
                    {
                        // Ничего не прочитали — повторяем цикл.
                        continue;
                    }

                    // Формат результата: [ [ streamName, [ [id, [field, value, ...]], ... ] ] ]
                    var streams = (RedisResult[])result;

                    foreach (var stream in streams)
                    {
                        var streamArr = (RedisResult[])stream;
                        if (streamArr.Length < 2)
                            continue;

                        var entries = (RedisResult[])streamArr[1];

                        foreach (var entry in entries)
                        {
                            var entryArr = (RedisResult[])entry;
                            var entryId = (string)entryArr[0];
                            var keyVals = (RedisResult[])entryArr[1];

                            // Распаковываем поля в словарь
                            var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                            for (int i = 0; i < keyVals.Length; i += 2)
                            {
                                var k = (string)keyVals[i];
                                var v = (string)keyVals[i + 1];
                                dict[k] = v;
                            }

                            // Пытаемся собрать TaskEnvelope из полей.
                            TaskEnvelope? envelope = null;
                            try
                            {
                                // Ожидаем, что payload сохранён как JSON string в поле "payload".
                                var taskId = dict.ContainsKey("taskId") ? Guid.Parse(dict["taskId"]) : Guid.NewGuid();
                                var enqueuedAt = dict.ContainsKey("enqueuedAt") && DateTimeOffset.TryParse(dict["enqueuedAt"], out var dto) ? dto : DateTimeOffset.UtcNow;
                                var type = dict.ContainsKey("type") ? dict["type"] : null;
                                var priority = dict.ContainsKey("priority") && int.TryParse(dict["priority"], out var p) ? p : (int?)null;
                                var source = dict.ContainsKey("source") ? dict["source"] : null;

                                JsonElement payload = default;
                                if (dict.ContainsKey("payload"))
                                {
                                    using var doc = JsonDocument.Parse(dict["payload"]);
                                    payload = doc.RootElement.Clone();
                                }

                                envelope = new TaskEnvelope
                                {
                                    TaskId = taskId,
                                    EnqueuedAt = enqueuedAt,
                                    Type = type,
                                    Payload = payload,
                                    Priority = priority,
                                    Source = source
                                };
                            }
                            catch (Exception ex)
                            {
                                _logger.LogError(ex, "Failed to build envelope from stream entry {EntryId}", entryId);
                                // Перемещаем в DLQ и ACK'им оригинал, чтобы не застрявать в pending.
                                await SendToDeadLetterAsync(db, entryId, entryArr, ex.Message);
                                await AcknowledgeAsync(db, entryId);
                                continue;
                            }

                            if (envelope is null)
                            {
                                _logger.LogWarning("Envelope is null for entry {EntryId}", entryId);
                                await AcknowledgeAsync(db, entryId);
                                continue;
                            }

                            // Обновляем статус задачи в Redis: processing
                            var statusKey = $"task:status:{envelope.TaskId}";
                            await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "processing", startedAt = DateTimeOffset.UtcNow }));
                            // Устанавливаем TTL для статуса, чтобы ключ не жил вечно
                            await db.KeyExpireAsync(statusKey, _statusTtl);

                            // Вызываем dispatcher
                            WorkerResult resultObj;
                            try
                            {
                                resultObj = await _dispatcher.DispatchAsync(envelope, stoppingToken);
                            }
                            catch (Exception ex)
                            {
                                _logger.LogError(ex, "Dispatcher failed for taskId={TaskId}", envelope.TaskId);

                                // Синхронизированная логика retry: НЕ отправляем в DLQ и НЕ ACK'им здесь.
                                // Оставляем запись в pending — reclaimer позже выполнит XCLAIM/XAUTOCLAIM и применит политику retry.
                                // Увеличиваем счётчик попыток и обновляем status, чтобы было видно, что была попытка.
                                var attemptsKey = $"task:attempts:{envelope.TaskId}";
                                var attempts = (long)await db.StringIncrementAsync(attemptsKey);
                                await db.KeyExpireAsync(attemptsKey, _attemptsTtl);
                                await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "failed", error = ex.Message, attempts, processedAt = DateTimeOffset.UtcNow }));

                                // Не делаем AcknowledgeAsync — оставляем в pending для reclaimer'а.
                                continue;
                            }

                            // На успешную или неуспешную обработку формируем исходящее сообщение и ACK'им запись
                            var outgoing = new
                            {
                                envelope.TaskId,
                                envelope.EnqueuedAt,
                                envelope.Type,
                                envelope.Source,
                                envelope.Priority,
                                processedAt = DateTimeOffset.UtcNow,
                                success = resultObj.Success,
                                error = resultObj.ErrorMessage,
                                result = resultObj.OutgoingPayload
                            };

                            // Записываем результат в исходящий stream
                            try
                            {
                                var outgoingJson = JsonSerializer.Serialize(outgoing);
                                await db.ExecuteAsync("XADD", _outgoingStreamKey, "*", "taskId", envelope.TaskId.ToString(), "payload", outgoingJson);

                                // Обновляем per-task статус
                                await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = resultObj.Success ? "succeeded" : "failed", processedAt = DateTimeOffset.UtcNow, error = resultObj.ErrorMessage }));
                                // На финальном состоянии ставим TTL
                                await db.KeyExpireAsync(statusKey, _statusTtl);

                                // ACK оригинальной записи
                                await AcknowledgeAsync(db, entryId);

                                _logger.LogInformation("Task processed: taskId={TaskId}, success={Success}", envelope.TaskId, resultObj.Success);
                            }
                            catch (Exception ex)
                            {
                                _logger.LogError(ex, "Failed to write outgoing or ack for taskId={TaskId}", envelope.TaskId);
                                // В случае ошибки записи результата — отправляем в DLQ и ACK'им, чтобы не повторять бесконечно.
                                await SendToDeadLetterAsync(db, entryId, entryArr, ex.Message);
                                await AcknowledgeAsync(db, entryId);
                            }
                        }
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // Завершаем аккуратно.
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Unhandled error in Stream processing loop.");
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                }
            }

            _logger.LogInformation("WorkerBackgroundService stopping.");

            // Локальные helper-методы
            /// <summary>
            /// ACK'ит запись в stream как обработанную (XACK).
            /// </summary>
            /// <param name="d">Подключение к базе данных Redis.</param>
            /// <param name="id">ID записи для ACK.</param>
            async Task AcknowledgeAsync(IDatabase d, string id)
            {
                try
                {
                    await d.ExecuteAsync("XACK", _streamKey, _groupName, id);
                }
                catch (Exception e)
                {
                    _logger.LogError(e, "Failed to XACK id={Id}", id);
                }
            }

            /// <summary>
            /// Отправляет запись в dead-letter очередь (DLQ) в случае ошибки обработки.
            /// </summary>
            /// <param name="d">Подключение к базе данных Redis.</param>
            /// <param name="id">ID оригинальной записи.</param>
            /// <param name="entryArrLocal">Массив записей из stream (для извлечения полей).</param>
            /// <param name="error">Сообщение об ошибке.</param>
            async Task SendToDeadLetterAsync(IDatabase d, string id, RedisResult[] entryArrLocal, string error)
            {
                try
                {
                    // Сформируем простую запись в DLQ: originalId, rawFields, error, when
                    // rawFields соберем из entryArrLocal[1]
                    var kv = (RedisResult[])entryArrLocal[1];
                    var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                    for (int i = 0; i < kv.Length; i += 2)
                    {
                        var k = (string)kv[i];
                        var v = (string)kv[i + 1];
                        dict[k] = v;
                    }

                    var rawJson = JsonSerializer.Serialize(dict);
                    await d.ExecuteAsync("XADD", _deadLetterStreamKey, "*", "originalId", id, "raw", rawJson, "error", error, "failedAt", DateTimeOffset.UtcNow.ToString("o"));
                    // Ставим TTL для ключей статуса/attempts при ошибке, чтобы не хранить их вечно
                    try
                    {
                        var taskIdCandidate = dict.ContainsKey("taskId") ? dict["taskId"] : null;
                        if (!string.IsNullOrEmpty(taskIdCandidate))
                        {
                            var statusKeyLocal = $"task:status:{taskIdCandidate}";
                            await d.KeyExpireAsync(statusKeyLocal, _statusTtl);

                            var attemptsKeyLocal = $"task:attempts:{taskIdCandidate}";
                            await d.KeyExpireAsync(attemptsKeyLocal, _attemptsTtl);
                        }
                    }
                    catch (Exception)
                    {
                        // best-effort
                    }
                }
                catch (Exception e)
                {
                    _logger.LogError(e, "Failed to send entry {EntryId} to DLQ", id);
                }
            }
        }
    }
}