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
    /// Фоновая служба, которая периодически проверяет pending-записи в consumer group
    /// и claim-ит старые (idle &gt; MinIdleMs) на себя для повторной обработки.
    /// Универсальна — не зависит от типа задачи, использует TaskDispatcher для выполнения.
    /// </summary>
    public sealed class PendingReclaimer : BackgroundService
    {
        private readonly ILogger<PendingReclaimer> _logger;
        private readonly IConnectionMultiplexer _redis;
        private readonly TaskDispatcher _dispatcher;
        private readonly string _streamKey; // имя Redis Stream
        private readonly string _groupName; // имя consumer group
        private readonly string _consumerName; // имя consumer для claim'ов
        private readonly string _deadLetterStreamKey; // ключ DLQ
        private readonly string _outgoingStreamKey; // ключ исходящего stream
        private readonly int _intervalMs; // интервал между итерациями reclaimer'а
        private readonly long _minIdleMs; // минимальное время простоя, после которого запись считается зависшей
        private readonly int _claimCount; // количество записей на итерацию
        private readonly int _maxRetries; // максимальное количество попыток перед DLQ
        private readonly bool _useXAutoClaim; // флаг использования XAUTOCLAIM
        private readonly TimeSpan _statusTtl; // TTL для task:status
        private readonly TimeSpan _attemptsTtl; // TTL для task:attempts

        /// <summary>
        /// Конструктор PendingReclaimer: читает конфигурацию и настраивает параметры работы.
        /// </summary>
        public PendingReclaimer(ILogger<PendingReclaimer> logger, IConnectionMultiplexer redis, TaskDispatcher dispatcher, IConfiguration config)
        {
            _logger = logger; // логгер для записи событий
            _redis = redis; // мультиплексор Redis
            _dispatcher = dispatcher; // диспетчер для выполнения задач

            // Конфигурация с дефолтами
            _streamKey = config["Redis:StreamKey"] ?? "tasks:stream"; // stream по умолчанию
            _groupName = config["Redis:GroupName"] ?? "task_consumers"; // group по умолчанию
            // consumerName формируем как префикс + имя хоста + GUID, чтобы он был уникальным
            _consumerName = (config["Reclaim:ConsumerPrefix"] ?? "reclaimer-") + Environment.MachineName + ":" + Guid.NewGuid().ToString("N");
            _deadLetterStreamKey = config["Redis:DeadLetterStreamKey"] ?? "tasks:dead"; // DLQ
            _outgoingStreamKey = config["Redis:OutgoingStreamKey"] ?? "tasks:outgoing"; // исходящий stream

            // Читаем параметры reclaimer'а из конфигурации (в task_worker/appsettings.Development.json должны быть добавлены)
            _intervalMs = int.TryParse(config["Reclaim:IntervalMs"], out var i) ? i : 30000; // 30s по умолчанию
            _minIdleMs = long.TryParse(config["Reclaim:MinIdleMs"], out var m) ? m : 60000; // 60s по умолчанию
            _claimCount = int.TryParse(config["Reclaim:ClaimCount"], out var c) ? c : 10; // batch size
            _maxRetries = int.TryParse(config["Reclaim:MaxRetries"], out var r) ? r : 5; // max attempts

            // Флаг включает использование XAUTOCLAIM (если Redis поддерживает)
            _useXAutoClaim = bool.TryParse(config["Reclaim:UseXAutoClaim"], out var ux) ? ux : true;

            // TTL для статусов и попыток (в днях) — согласуем с WorkerBackgroundService
            var statusDays = int.TryParse(config["Reclaim:StatusTtlDays"], out var sd) ? sd : 7;
            var attemptsDays = int.TryParse(config["Reclaim:AttemptsTtlDays"], out var ad) ? ad : 7;
            _statusTtl = TimeSpan.FromDays(statusDays);
            _attemptsTtl = TimeSpan.FromDays(attemptsDays);
        }

        /// <summary>
        /// Основной цикл службы: периодически выполняет XAUTOCLAIM или XPENDING+XCLAIM,
        /// затем обрабатывает заявленные записи через диспетчер и при необходимости перемещает их в DLQ.
        /// </summary>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var db = _redis.GetDatabase(); // получаем базу для команд

            _logger.LogInformation("PendingReclaimer started. Stream={Stream}, Group={Group}, Consumer={Consumer}, UseXAutoClaim={UseXAutoClaim}", _streamKey, _groupName, _consumerName, _useXAutoClaim);

            // Попытка создать consumer group на случай, если воркер раньше не создавал её.
            try
            {
                await db.ExecuteAsync("XGROUP", "CREATE", _streamKey, _groupName, "$", "MKSTREAM");
            }
            catch (RedisServerException ex)
            {
                // BUSYGROUP означает, что группа уже существует — это нормально
                if (ex.Message is null || !ex.Message.Contains("BUSYGROUP", StringComparison.OrdinalIgnoreCase))
                {
                    _logger.LogWarning(ex, "Unexpected error while creating consumer group in reclaimer");
                }
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // Если включён XAUTOCLAIM — используем его и НЕ выполняем XPENDING+XCLAIM в той же итерации,
                    // но только если XAUTOCLAIM действительно вернул и мы обработали хотя бы одну запись.
                    if (_useXAutoClaim)
                    {
                        try
                        {
                            // XAUTOCLAIM <key> <group> <consumer> <min-idle-ms> <start> [COUNT <count>]
                            // start используем 0-0, чтобы искать по всем pending
                            var xautoRes = await db.ExecuteAsync("XAUTOCLAIM", _streamKey, _groupName, _consumerName, _minIdleMs.ToString(), "0-0", "COUNT", _claimCount);

                            if (!xautoRes.IsNull)
                            {
                                // Формат ответа: [ next-start-id, [ [id, [field, value, ...]], ... ] ]
                                var xautoArr = (RedisResult[])xautoRes;
                                if (xautoArr.Length >= 2)
                                {
                                    var entriesRes = xautoArr[1];
                                    if (!entriesRes.IsNull)
                                    {
                                        var entries = (RedisResult[])entriesRes;
                                        // Обрабатываем каждую запись, как если бы мы её claim'или
                                        var processedCount = await ProcessClaimedEntries(entries, db);

                                        // Если XAUTOCLAIM вернул и мы обработали хотя бы одну запись — пропускаем XPENDING в этой итерации.
                                        if (processedCount > 0)
                                        {
                                            await Task.Delay(_intervalMs, stoppingToken);
                                            continue;
                                        }
                                    }
                                }
                            }

                            // Если XAUTOCLAIM сработал, но не вернул записей, продолжаем к XPENDING ветке.
                        }
                        catch (RedisServerException ex)
                        {
                            // Если команда не поддерживается (старый Redis) или произошла ошибка, логируем и упадём в XPENDING+XCLAIM
                            _logger.LogWarning(ex, "XAUTOCLAIM failed or not supported, will fallback to XPENDING+XCLAIM");
                        }
                    }

                    // Если XAUTOCLAIM не сработал или выключён — fallback на XPENDING + XCLAIM
                    // Получаем pending записи: id, consumer, idle(ms), deliveries
                    var pending = await db.ExecuteAsync("XPENDING", _streamKey, _groupName, "-", "+", _claimCount);

                    if (pending.IsNull)
                    {
                        await Task.Delay(_intervalMs, stoppingToken);
                        continue;
                    }

                    var pendingArr = (RedisResult[])pending;
                    var toClaim = new List<string>();

                    foreach (var item in pendingArr)
                    {
                        var parts = (RedisResult[])item; // [id, consumer, idle, deliveries]
                        var id = (string)parts[0];
                        var idleStr = parts[2].ToString();

                        if (!long.TryParse(idleStr, out var idle))
                            continue;

                        if (idle >= _minIdleMs)
                        {
                            toClaim.Add(id);
                        }
                    }

                    if (toClaim.Count == 0)
                    {
                        await Task.Delay(_intervalMs, stoppingToken);
                        continue;
                    }

                    // Ограничим количество claim-ов за итерацию
                    var batch = toClaim.Count > _claimCount ? toClaim.GetRange(0, _claimCount) : toClaim;

                    // Для каждого id делаем XCLAIM и обрабатываем
                    foreach (var id in batch)
                    {
                        try
                        {
                            var claimRes = await db.ExecuteAsync("XCLAIM", _streamKey, _groupName, _consumerName, _minIdleMs.ToString(), id);
                            if (claimRes.IsNull)
                                continue;

                            var claimArr = (RedisResult[])claimRes; // массив заявленных записей
                            if (claimArr.Length == 0)
                                continue;

                            // claimArr содержит элементы в формате [id, [field, value, ...]]
                            await ProcessClaimedEntries(claimArr, db);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, "Error while XCLAIM id={Id}", id);
                        }
                    }

                    // Пауза перед следующей итерацией
                    await Task.Delay(_intervalMs, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // аккуратно выходим
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Unhandled error in PendingReclaimer loop");
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                }
            }

            _logger.LogInformation("PendingReclaimer stopping");

            // Вспомогательный метод: обработка массива заявленных записей из XCLAIM/XAUTOCLAIM
            // Примечание: это локальная функция, поэтому используем обычный комментарий.
            async Task<int> ProcessClaimedEntries(RedisResult[] entries, IDatabase db)
            {
                var processed = 0;

                foreach (var rawEntry in entries)
                {
                    try
                    {
                        var entry = (RedisResult[])rawEntry; // [id, [field, value, ...]]
                        var entryId = (string)entry[0];
                        var keyVals = (RedisResult[])entry[1];

                        // Собираем словарь полей
                        var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                        for (int i = 0; i < keyVals.Length; i += 2)
                        {
                            var k = (string)keyVals[i];
                            var v = (string)keyVals[i + 1];
                            dict[k] = v;
                        }

                        // Достаём taskId
                        if (!dict.TryGetValue("taskId", out var taskIdStr) || !Guid.TryParse(taskIdStr, out var taskId))
                        {
                            // если нет taskId — перемещаем в DLQ и ACK
                            await SendToDeadLetterAsync(db, entryId, dict, "missing taskId");
                            await AcknowledgeAsync(db, entryId);
                            processed++;
                            continue;
                        }

                        // Before processing: check if task already succeeded to avoid duplicate work
                        var statusKey = $"task:status:{taskId}";
                        try
                        {
                            var existingStatus = await db.StringGetAsync(statusKey);
                            if (!existingStatus.IsNullOrEmpty && existingStatus.ToString().Contains("\"succeeded\"", StringComparison.OrdinalIgnoreCase))
                            {
                                // Если задача уже помечена как succeeded — ACK'им оригинал и пропускаем
                                await AcknowledgeAsync(db, entryId);
                                processed++;
                                continue;
                            }
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Failed to read status for taskId={TaskId}", taskId);
                        }

                        // Увеличиваем счётчик попыток обработки и ставим TTL (best-effort)
                        var attemptsKey = $"task:attempts:{taskId}";
                        var attempts = (long)await db.StringIncrementAsync(attemptsKey);
                        try
                        {
                            await db.KeyExpireAsync(attemptsKey, _attemptsTtl);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Failed to set TTL for attemptsKey={Key}", attemptsKey);
                        }

                        if (attempts > _maxRetries)
                        {
                            // превышен лимит — перемещаем в DLQ и ACK
                            await SendToDeadLetterAsync(db, entryId, dict, $"max attempts {attempts}");
                            await AcknowledgeAsync(db, entryId);

                            // записываем статус с TTL
                            try
                            {
                                await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "failed", attempts, processedAt = DateTimeOffset.UtcNow }), _statusTtl);
                                await db.KeyExpireAsync(attemptsKey, _attemptsTtl);
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(ex, "Failed to set final TTL/status for taskId={TaskId}", taskId);
                            }

                            processed++;
                            continue;
                        }

                        // Строим TaskEnvelope
                        JsonElement payload = default;
                        if (dict.TryGetValue("payload", out var payloadStr))
                        {
                            try
                            {
                                using var doc = JsonDocument.Parse(payloadStr);
                                payload = doc.RootElement.Clone();
                            }
                            catch
                            {
                                // Некорректный payload — отправляем в DLQ
                                await SendToDeadLetterAsync(db, entryId, dict, "invalid payload json");
                                await AcknowledgeAsync(db, entryId);

                                // записываем статус с TTL
                                try
                                {
                                    await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "failed", error = "invalid payload json", processedAt = DateTimeOffset.UtcNow }), _statusTtl);
                                    await db.KeyExpireAsync(attemptsKey, _attemptsTtl);
                                }
                                catch (Exception ex)
                                {
                                    _logger.LogWarning(ex, "Failed to set TTL/status for taskId={TaskId}", taskId);
                                }

                                processed++;
                                continue;
                            }
                        }

                        var envelope = new TaskEnvelope
                        {
                            TaskId = taskId,
                            EnqueuedAt = dict.TryGetValue("enqueuedAt", out var enqStr) && DateTimeOffset.TryParse(enqStr, out var enq) ? enq : DateTimeOffset.UtcNow,
                            Type = dict.TryGetValue("type", out var t) ? t : null,
                            Payload = payload,
                            Priority = dict.TryGetValue("priority", out var pr) && int.TryParse(pr, out var pp) ? pp : (int?)null,
                            Source = dict.TryGetValue("source", out var s) ? s : null
                        };

                        // Обновляем статус processing
                        try
                        {
                            await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "processing", startedAt = DateTimeOffset.UtcNow, attempts }));
                            await db.KeyExpireAsync(statusKey, _statusTtl);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Failed to set processing status TTL for taskId={TaskId}", taskId);
                        }

                        // Вызываем dispatcher
                        WorkerResult res;
                        try
                        {
                            res = await _dispatcher.DispatchAsync(envelope, CancellationToken.None);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, "Dispatcher failed while processing reclaimed entry {EntryId}", entryId);
                            // Оставляем запись в pending (мы владеем ею), но обновляем статус
                            try
                            {
                                await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "failed", error = ex.Message, attempts, processedAt = DateTimeOffset.UtcNow }), _statusTtl);
                                await db.KeyExpireAsync(attemptsKey, _attemptsTtl);
                            }
                            catch (Exception warnEx)
                            {
                                _logger.LogWarning(warnEx, "Failed to set failed status TTL for taskId={TaskId}", taskId);
                            }

                            processed++;
                            continue;
                        }

                        if (res.Success)
                        {
                            // На успех — ACK и XADD в outgoing, обновляем статус
                            var outgoingJson = JsonSerializer.Serialize(new { envelope.TaskId, envelope.Type, processedAt = DateTimeOffset.UtcNow, success = true, result = res.OutgoingPayload });
                            await db.ExecuteAsync("XADD", _outgoingStreamKey, "*", "taskId", envelope.TaskId.ToString(), "payload", outgoingJson);
                            await AcknowledgeAsync(db, entryId);

                            // записываем статус succeeded с TTL и удаляем attempts
                            try
                            {
                                await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "succeeded", processedAt = DateTimeOffset.UtcNow }), _statusTtl);
                                await db.KeyDeleteAsync(attemptsKey);
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(ex, "Failed to set succeeded status TTL or delete attempts for taskId={TaskId}", taskId);
                            }

                            _logger.LogInformation("Reclaimed task processed successfully: taskId={TaskId}", taskId);
                        }
                        else
                        {
                            // На неуспех — обновляем status; оставляем запись в pending для retry
                            try
                            {
                                await db.StringSetAsync(statusKey, JsonSerializer.Serialize(new { state = "failed", error = res.ErrorMessage, attempts, processedAt = DateTimeOffset.UtcNow }), _statusTtl);
                                await db.KeyExpireAsync(attemptsKey, _attemptsTtl);
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(ex, "Failed to set failed status TTL for taskId={TaskId}", taskId);
                            }

                            _logger.LogWarning("Reclaimed task processing failed: taskId={TaskId}, error={Error}", taskId, res.ErrorMessage);
                        }

                        processed++;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error while processing claimed entries");
                    }
                }

                return processed;
            }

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

            async Task SendToDeadLetterAsync(IDatabase d, string id, Dictionary<string, string> dict, string error)
            {
                try
                {
                    var rawJson = JsonSerializer.Serialize(dict);
                    await d.ExecuteAsync("XADD", _deadLetterStreamKey, "*",
                        "originalId", id,
                        "raw", rawJson,
                        "error", error,
                        "failedAt", DateTimeOffset.UtcNow.ToString("o"));

                    // ставим TTL для status/attempts если есть taskId
                    try
                    {
                        if (dict.TryGetValue("taskId", out var tid) && !string.IsNullOrEmpty(tid))
                        {
                            var statusKey = $"task:status:{tid}";
                            await d.KeyExpireAsync(statusKey, _statusTtl);

                            var attemptsKey = $"task:attempts:{tid}";
                            await d.KeyExpireAsync(attemptsKey, _attemptsTtl);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to set TTLs after DLQ for id={Id}", id);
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
