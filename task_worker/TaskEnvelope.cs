using System.Text.Json;

namespace task_worker
{
    /// <summary>
    /// ѕредставление задачи, извлекаемой из входной очереди Redis.
    /// ѕол€ соответствуют тому, что сериализуетс€ в основном сервисе при постановке задачи.
    /// </summary>
    public sealed class TaskEnvelope
    {
        /// <summary>
        /// ”никальный идентификатор задачи (GUID), сгенерированный источником.
        /// </summary>
        public Guid TaskId { get; init; }

        /// <summary>
        /// ¬рем€ постановки задачи в очередь (UTC).
        /// </summary>
        public DateTimeOffset EnqueuedAt { get; init; }

        /// <summary>
        /// “ип задачи (строковый идентификатор), используемый дл€ выбора worker-а.
        /// </summary>
        public string? Type { get; init; }

        /// <summary>
        /// ѕроизвольный JSON-payload задачи. »спользуем JsonElement дл€ безопасной работы с произвольным JSON.
        /// </summary>
        public JsonElement Payload { get; init; } // используем JsonElement дл€ безопасной работы с произвольным JSON

        /// <summary>
        /// ѕриоритет задачи (если указан).
        /// </summary>
        public int? Priority { get; init; }

        /// <summary>
        /// »сточник задачи (например, им€ сервиса или идентификатор пользовател€), полезен дл€ логировани€.
        /// </summary>
        public string? Source { get; init; }
    }
}