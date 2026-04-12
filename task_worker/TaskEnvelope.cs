using System.Text.Json;

namespace task_worker
{
    /// <summary>
    /// Представление задачи, извлекаемой из входной очереди Redis.
    /// Поля соответствуют тому, что сериализуется в основном сервисе при постановке задачи.
    /// </summary>
    public sealed class TaskEnvelope
    {
        public Guid TaskId { get; init; }
        public DateTimeOffset EnqueuedAt { get; init; }
        public string? Type { get; init; }
        public JsonElement Payload { get; init; } // используем JsonElement для безопасной работы с произвольным JSON
        public int? Priority { get; init; }
        public string? Source { get; init; }
    }
}