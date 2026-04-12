using System.Threading;
using System.Threading.Tasks;

namespace task_worker
{
    /// <summary>
    /// Контракт для конкретного worker-а, который обрабатывает задачи определённых типов.
    /// </summary>
    public interface ITaskWorker
    {
        /// <summary>
        /// Проверяет, может ли worker обработать задачу данного типа.
        /// </summary>
        bool CanHandle(string type);

        /// <summary>
        /// Выполняет обработку задачи. Возвращает объект результата, который затем может быть
        /// помещён в исходящую очередь.
        /// </summary>
        Task<WorkerResult> HandleAsync(TaskEnvelope envelope, CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Результат работы worker-а — содержит флаг успеха и произвольный payload для исходящей очереди.
    /// </summary>
    public sealed class WorkerResult
    {
        public bool Success { get; init; }
        public object? OutgoingPayload { get; init; }
        public string? ErrorMessage { get; init; }
    }
}