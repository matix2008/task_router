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
        /// <summary>
        /// Успешно ли выполнена задача.
        /// </summary>
        public bool Success { get; init; }

        /// <summary>
        /// Произвольный результат обработки, который будет включён в сообщение в исходящей очереди.
        /// </summary>
        public object? OutgoingPayload { get; init; }

        /// <summary>
        /// Сообщение об ошибке в случае неуспеха.
        /// </summary>
        public string? ErrorMessage { get; init; }
    }
}