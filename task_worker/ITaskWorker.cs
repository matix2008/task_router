using System.Threading;
using System.Threading.Tasks;

namespace task_worker
{
    /// <summary>
    /// Интерфейс для реализации конкретного worker-а, который обрабатывает задачи определённых типов.
    /// Каждый worker должен уметь сообщить, какие типы задач он обрабатывает, и выполнить обработку.
    /// </summary>
    public interface ITaskWorker
    {
        /// <summary>
        /// Возвращает true, если данный worker способен обработать задачу указанного типа.
        /// </summary>
        /// <param name="type">Тип задачи (строковый идентификатор).</param>
        /// <returns>True, если worker может обработать задачу указанного типа.</returns>
        bool CanHandle(string type);

        /// <summary>
        /// Асинхронно обрабатывает задачу, представленную в виде `TaskEnvelope`.
        /// Возвращает результат обработки в виде `WorkerResult`.
        /// </summary>
        /// <param name="envelope">Объект оболочки задачи с payload и метаданными.</param>
        /// <param name="cancellationToken">Токен отмены для прерывания обработки.</param>
        /// <returns>Результат обработки (успех/ошибка и возможный исходящий payload).</returns>
        Task<WorkerResult> HandleAsync(TaskEnvelope envelope, CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Результат работы worker-а: успешность, опциональный исходящий payload и сообщение об ошибке.
    /// Используется диспетчером для формирования исходящих сообщений и статусов задач.
    /// </summary>
    public sealed class WorkerResult
    {
        /// <summary>
        /// Успешно ли выполнена обработка задачи.
        /// </summary>
        public bool Success { get; init; }

        /// <summary>
        /// Произвольный результат обработки, который может быть помещён в исходящий stream.
        /// Может быть null, если нет дополнительного результата.
        /// </summary>
        public object? OutgoingPayload { get; init; }

        /// <summary>
        /// Текст ошибки, если обработка завершилась неудачей.
        /// </summary>
        public string? ErrorMessage { get; init; }
    }
}