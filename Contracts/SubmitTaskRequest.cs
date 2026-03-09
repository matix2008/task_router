namespace task_router.Contracts
{
    public sealed class SubmitTaskRequest
    {
        public string? Type { get; set; }
        public object? Payload { get; set; }
        public int? Priority { get; set; }
        public string? Source { get; set; }
    }
}
