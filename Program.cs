using Microsoft.AspNetCore.Authentication.JwtBearer; // подключаем обработчик JWT Bearer
using Microsoft.IdentityModel.Tokens; // типы для валидации токенов
using Microsoft.OpenApi; // типы OpenAPI/Swagger
using StackExchange.Redis; // клиент Redis (StackExchange.Redis)
using System.Collections.Generic; // коллекции (List, Dictionary и т.д.)
using System.Security.Claims; // тип ClaimTypes для ролей
using System.Text.Json; // сериализация/десериализация JSON
using task_router.Contracts; // модели запросов/ответов (SubmitTaskRequest, SubmitTaskResponse)


var builder = WebApplication.CreateBuilder(args); // создаём билдера приложения (конфигурация, DI, logging)

// Проверяем конфигурацию: обязательный ключ Redis:StreamKey — система теперь использует только Streams.
// Если ключ не задан, останавливаем запуск приложения (fail-fast), чтобы не допустить незаметного поведения.
var requiredStreamKey = builder.Configuration["Redis:StreamKey"];
if (string.IsNullOrWhiteSpace(requiredStreamKey))
{
    throw new InvalidOperationException("Configuration 'Redis:StreamKey' is required when using Redis Streams only.");
}

// --------------------------------------------------------------------------------
// Swagger — документация/инструмент для тестирования API в браузе
// --------------------------------------------------------------------------------
// Регистрируем генерацию OpenAPI/Swagger для облегчения тестирования и отладки.
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    // Добавляем описание схемы безопасности (JWT Bearer), чтобы в Swagger можно было
    // указать заголовок Authorization: Bearer <token> при тестировании защищённых эндпоинтов.
    options.AddSecurityDefinition("bearer", new OpenApiSecurityScheme
    {
        Type = SecuritySchemeType.Http, // указываем HTTP схему
        Scheme = "bearer", // схема Bearer
        BearerFormat = "JWT", // формат токена JWT
        Description = "JWT Authorization header using the Bearer scheme." // описание в UI
    });

    // В новых версиях (v10+) сигнатура AddSecurityRequirement отличается — здесь
    // передаём фабрику, которая создаёт требование безопасности для документа.
    options.AddSecurityRequirement(document => new OpenApiSecurityRequirement
    {
        // Указываем, что для тестов в Swagger будет использоваться определение "bearer".
        [new OpenApiSecuritySchemeReference("bearer", document)] = new List<string>()
    });
});

// --------------------------------------------------------------------------------
// Настройка аутентификации (JWT Bearer)
// --------------------------------------------------------------------------------
// Используем встроенный обработчик JWT. Токены будут валидироваться в соответствии
// с параметрами, заданными ниже (например, Authority для Keycloak).
builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme) // добавляем схему аутентификации
    .AddJwtBearer(options => // настраиваем обработчик JWT
    {
        options.Authority = builder.Configuration["Auth:Keycloak:Authority"]; // URL authority (Keycloak)
        options.RequireHttpsMetadata = false; // локально без HTTPS разрешаем

        options.TokenValidationParameters = new TokenValidationParameters
        {
            ValidateAudience = false,          // в примере не валидируем audience
            RoleClaimType = ClaimTypes.Role // указываем тип claim для ролей
        };
    });

// --------------------------------------------------------------------------------
// Настройка авторизации — определяем политики доступа
// --------------------------------------------------------------------------------
// Добавляем политику "submit": пользователь должен иметь роль "submit".
builder.Services.AddAuthorization(options => // регистрируем политику авторизации
{
    options.AddPolicy("submit", p => p.RequireRole("submit")); // policy требует роль submit
});

// --------------------------------------------------------------------------------
// Регистрация Redis-клиента в DI-контейнере
// --------------------------------------------------------------------------------
// Регистрируем IConnectionMultiplexer как Singleton — это рекомендуемый способ
// использования StackExchange.Redis: один экземпляр на всё приложение.
builder.Services.AddSingleton<IConnectionMultiplexer>(sp =>
{
    var cfg = sp.GetRequiredService<IConfiguration>(); // получаем IConfiguration из DI
    var cs = cfg["Redis:ConnectionString"] ?? "localhost:6379"; // читаем строку подключения
    return ConnectionMultiplexer.Connect(cs); // создаём и возвращаем мультиплексор Redis
});

// Строим приложение (создаёт WebApplication из накопленных настроек сервисов и middleware).
var app = builder.Build();

// --------------------------------------------------------------------------------
// Middleware pipeline
// --------------------------------------------------------------------------------
// Подключаем Swagger UI и генератор — это даёт удобный веб-интерфейс для тестирования API.
app.UseSwagger(); // включаем middleware для Swagger JSON
app.UseSwaggerUI(); // включаем middleware для Swagger UI (веб-интерфейс)

// Подключаем аутентификацию и авторизацию — важно делать UseAuthentication() до использования
// авторизации и до вызова защищённых эндпоинтов.
app.UseAuthentication(); // включаем middleware аутентификации
app.UseAuthorization(); // включаем middleware авторизации

#if DEBUG
// --------------------------------------------------------------------------------
// Отладочные эндпоинты (доступны только в режиме DEBUG)
// --------------------------------------------------------------------------------
// Простой health-check по корню для быстрого тестирования, что сервис запущен.
app.MapGet("/", () => Results.Ok(new { status = "ok" })); // корневой GET для отладки

// /whoami — возвращает claims текущего аутентифицированного пользователя.
// Это удобно при отладке токенов и ролей.
app.MapGet("/whoami", (ClaimsPrincipal user) =>
    Results.Ok(user.Claims.Select(c => new { c.Type, c.Value })))
.RequireAuthorization(); // данный эндпоинт требует авторизации
#endif

// --------------------------------------------------------------------------------
// Общий health-check (всегда доступен)
// --------------------------------------------------------------------------------
app.MapGet("/health", () => Results.Ok(new { status = "ok" })); // публичный health-check

// --------------------------------------------------------------------------------
// Основной эндпоинт: /submitTask
// --------------------------------------------------------------------------------
// Этот endpoint принимает объект `SubmitTaskRequest`, валидирует его, формирует
// оболочку задачи (envelope), сериализует в JSON и КРАЙНЕ ВАЖНО — помещает в Redis Stream.
// Эндпоинт защищён политикой "submit" — только пользователи с ролью "submit" могут вызвать.
app.MapPost("/submitTask", async (SubmitTaskRequest request, ILogger<Program> logger, IConnectionMultiplexer redis, IConfiguration config) =>
{
    // Валидация входных данных — собираем ошибки в словарь (ключ => список сообщений).
    var errors = new Dictionary<string, string[]>(); // создаём словарь для ошибок валидации

    // Проверяем, что поле `Type` заполнено непустой строкой.
    if (string.IsNullOrWhiteSpace(request.Type)) // если type пустой
        errors["type"] = new[] { "Field 'type' is required." }; // добавляем ошибку

    // Проверяем, что `Payload` присутствует (может быть произвольным объектом).
    if (request.Payload is null) // если payload отсутствует
        errors["payload"] = new[] { "Field 'payload' is required." }; // добавляем ошибку

    // Если задан приоритет, убеждаемся, что он в допустимом диапазоне 0..5.
    if (request.Priority is not null && (request.Priority < 0 || request.Priority > 5)) // проверяем диапазон
        errors["priority"] = new[] { "Field 'priority' must be in range 0..5." }; // добавляем ошибку

    // Если есть ошибки — возвращаем 400 с подробностями валидации.
    if (errors.Count > 0)
        return Results.ValidationProblem(errors); // возвращаем детализацию ошибок


    var taskId = Guid.NewGuid(); // генерируем уникальный идентификатор задачи
    var enqueuedAt = DateTimeOffset.UtcNow; // фиксируем время постановки в очередь

    var envelope = new // формируем объект-оболочку для задачи
    {
        taskId,
        enqueuedAt,
        type = request.Type,
        payload = request.Payload,
        priority = request.Priority,
        source = request.Source
    };

    var json = JsonSerializer.Serialize(envelope); // сериализуем конверт в JSON

    // Логируем факт приёма задачи (полезно для отладки и аудита).
    logger.LogInformation("Task accepted: taskId={TaskId}, type={Type}, source={Source}, priority={Priority}",
        taskId, request.Type, request.Source, request.Priority); // пишем лог о принятии задачи

    var db = redis.GetDatabase(); // получаем объект IDatabase для операций с Redis

    // Stream-only: читаем ключ stream из конфигурации (мы проверили его наличие заранее).
    var streamKey = config["Redis:StreamKey"]!; // non-null после проверки на старте

    // Пишем запись в stream через XADD — поля: taskId, enqueuedAt, type, payload и т.д.
    await db.ExecuteAsync("XADD", streamKey, "*",
        "taskId", taskId.ToString(),
        "enqueuedAt", enqueuedAt.ToString("o"),
        "type", request.Type ?? string.Empty,
        "payload", JsonSerializer.Serialize(request.Payload),
        "priority", request.Priority?.ToString() ?? string.Empty,
        "source", request.Source ?? string.Empty);

    // Записываем per-task статус, чтобы producer/клиенты могли проверить состояние позже.
    await db.StringSetAsync($"task:status:{taskId}", JsonSerializer.Serialize(new { state = "enqueued", enqueuedAt }));

    logger.LogInformation("Task enqueued to stream: taskId={TaskId}, stream={StreamKey}", taskId, streamKey); // лог о записи в stream

    // Логируем факт помещения в очередь.
    logger.LogInformation("Task enqueued: taskId={TaskId}", taskId); // финальный лог

    // Возвращаем 202 Accepted с телом, содержащим id задачи и время постановки в очередь.
    return Results.Accepted(value: new SubmitTaskResponse
    {
        TaskId = taskId,
        EnqueuedAt = enqueuedAt
    });
}).RequireAuthorization("submit"); // endpoint требует политику submit

// Новый endpoint для получения статуса задачи
app.MapGet("/taskStatus/{taskId}", async (string taskId, IConnectionMultiplexer redis) =>
{
    // Берём базу Redis и читаем ключ статуса по taskId
    var db = redis.GetDatabase(); // получаем IDatabase
    var key = $"task:status:{taskId}"; // формируем ключ статуса
    var status = await db.StringGetAsync(key); // читаем значение ключа

    if (status.IsNullOrEmpty) // если статуса нет
        return Results.NotFound(new { error = "Task status not found" }); // возвращаем 404

    // Возвращаем распарсенный JSON статуса
    try
    {
        var statusStr = (string)status; // конвертируем RedisValue в строку
        var doc = JsonDocument.Parse(statusStr); // пробуем распарсить JSON
        return Results.Ok(JsonSerializer.Deserialize<object>(statusStr)); // возвращаем объект
    }
    catch
    {
        // Если значение невалидный JSON — возвращаем его как строку
        return Results.Ok(new { status = (string)status }); // возвращаем raw строку
    }
});

// Запускаем приложение и начинаем принимать HTTP-запросы.
app.Run(); // стартуем web host
