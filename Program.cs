using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;
using Microsoft.OpenApi;
using StackExchange.Redis;
using System.Collections.Generic;
using System.Security.Claims;
using System.Text.Json;
using task_router.Contracts;


// Точка входа приложения (top-level statements в .NET 6+ / C# 9+).
// Этот файл настраивает веб-приложение с минимальными API-эндпоинтами.
var builder = WebApplication.CreateBuilder(args);

// --------------------------------------------------------------------------------
// Swagger — документация/инструмент для тестирования API в браузере
// --------------------------------------------------------------------------------
// Регистрируем генерацию OpenAPI/Swagger для облегчения тестирования и отладки.
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    // Добавляем описание схемы безопасности (JWT Bearer), чтобы в Swagger можно было
    // указать заголовок Authorization: Bearer <token> при тестировании защищённых эндпоинтов.
    options.AddSecurityDefinition("bearer", new OpenApiSecurityScheme
    {
        Type = SecuritySchemeType.Http,
        Scheme = "bearer",
        BearerFormat = "JWT",
        Description = "JWT Authorization header using the Bearer scheme."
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
builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
    {
        // Адрес авторитетного сервера (например, Keycloak) подаётся через конфигурацию.
        options.Authority = builder.Configuration["Auth:Keycloak:Authority"];
        // Отключаем требование HTTPS для метаданных локально (удобно при разработке).
        options.RequireHttpsMetadata = false; // локально без HTTPS

        // Параметры валидации токенов.
        options.TokenValidationParameters = new TokenValidationParameters
        {
            // Для удобства в примере не валидируем конкретную аудиторию.
            ValidateAudience = false,          // для тренировки проще; позже ужесточим
            // Указываем, что роли берутся из claim'а с типом ClaimTypes.Role.
            RoleClaimType = ClaimTypes.Role
        };
    });

// --------------------------------------------------------------------------------
// Настройка авторизации — определяем политики доступа
// --------------------------------------------------------------------------------
// Добавляем политику "submit": пользователь должен иметь роль "submit".
builder.Services.AddAuthorization(options =>
{
    // Политика может быть применена к эндпоинтам через RequireAuthorization("submit").
    options.AddPolicy("submit", p => p.RequireRole("submit"));
});

// --------------------------------------------------------------------------------
// Регистрация Redis-клиента в DI-контейнере
// --------------------------------------------------------------------------------
// Регистрируем IConnectionMultiplexer как Singleton — это рекомендуемый способ
// использования StackExchange.Redis: один экземпляр на всё приложение.
builder.Services.AddSingleton<IConnectionMultiplexer>(sp =>
{
    // Получаем конфигурацию из IConfiguration (appsettings.*.json, переменные окружения и т.д.).
    var cfg = sp.GetRequiredService<IConfiguration>();
    // Извлекаем строку подключения Redis; если не задана — используем локальную по умолчанию.
    var cs = cfg["Redis:ConnectionString"] ?? "localhost:6379";
    // Подключаемся к Redis и возвращаем мультиплексор.
    return ConnectionMultiplexer.Connect(cs);
});

// Строим приложение (создаёт WebApplication из накопленных настроек сервисов и middleware).
var app = builder.Build();

// --------------------------------------------------------------------------------
// Middleware pipeline
// --------------------------------------------------------------------------------
// Подключаем Swagger UI и генератор — это даёт удобный веб-интерфейс для тестирования API.
app.UseSwagger();
app.UseSwaggerUI();

// Подключаем аутентификацию и авторизацию — важно делать UseAuthentication() до использования
// авторизации и до вызова защищённых эндпоинтов.
app.UseAuthentication();
app.UseAuthorization();

#if DEBUG
// --------------------------------------------------------------------------------
// Отладочные эндпоинты (доступны только в режиме DEBUG)
// --------------------------------------------------------------------------------
// Простой health-check по корню для быстрого тестирования, что сервис запущен.
app.MapGet("/", () => Results.Ok(new { status = "ok" }));

// /whoami — возвращает claims текущего аутентифицированного пользователя.
// Это удобно при отладке токенов и ролей.
app.MapGet("/whoami", (ClaimsPrincipal user) =>
    Results.Ok(user.Claims.Select(c => new { c.Type, c.Value })))
.RequireAuthorization();
#endif

// --------------------------------------------------------------------------------
// Общий health-check (всегда доступен)
// --------------------------------------------------------------------------------
app.MapGet("/health", () => Results.Ok(new { status = "ok" }));

// --------------------------------------------------------------------------------
// Основной эндпоинт: /submitTask
// --------------------------------------------------------------------------------
// Этот endpoint принимает объект `SubmitTaskRequest`, валидирует его, формирует
// оболочку задачи (envelope), сериализует в JSON и кладёт в Redis-список (очередь).
// Эндпоинт защищён политикой "submit" — только пользователи с ролью "submit" могут вызвать.
app.MapPost("/submitTask", (SubmitTaskRequest request, ILogger<Program> logger, IConnectionMultiplexer redis, IConfiguration config) =>
{
    // Валидация входных данных — собираем ошибки в словарь (ключ => список сообщений).
    var errors = new Dictionary<string, string[]>();

    // Проверяем, что поле `Type` заполнено непустой строкой.
    if (string.IsNullOrWhiteSpace(request.Type))
        errors["type"] = ["Field 'type' is required."];

    // Проверяем, что `Payload` присутствует (может быть произвольным объектом).
    if (request.Payload is null)
        errors["payload"] = ["Field 'payload' is required."];

    // Если задан приоритет, убеждаемся, что он в допустимом диапазоне 0..5.
    if (request.Priority is not null && (request.Priority < 0 || request.Priority > 5))
        errors["priority"] = ["Field 'priority' must be in range 0..5."];

    // Если есть ошибки — возвращаем 400 с подробностями валидации.
    if (errors.Count > 0)
        return Results.ValidationProblem(errors);

    // Генерируем идентификатор задачи и время постановки в очередь.
    var taskId = Guid.NewGuid();
    var enqueuedAt = DateTimeOffset.UtcNow;

    // Ключ очереди в Redis можно задать в конфигурации; если не задан — используется "tasks:incoming".
    var queueKey = config["Redis:QueueKey"] ?? "tasks:incoming";

    // Формируем «конверт» задачи — объект со служебными полями и самим payload'ом.
    var envelope = new
    {
        taskId,
        enqueuedAt,
        type = request.Type,
        payload = request.Payload,
        priority = request.Priority,
        source = request.Source
    };

    // Сериализуем конверт в JSON для помещения в Redis.
    var json = JsonSerializer.Serialize(envelope);

    // Логируем факт приёма задачи (полезно для отладки и аудита).
    logger.LogInformation("Task accepted: taskId={TaskId}, type={Type}, source={Source}, priority={Priority}",
        taskId, request.Type, request.Source, request.Priority);

    // Кладём JSON в Redis-список слева (ListLeftPush) — это реализует очередь.
    redis.GetDatabase().ListLeftPush(queueKey, json);

    // Логируем факт помещения в очередь.
    logger.LogInformation("Task enqueued: taskId={TaskId}, queue={QueueKey}", taskId, queueKey);

    // Возвращаем 202 Accepted с телом, содержащим id задачи и время постановки в очередь.
    return Results.Accepted(value: new SubmitTaskResponse
    {
        TaskId = taskId,
        EnqueuedAt = enqueuedAt
    });
}).RequireAuthorization("submit");

// Запускаем приложение и начинаем принимать HTTP-запросы.
app.Run();
