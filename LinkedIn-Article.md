# The Complete Guide to Processing Massive Datasets with Azure Durable Functions

*A step-by-step guide to building scalable, fault-tolerant batch processing systems*

---

## Introduction

Every developer eventually faces this challenge: you need to process a massive dataset—thousands, hundreds of thousands, or even millions of records—and each record requires multiple API calls, transformations, and updates.

The naive approach of processing records sequentially is painfully slow. The aggressive approach of unlimited parallelism overwhelms your downstream systems and triggers rate limits. What you need is **controlled concurrency**—processing data as fast as possible without breaking anything.

In this comprehensive guide, I'll walk you through building a production-ready batch processing system using **Azure Durable Functions**. By the end, you'll understand not just the *how*, but the *why* behind every architectural decision.

---

## The Problem We're Solving

Let's start with a concrete scenario. You have a dataset of participant records, and for each record, you need to:

1. **Fetch** detailed information from an external API (GET request)
2. **Transform** the data—normalize emails, format phone numbers, standardize names
3. **Update** the record in another system (PUT request)

Now imagine doing this for a massive dataset. If each record takes 200ms to process (100ms for GET + 100ms for PUT), processing 100,000 records sequentially would take:

```
100,000 records × 200ms = 20,000 seconds = 5.5 hours
```

But here's the catch: if you fire off 100,000 parallel requests, you'll likely:
- Hit API rate limits
- Exhaust connection pools
- Trigger circuit breakers
- Crash downstream services

**The solution is controlled parallelism with hierarchical orchestration.**

---

## Why Azure Durable Functions?

Before diving into implementation, let's understand why Durable Functions are uniquely suited for this problem.

### The Limitations of Regular Azure Functions

Standard Azure Functions are **stateless** and have **execution timeouts**:
- Consumption plan: 5-10 minutes max
- Premium plan: 30 minutes default (configurable)

For long-running batch jobs, you'd typically need to:
- Implement your own checkpointing mechanism
- Use external queues (Service Bus, Storage Queues)
- Build retry logic manually
- Create separate status-tracking infrastructure

### What Durable Functions Provide

Durable Functions extend Azure Functions with **stateful workflow capabilities**:

| Capability | Benefit |
|------------|---------|
| **Automatic State Persistence** | Progress is checkpointed to Azure Storage automatically |
| **Replay Architecture** | If a function crashes, it resumes from the last checkpoint—not from scratch |
| **Built-in Patterns** | Fan-out/fan-in, chaining, human interaction, and more |
| **Unlimited Duration** | Workflows can run for seconds, hours, days, or even months |
| **Native Parallelism** | Controlled concurrent execution without managing queues |
| **Status APIs** | Query workflow status via HTTP endpoints automatically |

---

## The Architecture: Hierarchical Orchestration

For processing massive datasets, I recommend a **three-tier hierarchical architecture**:

```
┌─────────────────────────────────────────────────────────────┐
│                      HTTP TRIGGER                            │
│                                                              │
│  • Receives the processing request                           │
│  • Validates input data                                      │
│  • Starts the main orchestration                             │
│  • Returns tracking URLs immediately                         │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                    MAIN ORCHESTRATOR                         │
│                                                              │
│  • Receives the complete dataset                             │
│  • Splits into manageable batches (e.g., 1,000 records each)│
│  • Delegates to sub-orchestrators                            │
│  • Controls how many sub-orchestrators run concurrently      │
│  • Aggregates results and produces summary                   │
└──────────────────────────┬──────────────────────────────────┘
                           │
          ┌────────────────┼────────────────┐
          ▼                ▼                ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│    SUB-      │  │    SUB-      │  │    SUB-      │
│ ORCHESTRATOR │  │ ORCHESTRATOR │  │ ORCHESTRATOR │
│    #1        │  │    #2        │  │    #N        │
│              │  │              │  │              │
│ 1,000 records│  │ 1,000 records│  │ 1,000 records│
└──────┬───────┘  └──────┬───────┘  └──────┬───────┘
       │                 │                 │
       ▼                 ▼                 ▼
┌─────────────────────────────────────────────────────────────┐
│                    ACTIVITY FUNCTIONS                        │
│                                                              │
│  • GetParticipantDetailsActivity: Fetches data (GET)         │
│  • MapAndUpdateParticipantActivity: Transforms & updates     │
│                                                              │
│  Runs in parallel batches within each sub-orchestrator       │
└─────────────────────────────────────────────────────────────┘
```

### Why This Structure?

**1. Separation of Concerns**
- Main Orchestrator: Manages the overall workflow
- Sub-Orchestrators: Handle individual batches
- Activities: Execute actual business logic

**2. Controlled Concurrency at Every Level**
- Limit concurrent sub-orchestrators (e.g., 5 at a time)
- Limit parallel activities within each sub-orchestrator (e.g., 5 at a time)
- Result: Predictable, sustainable load on downstream systems

**3. Fault Isolation**
- If one sub-orchestrator fails, others continue
- Failed batches can be retried independently
- Easy to identify and reprocess failed records

**4. Scalability**
- Add more sub-orchestrators for larger datasets
- Adjust parallelism based on system capacity
- Scale without architectural changes

---

## Implementation: Step-by-Step Guide

Let's build this system from scratch. I'll explain every component in detail.

### Step 1: Define Your Data Models

Start by defining clear contracts for your data flow:

```csharp
namespace DurableFunctionPoc;

/// <summary>
/// Input: The record we receive for processing
/// </summary>
public class ParticipantRecord
{
    public string ParticipantId { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
}

/// <summary>
/// GET API Response: Detailed information we fetch
/// </summary>
public class ParticipantDetails
{
    public string ParticipantId { get; set; } = string.Empty;
    public string FullName { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
    public string Phone { get; set; } = string.Empty;
    public string Address { get; set; } = string.Empty;
    public DateTime? DateOfBirth { get; set; }
    public Dictionary<string, object>? AdditionalData { get; set; }
}

/// <summary>
/// PUT API Request: Transformed data we send
/// </summary>
public class ParticipantUpdateDto
{
    public string ParticipantId { get; set; } = string.Empty;
    public string ProcessedName { get; set; } = string.Empty;
    public string NormalizedEmail { get; set; } = string.Empty;
    public string FormattedPhone { get; set; } = string.Empty;
    public string FormattedAddress { get; set; } = string.Empty;
    public DateTime ProcessedAt { get; set; }
    public string Status { get; set; } = string.Empty;
}

/// <summary>
/// Result: Outcome of processing each record
/// </summary>
public class ParticipantProcessingResult
{
    public string ParticipantId { get; set; } = string.Empty;
    public bool Success { get; set; }
    public string? ErrorMessage { get; set; }
    public DateTime ProcessedAt { get; set; }
}

/// <summary>
/// Sub-Orchestrator Input: Batch configuration
/// </summary>
public class SubOrchestratorInput
{
    public List<ParticipantRecord> Records { get; set; } = new();
    public int BatchNumber { get; set; }
    public int ParallelismDegree { get; set; } = 5;
}

/// <summary>
/// Final Summary: Overall processing results
/// </summary>
public class ProcessingSummary
{
    public int TotalRecords { get; set; }
    public int SuccessCount { get; set; }
    public int FailureCount { get; set; }
    public TimeSpan Duration { get; set; }
    public List<string> FailedParticipantIds { get; set; } = new();
}
```

**Design Tip:** Keep your models focused. Each model should represent a single concept in your workflow. This makes debugging easier and keeps your code maintainable.

---

### Step 2: Create the HTTP Trigger (Entry Point)

The HTTP trigger is your API's front door. It validates input, starts the orchestration, and immediately returns tracking URLs.

```csharp
[Function("StartParticipantProcessing")]
public async Task<HttpResponseData> StartParticipantProcessing(
    [HttpTrigger(AuthorizationLevel.Anonymous, "post")] HttpRequestData req,
    [DurableClient] DurableTaskClient client)
{
    _logger.LogInformation("🚀 Received request to start participant processing");

    List<ParticipantRecord> records;

    try
    {
        // Parse and validate the request body
        var requestBody = await req.ReadAsStringAsync();
        
        if (string.IsNullOrWhiteSpace(requestBody))
        {
            var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
            await badResponse.WriteStringAsync(
                "Request body must contain an array of ParticipantRecord objects");
            return badResponse;
        }

        records = JsonSerializer.Deserialize<List<ParticipantRecord>>(requestBody, 
            new JsonSerializerOptions { PropertyNameCaseInsensitive = true }) 
            ?? new List<ParticipantRecord>();

        if (records.Count == 0)
        {
            var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
            await badResponse.WriteStringAsync(
                "Request body must contain at least one ParticipantRecord");
            return badResponse;
        }
    }
    catch (JsonException ex)
    {
        var badResponse = req.CreateResponse(System.Net.HttpStatusCode.BadRequest);
        await badResponse.WriteStringAsync($"Invalid JSON format: {ex.Message}");
        return badResponse;
    }

    _logger.LogInformation("📊 Starting orchestration with {Count} records", records.Count);

    // Start the main orchestrator - this returns immediately!
    string instanceId = await client.ScheduleNewOrchestrationInstanceAsync(
        nameof(MainOrchestrator),
        records);

    _logger.LogInformation("📋 Started orchestration with ID: {InstanceId}", instanceId);

    // Return status URLs so the caller can track progress
    return await client.CreateCheckStatusResponseAsync(req, instanceId);
}
```

**Key Point:** `ScheduleNewOrchestrationInstanceAsync` is **non-blocking**. It schedules the work and returns immediately with a unique instance ID. The caller gets status URLs to monitor progress:

```json
{
    "id": "abc123-def456",
    "statusQueryGetUri": "http://localhost:7071/runtime/webhooks/durabletask/instances/abc123-def456",
    "sendEventPostUri": "http://localhost:7071/runtime/webhooks/durabletask/instances/abc123-def456/raiseEvent/{eventName}",
    "terminatePostUri": "http://localhost:7071/runtime/webhooks/durabletask/instances/abc123-def456/terminate",
    "purgeHistoryDeleteUri": "http://localhost:7071/runtime/webhooks/durabletask/instances/abc123-def456"
}
```

---

### Step 3: Build the Main Orchestrator

The Main Orchestrator is the conductor of your workflow. It splits the dataset, manages sub-orchestrators, and aggregates results.

```csharp
// Configuration constants - tune these for your use case
private const int RECORDS_PER_SUB_ORCHESTRATOR = 1000;
private const int PARALLEL_DEGREE = 5;
private const int MAX_CONCURRENT_SUB_ORCHESTRATORS = 5;

[Function(nameof(MainOrchestrator))]
public async Task<ProcessingSummary> MainOrchestrator(
    [OrchestrationTrigger] TaskOrchestrationContext context)
{
    // IMPORTANT: Use replay-safe logger to avoid duplicate log entries
    var logger = context.CreateReplaySafeLogger<ParticipantProcessing>();
    var records = context.GetInput<List<ParticipantRecord>>() ?? new List<ParticipantRecord>();
    
    logger.LogInformation("🎭 Main Orchestrator started with {Count} records", records.Count);

    // Use orchestrator's deterministic time, not DateTime.Now!
    var startTime = context.CurrentUtcDateTime;
    var allResults = new List<ParticipantProcessingResult>();

    // STEP 1: Split records into batches
    var batches = records
        .Select((record, index) => new { record, index })
        .GroupBy(x => x.index / RECORDS_PER_SUB_ORCHESTRATOR)
        .Select((group, batchNum) => new SubOrchestratorInput
        {
            Records = group.Select(x => x.record).ToList(),
            BatchNumber = batchNum + 1,
            ParallelismDegree = PARALLEL_DEGREE
        })
        .ToList();

    logger.LogInformation("📦 Split into {BatchCount} batches of ~{BatchSize} records each", 
        batches.Count, RECORDS_PER_SUB_ORCHESTRATOR);

    // STEP 2: Process sub-orchestrators with controlled concurrency
    for (int i = 0; i < batches.Count; i += MAX_CONCURRENT_SUB_ORCHESTRATORS)
    {
        var currentBatches = batches.Skip(i).Take(MAX_CONCURRENT_SUB_ORCHESTRATORS).ToList();
        
        logger.LogInformation("🔄 Processing sub-orchestrator group {Start}-{End} of {Total}", 
            i + 1, 
            Math.Min(i + MAX_CONCURRENT_SUB_ORCHESTRATORS, batches.Count), 
            batches.Count);

        // FAN-OUT: Start multiple sub-orchestrators in parallel
        var subOrchestratorTasks = currentBatches
            .Select(batch => context.CallSubOrchestratorAsync<List<ParticipantProcessingResult>>(
                nameof(SubOrchestrator), 
                batch))
            .ToList();

        // FAN-IN: Wait for all sub-orchestrators in this group to complete
        var batchResults = await Task.WhenAll(subOrchestratorTasks);
        
        // Aggregate results
        foreach (var results in batchResults)
        {
            allResults.AddRange(results);
        }
    }

    var endTime = context.CurrentUtcDateTime;

    // STEP 3: Compile summary
    var summary = new ProcessingSummary
    {
        TotalRecords = records.Count,
        SuccessCount = allResults.Count(r => r.Success),
        FailureCount = allResults.Count(r => !r.Success),
        Duration = endTime - startTime,
        FailedParticipantIds = allResults
            .Where(r => !r.Success)
            .Select(r => r.ParticipantId)
            .Take(100) // Limit to prevent oversized output
            .ToList()
    };

    logger.LogInformation(
        "✅ Main Orchestrator completed. Total: {Total}, Success: {Success}, Failed: {Failed}, Duration: {Duration}", 
        summary.TotalRecords, 
        summary.SuccessCount, 
        summary.FailureCount, 
        summary.Duration);

    return summary;
}
```

**Understanding Fan-out/Fan-in:**

```
┌─────────────────────────────────────────────────────┐
│              FAN-OUT (Start Parallel)               │
│                                                     │
│   Task 1 ─────┐                                     │
│   Task 2 ─────┼──── All start simultaneously        │
│   Task 3 ─────┼                                     │
│   Task 4 ─────┼                                     │
│   Task 5 ─────┘                                     │
│                                                     │
│              FAN-IN (Wait for All)                  │
│                                                     │
│   Task 1 ────►┐                                     │
│   Task 2 ────►├──── await Task.WhenAll()            │
│   Task 3 ────►├──── Continues only when ALL done    │
│   Task 4 ────►├                                     │
│   Task 5 ────►┘                                     │
└─────────────────────────────────────────────────────┘
```

---

### Step 4: Implement the Sub-Orchestrator

Each Sub-Orchestrator handles a batch of records with its own parallelism control.

```csharp
[Function(nameof(SubOrchestrator))]
public async Task<List<ParticipantProcessingResult>> SubOrchestrator(
    [OrchestrationTrigger] TaskOrchestrationContext context)
{
    var logger = context.CreateReplaySafeLogger<ParticipantProcessing>();
    var input = context.GetInput<SubOrchestratorInput>() ?? new SubOrchestratorInput();
    
    logger.LogInformation(
        "🎭 Sub-Orchestrator Batch #{BatchNumber} started with {Count} records, parallelism: {Parallelism}", 
        input.BatchNumber, 
        input.Records.Count, 
        input.ParallelismDegree);

    var allResults = new List<ParticipantProcessingResult>();

    // Process records in chunks based on parallelism degree
    for (int i = 0; i < input.Records.Count; i += input.ParallelismDegree)
    {
        var chunk = input.Records.Skip(i).Take(input.ParallelismDegree).ToList();
        
        // FAN-OUT: Process multiple records in parallel
        // Each record does GET → PUT sequentially, but records run concurrently
        var tasks = chunk.Select(async record =>
        {
            var result = new ParticipantProcessingResult
            {
                ParticipantId = record.ParticipantId,
                ProcessedAt = context.CurrentUtcDateTime
            };

            try
            {
                // STEP 1: GET - Fetch participant details
                var participantDetails = await context.CallActivityAsync<ParticipantDetails?>(
                    nameof(GetParticipantDetailsActivity),
                    record.ParticipantId);

                if (participantDetails == null)
                {
                    result.Success = false;
                    result.ErrorMessage = "Failed to retrieve participant details";
                    return result;
                }

                // STEP 2: PUT - Map DTO and update (chained after GET)
                var updateSuccess = await context.CallActivityAsync<bool>(
                    nameof(MapAndUpdateParticipantActivity),
                    participantDetails);

                result.Success = updateSuccess;
                if (!updateSuccess)
                {
                    result.ErrorMessage = "Failed to update participant";
                }
            }
            catch (Exception ex)
            {
                result.Success = false;
                result.ErrorMessage = ex.Message;
            }

            return result;
        }).ToList();

        // FAN-IN: Wait for all parallel records to complete
        var chunkResults = await Task.WhenAll(tasks);
        allResults.AddRange(chunkResults);

        // Progress logging
        if ((i + input.ParallelismDegree) % 100 == 0 || 
            i + input.ParallelismDegree >= input.Records.Count)
        {
            logger.LogInformation(
                "📊 Batch #{BatchNumber}: Processed {Processed}/{Total} records", 
                input.BatchNumber, 
                Math.Min(i + input.ParallelismDegree, input.Records.Count), 
                input.Records.Count);
        }
    }

    logger.LogInformation(
        "✅ Sub-Orchestrator Batch #{BatchNumber} completed. Success: {Success}, Failed: {Failed}", 
        input.BatchNumber, 
        allResults.Count(r => r.Success), 
        allResults.Count(r => !r.Success));

    return allResults;
}
```

**The Processing Pattern Visualized:**

```
CHUNK OF 5 RECORDS (Processing in Parallel)
═══════════════════════════════════════════

Record 1        Record 2        Record 3        Record 4        Record 5
   │               │               │               │               │
   ▼               ▼               ▼               ▼               ▼
┌──────┐       ┌──────┐       ┌──────┐       ┌──────┐       ┌──────┐
│ GET  │       │ GET  │       │ GET  │       │ GET  │       │ GET  │
└──┬───┘       └──┬───┘       └──┬───┘       └──┬───┘       └──┬───┘
   │               │               │               │               │
   ▼               ▼               ▼               ▼               ▼
┌──────┐       ┌──────┐       ┌──────┐       ┌──────┐       ┌──────┐
│ PUT  │       │ PUT  │       │ PUT  │       │ PUT  │       │ PUT  │
└──┬───┘       └──┬───┘       └──┬───┘       └──┬───┘       └──┬───┘
   │               │               │               │               │
   └───────────────┴───────────────┴───────────────┴───────────────┘
                                   │
                                   ▼
                    ┌─────────────────────────────┐
                    │   await Task.WhenAll()      │
                    │   Wait for ALL 5 to finish  │
                    └─────────────────────────────┘
                                   │
                                   ▼
                         Process next chunk
```

**Key Insight:** Within each record, GET must complete before PUT (sequential). But across records, all 5 process simultaneously (parallel). This maximizes throughput while respecting data dependencies.

---

### Step 5: Create the Activity Functions

Activities are where the actual work happens. They can have side effects, call external APIs, and perform I/O operations.

```csharp
/// <summary>
/// Activity 1: GET participant details from external API
/// </summary>
[Function(nameof(GetParticipantDetailsActivity))]
public async Task<ParticipantDetails?> GetParticipantDetailsActivity(
    [ActivityTrigger] string participantId,
    FunctionContext context)
{
    try
    {
        _logger.LogDebug("📥 GET Activity: Fetching details for participant: {ParticipantId}", 
            participantId);

        var client = _httpClientFactory.CreateClient("ParticipantApi");
        
        var response = await client.GetAsync($"/api/participants/{participantId}");
        response.EnsureSuccessStatusCode();
        
        var details = await response.Content.ReadFromJsonAsync<ParticipantDetails>();

        _logger.LogDebug("✅ GET Activity: Successfully retrieved details for: {ParticipantId}", 
            participantId);
        
        return details;
    }
    catch (HttpRequestException ex)
    {
        _logger.LogError(ex, "❌ GET Activity: HTTP error fetching participant: {ParticipantId}", 
            participantId);
        return null;
    }
    catch (Exception ex)
    {
        _logger.LogError(ex, "❌ GET Activity: Error fetching participant: {ParticipantId}", 
            participantId);
        return null;
    }
}

/// <summary>
/// Activity 2: Transform data and PUT update to external API
/// </summary>
[Function(nameof(MapAndUpdateParticipantActivity))]
public async Task<bool> MapAndUpdateParticipantActivity(
    [ActivityTrigger] ParticipantDetails details,
    FunctionContext context)
{
    try
    {
        _logger.LogDebug("📤 PUT Activity: Mapping and updating participant: {ParticipantId}", 
            details.ParticipantId);

        // TRANSFORMATION LOGIC
        var updateDto = new ParticipantUpdateDto
        {
            ParticipantId = details.ParticipantId,
            ProcessedName = details.FullName?.ToUpperInvariant() ?? string.Empty,
            NormalizedEmail = details.Email?.ToLowerInvariant().Trim() ?? string.Empty,
            FormattedPhone = FormatPhoneNumber(details.Phone),
            FormattedAddress = FormatAddress(details.Address),
            ProcessedAt = DateTime.UtcNow,
            Status = "Processed"
        };

        // API CALL
        var client = _httpClientFactory.CreateClient("ParticipantApi");
        
        var response = await client.PutAsJsonAsync(
            $"/api/participants/{updateDto.ParticipantId}", 
            updateDto);
        
        if (response.IsSuccessStatusCode)
        {
            _logger.LogDebug("✅ PUT Activity: Successfully updated participant: {ParticipantId}", 
                details.ParticipantId);
            return true;
        }
        else
        {
            _logger.LogWarning(
                "⚠️ PUT Activity: Failed to update participant: {ParticipantId}, Status: {StatusCode}", 
                details.ParticipantId, 
                response.StatusCode);
            return false;
        }
    }
    catch (HttpRequestException ex)
    {
        _logger.LogError(ex, "❌ PUT Activity: HTTP error updating participant: {ParticipantId}", 
            details.ParticipantId);
        return false;
    }
    catch (Exception ex)
    {
        _logger.LogError(ex, "❌ PUT Activity: Error updating participant: {ParticipantId}", 
            details.ParticipantId);
        return false;
    }
}

// Helper methods for data transformation
private static string FormatPhoneNumber(string? phone)
{
    if (string.IsNullOrWhiteSpace(phone)) return string.Empty;
    
    var digits = new string(phone.Where(char.IsDigit).ToArray());
    
    if (digits.Length == 10)
        return $"({digits[..3]}) {digits[3..6]}-{digits[6..]}";
    
    return phone;
}

private static string FormatAddress(string? address)
{
    if (string.IsNullOrWhiteSpace(address)) return string.Empty;
    
    return string.Join(" ", address.Split(' ', StringSplitOptions.RemoveEmptyEntries)).Trim();
}
```

**Activity Best Practices:**
- ✅ Single responsibility—one activity, one job
- ✅ Idempotent when possible—same input produces same output
- ✅ Comprehensive error handling—never crash, return meaningful results
- ✅ Use dependency injection—`IHttpClientFactory` for HTTP calls
- ✅ Detailed logging—helps debugging production issues

---

### Step 6: Add Status and Cleanup Endpoints

Production systems need monitoring and maintenance endpoints.

```csharp
/// <summary>
/// Get detailed status of a processing orchestration
/// </summary>
[Function("GetParticipantProcessingStatus")]
public async Task<IActionResult> GetParticipantProcessingStatus(
    [HttpTrigger(AuthorizationLevel.Anonymous, "get")] HttpRequest req,
    [DurableClient] DurableTaskClient client)
{
    string? instanceId = req.Query["instanceId"];

    if (string.IsNullOrEmpty(instanceId))
    {
        return new BadRequestObjectResult("Please provide an 'instanceId' query parameter");
    }

    var metadata = await client.GetInstanceAsync(instanceId, getInputsAndOutputs: true);

    if (metadata == null)
    {
        return new NotFoundObjectResult($"No orchestration found with ID: {instanceId}");
    }

    return new OkObjectResult(new
    {
        instanceId = metadata.InstanceId,
        name = metadata.Name,
        status = metadata.RuntimeStatus.ToString(),
        createdAt = metadata.CreatedAt,
        lastUpdatedAt = metadata.LastUpdatedAt,
        output = metadata.RuntimeStatus == OrchestrationRuntimeStatus.Completed 
            ? JsonSerializer.Deserialize<ProcessingSummary>(metadata.SerializedOutput ?? "{}")
            : null
    });
}

/// <summary>
/// Purge completed orchestrations to manage storage
/// </summary>
[Function("PurgeCompletedOrchestrations")]
public async Task<IActionResult> PurgeCompletedOrchestrations(
    [HttpTrigger(AuthorizationLevel.Anonymous, "delete")] HttpRequest req,
    [DurableClient] DurableTaskClient client)
{
    int hoursOld = int.TryParse(req.Query["hoursOld"], out int h) ? h : 24;
    
    var cutoff = DateTimeOffset.UtcNow.AddHours(-hoursOld);
    
    var result = await client.PurgeAllInstancesAsync(
        new PurgeInstancesFilter
        {
            CreatedFrom = DateTimeOffset.MinValue,
            CreatedTo = cutoff,
            Statuses = new[] 
            { 
                OrchestrationRuntimeStatus.Completed,
                OrchestrationRuntimeStatus.Failed,
                OrchestrationRuntimeStatus.Terminated
            }
        });

    return new OkObjectResult(new
    {
        message = $"Purged orchestrations older than {hoursOld} hours",
        purgedCount = result.PurgedInstanceCount
    });
}
```

**Important:** Durable Functions store state in Azure Storage. Without cleanup, your storage costs will grow indefinitely. Schedule the purge endpoint to run daily via a Timer Trigger or Azure Logic Apps.

---

## Critical Rules for Orchestrators

Orchestrator functions have special requirements due to their **replay architecture**. The runtime may replay your orchestrator code multiple times, so you must follow these rules:

### ❌ DON'T: Use Non-Deterministic Operations

```csharp
// ❌ WRONG - Different value on replay
var timestamp = DateTime.Now;
var randomValue = Random.Shared.Next();
var newGuid = Guid.NewGuid();

// ✅ CORRECT - Deterministic
var timestamp = context.CurrentUtcDateTime;
var newGuid = context.NewGuid();
```

### ❌ DON'T: Perform I/O Operations

```csharp
// ❌ WRONG - I/O in orchestrator
var data = await httpClient.GetAsync("https://api.example.com");
var file = File.ReadAllText("config.json");

// ✅ CORRECT - I/O in activities
var data = await context.CallActivityAsync<Data>("FetchDataActivity", url);
```

### ❌ DON'T: Use Regular Logging

```csharp
// ❌ WRONG - Logs duplicate messages on replay
_logger.LogInformation("Processing started");

// ✅ CORRECT - Replay-safe logging
var logger = context.CreateReplaySafeLogger<MyClass>();
logger.LogInformation("Processing started");
```

### ❌ DON'T: Use Infinite Loops

```csharp
// ❌ WRONG - Orchestrator never completes
while (true)
{
    await context.CallActivityAsync("ProcessActivity", data);
}

// ✅ CORRECT - Bounded loops
foreach (var item in items)
{
    await context.CallActivityAsync("ProcessActivity", item);
}
```

---

## Configuration and Tuning

### Key Configuration Parameters

```csharp
// How many records per sub-orchestrator?
// - Too low: Many orchestrators, overhead
// - Too high: Memory pressure, long checkpoints
const int RECORDS_PER_SUB_ORCHESTRATOR = 1000;  // Sweet spot for most cases

// How many sub-orchestrators run concurrently?
// - Balance: Overall throughput vs resource consumption
const int MAX_CONCURRENT_SUB_ORCHESTRATORS = 5;

// How many records process in parallel within a sub-orchestrator?
// - Match your downstream API's rate limits
const int PARALLEL_DEGREE = 5;
```

### Calculating Your Concurrency

With the above settings:
- Maximum concurrent API calls = `MAX_CONCURRENT_SUB_ORCHESTRATORS × PARALLEL_DEGREE × 2`
- = 5 × 5 × 2 (GET + PUT) = **50 concurrent API calls**

Adjust based on:
- Your API's rate limits
- Azure Function plan limits
- Expected processing time per record

### host.json Configuration

```json
{
    "version": "2.0",
    "extensions": {
        "durableTask": {
            "maxConcurrentActivityFunctions": 10,
            "maxConcurrentOrchestratorFunctions": 5
        }
    },
    "logging": {
        "logLevel": {
            "DurableTask.AzureStorage": "Warning",
            "DurableTask.Core": "Warning"
        }
    }
}
```

---

## Error Handling and Resilience

### Built-in Retry Policies

```csharp
// Add retry policy to activity calls
var retryOptions = new TaskOptions(
    new TaskRetryOptions(
        firstRetryInterval: TimeSpan.FromSeconds(5),
        maxNumberOfAttempts: 3)
    {
        BackoffCoefficient = 2.0,
        MaxRetryInterval = TimeSpan.FromMinutes(1)
    });

var result = await context.CallActivityAsync<ParticipantDetails?>(
    nameof(GetParticipantDetailsActivity),
    participantId,
    retryOptions);
```

### Collecting Failed Records for Reprocessing

```csharp
// In your summary, collect failed IDs
FailedParticipantIds = allResults
    .Where(r => !r.Success)
    .Select(r => r.ParticipantId)
    .ToList()
```

### Creating a Reprocess Endpoint

```csharp
[Function("ReprocessFailedRecords")]
public async Task<HttpResponseData> ReprocessFailedRecords(
    [HttpTrigger(AuthorizationLevel.Anonymous, "post")] HttpRequestData req,
    [DurableClient] DurableTaskClient client)
{
    var failedIds = await req.ReadFromJsonAsync<List<string>>();
    
    // Convert IDs back to records and restart orchestration
    var records = failedIds.Select(id => new ParticipantRecord 
    { 
        ParticipantId = id 
    }).ToList();

    string instanceId = await client.ScheduleNewOrchestrationInstanceAsync(
        nameof(MainOrchestrator),
        records);

    return await client.CreateCheckStatusResponseAsync(req, instanceId);
}
```

---

## Running Locally

### Prerequisites

1. **.NET 8.0 SDK**
2. **Azure Functions Core Tools v4**
3. **Azurite** (Azure Storage Emulator)

### Start Azurite

```powershell
# Using npm
npm install -g azurite
azurite --silent --location c:\azurite

# Or using Docker
docker run -p 10000:10000 -p 10001:10001 -p 10002:10002 mcr.microsoft.com/azure-storage/azurite
```

### Configure local.settings.json

```json
{
    "IsEncrypted": false,
    "Values": {
        "AzureWebJobsStorage": "UseDevelopmentStorage=true",
        "FUNCTIONS_WORKER_RUNTIME": "dotnet-isolated"
    }
}
```

### Run the Function App

```powershell
cd DurableFunctionPoc
dotnet build
func start
```

### Test the Endpoint

```powershell
# Create test data
$records = @(
    @{ ParticipantId = "P001"; Name = "John Doe"; Email = "john@example.com" },
    @{ ParticipantId = "P002"; Name = "Jane Smith"; Email = "jane@example.com" }
) | ConvertTo-Json

# Start processing
Invoke-RestMethod -Uri "http://localhost:7071/api/StartParticipantProcessing" `
    -Method Post `
    -Body $records `
    -ContentType "application/json"
```

---

## Deploying to Azure

### Create Required Resources

```bash
# Create resource group
az group create --name rg-durable-demo --location eastus

# Create storage account (required for Durable Functions)
az storage account create \
    --name stdurabledemo \
    --resource-group rg-durable-demo \
    --sku Standard_LRS

# Create Function App
az functionapp create \
    --name func-durable-demo \
    --resource-group rg-durable-demo \
    --storage-account stdurabledemo \
    --consumption-plan-location eastus \
    --runtime dotnet-isolated \
    --runtime-version 8 \
    --functions-version 4
```

### Deploy

```bash
func azure functionapp publish func-durable-demo
```

---

## Monitoring in Production

### Azure Portal

Navigate to your Function App → **Monitor** → **Orchestrations** to see:
- Running instances
- Completed instances
- Failed instances
- Instance history and replay

### Application Insights

Enable Application Insights for:
- End-to-end tracing
- Performance metrics
- Failure analysis
- Custom dashboards

### Custom Alerts

Set up alerts for:
- High failure rates
- Long-running orchestrations
- Storage account throttling

---

## Conclusion

Azure Durable Functions provide a powerful framework for building scalable, fault-tolerant batch processing systems. The hierarchical orchestration pattern—Main Orchestrator → Sub-Orchestrators → Activities—gives you fine-grained control over parallelism while maintaining clean, maintainable code.

**Key Takeaways:**

✅ **Use hierarchical orchestration** for large datasets to manage complexity and enable controlled concurrency

✅ **Fan-out/Fan-in** is your friend for parallel processing with bounded resource usage

✅ **Follow orchestrator rules** strictly—determinism is not optional

✅ **Design for failure**—collect failed records, enable reprocessing, implement retries

✅ **Monitor and maintain**—purge old instances, track performance, set up alerts

The pattern I've shared has been tested in production with datasets ranging from thousands to hundreds of thousands of records. It scales elegantly, recovers gracefully from failures, and keeps your downstream systems happy.

---

**Have you implemented batch processing with Durable Functions? What patterns have worked for you? I'd love to hear about your experiences in the comments!**

---

*#Azure #AzureFunctions #DurableFunctions #CloudComputing #DotNet #CSharp #BatchProcessing #Serverless #SoftwareArchitecture #DistributedSystems #CloudArchitecture #Microsoft #TechBlog*
