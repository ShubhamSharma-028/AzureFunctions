# Durable Function POC - Participant Processing

A proof-of-concept Azure Durable Function for processing large volumes of participant records using hierarchical orchestration with controlled parallelism.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           HTTP TRIGGER                                       │
│                                                                              │
│  Function: StartParticipantProcessing                                        │
│  Endpoint: POST /api/StartParticipantProcessing                              │
│  Action:   Receives request, generates/parses records, starts orchestration  │
└─────────────────────────────────────┬───────────────────────────────────────┘
                                      │ ScheduleNewOrchestrationInstanceAsync()
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         MAIN ORCHESTRATOR                                    │
│                                                                              │
│  Function: MainOrchestrator                                                  │
│  Input:    List<ParticipantRecord> (80K records)                             │
│  Output:   ProcessingSummary                                                 │
│                                                                              │
│  Logic:                                                                      │
│    1. Split records into batches of 1,000 (creates 80 SubOrchestratorInput)  │
│    2. Loop: Take 5 batches at a time                                         │
│    3. Fan-out: CallSubOrchestratorAsync() for each batch                     │
│    4. Fan-in:  Task.WhenAll() - wait for 5 sub-orchestrators                 │
│    5. Repeat until all batches complete                                      │
│    6. Compile ProcessingSummary with success/failure counts                  │
└─────────────────────────────────────┬───────────────────────────────────────┘
                                      │ CallSubOrchestratorAsync()
              ┌───────────────────────┼───────────────────────┐
              │                       │                       │
              ▼                       ▼                       ▼
┌─────────────────────┐ ┌─────────────────────┐ ┌─────────────────────┐
│  SUB-ORCHESTRATOR   │ │  SUB-ORCHESTRATOR   │ │  SUB-ORCHESTRATOR   │
│      Batch #1       │ │      Batch #2       │ │      Batch #N       │
│  (1,000 records)    │ │  (1,000 records)    │ │  (1,000 records)    │
│                     │ │                     │ │                     │
│ Function:           │ │ Function:           │ │ Function:           │
│   SubOrchestrator   │ │   SubOrchestrator   │ │   SubOrchestrator   │
│                     │ │                     │ │                     │
│ Input:              │ │ Input:              │ │ Input:              │
│  SubOrchestratorInp │ │  SubOrchestratorInp │ │  SubOrchestratorInp │
│  - Records (1000)   │ │  - Records (1000)   │ │  - Records (1000)   │
│  - BatchNumber      │ │  - BatchNumber      │ │  - BatchNumber      │
│  - ParallelismDeg   │ │  - ParallelismDeg   │ │  - ParallelismDeg   │
│                     │ │                     │ │                     │
│ Output:             │ │ Output:             │ │ Output:             │
│  List<Processing    │ │  List<Processing    │ │  List<Processing    │
│       Result>       │ │       Result>       │ │       Result>       │
└──────────┬──────────┘ └──────────┬──────────┘ └──────────┬──────────┘
           │                       │                       │
           ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                    FAN-OUT: 5 PARALLEL RECORDS                               │
│                                                                              │
│  Logic per SubOrchestrator:                                                  │
│    1. Chunk records into groups of 5 (ParallelismDegree)                     │
│    2. For each chunk: Create async lambda for each record                    │
│    3. Fan-out: All 5 lambdas start in parallel                               │
│    4. Fan-in: Task.WhenAll() - wait for chunk to complete                    │
│    5. Repeat for next chunk                                                  │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐              │
│  │    Record 1     │  │    Record 2     │  │    Record 5     │              │
│  │                 │  │                 │  │                 │              │
│  │ GET Activity    │  │ GET Activity    │  │ GET Activity    │   PARALLEL   │
│  │ ───────────────►│  │ ───────────────►│  │ ───────────────►│   (async)    │
│  │ GetParticipant  │  │ GetParticipant  │  │ GetParticipant  │              │
│  │ DetailsActivity │  │ DetailsActivity │  │ DetailsActivity │              │
│  │                 │  │                 │  │                 │              │
│  │       │         │  │       │         │  │       │         │              │
│  │       ▼         │  │       ▼         │  │       ▼         │              │
│  │                 │  │                 │  │                 │              │
│  │ PUT Activity    │  │ PUT Activity    │  │ PUT Activity    │   PARALLEL   │
│  │ ───────────────►│  │ ───────────────►│  │ ───────────────►│   (async)    │
│  │ MapAndUpdate    │  │ MapAndUpdate    │  │ MapAndUpdate    │              │
│  │ Participant     │  │ Participant     │  │ Participant     │              │
│  │ Activity        │  │ Activity        │  │ Activity        │              │
│  │                 │  │                 │  │                 │              │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘              │
│                                                                              │
│  CallActivityAsync() calls:                                                  │
│    • GetParticipantDetailsActivity(participantId) → ParticipantDetails       │
│    • MapAndUpdateParticipantActivity(details) → bool (success)               │
│                                                                              │
│  Each record: GET → PUT runs SEQUENTIALLY (await in lambda)                  │
│  Multiple records: Run IN PARALLEL (5 concurrent lambdas)                    │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Method Reference

| Layer | Function Name | Input | Output | Description |
|-------|---------------|-------|--------|-------------|
| HTTP Trigger | `StartParticipantProcessing` | `HttpRequestData` + JSON body | Check status response | Entry point, starts orchestration |
| Main Orchestrator | `MainOrchestrator` | `List<ParticipantRecord>` | `ProcessingSummary` | Splits records, manages sub-orchestrators |
| Sub-Orchestrator | `SubOrchestrator` | `SubOrchestratorInput` | `List<ParticipantProcessingResult>` | Processes batch with fan-out parallelism |
| Activity (GET) | `GetParticipantDetailsActivity` | `string` (participantId) | `ParticipantDetails?` | Fetches participant details from API |
| Activity (PUT) | `MapAndUpdateParticipantActivity` | `ParticipantDetails` | `bool` | Maps DTO and updates via API |

## Key Features

- **Hierarchical Orchestration**: Main orchestrator delegates to sub-orchestrators for scalability
- **Controlled Concurrency**: Limits concurrent sub-orchestrators to prevent resource exhaustion
- **Fan-out/Fan-in Pattern**: Parallel processing within each sub-orchestrator
- **Sequential GET→PUT per Record**: Each record completes its GET before starting PUT
- **Parallel Records**: Multiple records process simultaneously within fan-out degree
- **Fault Tolerance**: Built-in retry and error handling via Durable Functions framework
- **Progress Tracking**: Detailed logging and status endpoints

## Configuration

### Production Configuration (`ParticipantProcessing.cs`)

| Parameter | Value | Description |
|-----------|-------|-------------|
| `RECORDS_PER_SUB_ORCHESTRATOR` | 1,000 | Records per sub-orchestrator batch |
| `MAX_CONCURRENT_SUB_ORCHESTRATORS` | 5 | Sub-orchestrators running in parallel |
| `PARALLEL_DEGREE` | 5 | Records processed in parallel (fan-out) |

**For 80,000 records:**
- Creates 80 sub-orchestrators (80K ÷ 1K)
- Runs in 16 rounds (80 ÷ 5 concurrent)
- Each sub-orchestrator processes 200 chunks (1K ÷ 5 parallel)

### Test Configuration (`ParticipantProcessingTest.cs`)

| Parameter | Value | Description |
|-----------|-------|-------------|
| `TEST_TOTAL_RECORDS` | 100 | Total test records |
| `TEST_RECORDS_PER_SUB_ORCHESTRATOR` | 10 | Records per sub-orchestrator |
| `TEST_MAX_CONCURRENT_SUB_ORCHESTRATORS` | 2 | Concurrent sub-orchestrators |
| `TEST_PARALLEL_DEGREE` | 5 | Parallel records (fan-out) |

**For 100 test records:**
- Creates 10 sub-orchestrators (100 ÷ 10)
- Runs in 5 rounds (10 ÷ 2 concurrent)
- Each sub-orchestrator processes 2 chunks (10 ÷ 5 parallel)

## Processing Flow

### Per Record Flow (Sequential)
```
Record → GET Activity (fetch details) → PUT Activity (update) → Result
```

### Per Chunk Flow (Parallel)
```
Chunk of 5 Records:
  ├── Record 1: GET → PUT  ──┐
  ├── Record 2: GET → PUT  ──┤
  ├── Record 3: GET → PUT  ──┼── All 5 run in PARALLEL
  ├── Record 4: GET → PUT  ──┤
  └── Record 5: GET → PUT  ──┘
                             │
                             ▼
                    Wait for all to complete
                             │
                             ▼
                    Process next chunk
```

## API Endpoints

### Production Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/StartParticipantProcessing` | POST | Start processing with records in body |
| `/api/StartParticipantProcessingTest?count=1000` | GET | Start with mock records |
| `/api/GetParticipantProcessingStatus?instanceId=xxx` | GET | Get orchestration status |
| `/api/PurgeCompletedOrchestrations?hoursOld=24` | DELETE | Cleanup old orchestrations |

### Test Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/RunParticipantProcessingTest` | GET | Run test with 100 records and file logging |
| `/api/GetTestStatus?instanceId=xxx` | GET | Get test orchestration status |

## Running the Tests

### Prerequisites

1. **Azure Functions Core Tools** installed
2. **Azurite** (local storage emulator) running
3. .NET 8.0 SDK

### Start Azurite

```powershell
azurite --silent --location C:\Users\<user>\AppData\Local\.vstools\azurite
```

### Run the Function App

```powershell
cd DurableFunctionPoc
dotnet build
func start
```

### Trigger the Test

```powershell
Invoke-RestMethod -Uri "http://localhost:7071/api/RunParticipantProcessingTest"
```

### Check Status

```powershell
Invoke-RestMethod -Uri "http://localhost:7071/api/GetTestStatus?instanceId=<instance-id>"
```

## Test Results

### Test Run: January 16, 2026

**Configuration:**
- Total Records: 100
- Records per Sub-Orchestrator: 10
- Max Concurrent Sub-Orchestrators: 2
- Parallel Degree: 5

**Results:**
| Metric | Value |
|--------|-------|
| Total Records | 100 |
| Success | 96 |
| Failed | 4 (simulated 5% failure rate) |
| Duration | 22.24 seconds |
| Failed IDs | TEST-P0025, TEST-P0037, TEST-P0044, TEST-P0078 |

**Execution Flow:**
```
Round 1: Sub-Orchestrators #1 + #2 (20 records) → Completed
Round 2: Sub-Orchestrators #3 + #4 (20 records) → Completed
Round 3: Sub-Orchestrators #5 + #6 (20 records) → Completed
Round 4: Sub-Orchestrators #7 + #8 (20 records) → Completed
Round 5: Sub-Orchestrators #9 + #10 (20 records) → Completed
```

### Sample Log Output (Sub-Orchestrator #1, Chunk 1)

```
[17:40:05.830]     ├── Chunk 1: Fan-out 5 parallel tasks (GET→PUT per record)
[17:40:05.976]     │   IDs: TEST-P0001, TEST-P0002, TEST-P0003, TEST-P0004, TEST-P0005

[17:40:06.118]         → GET Activity: TEST-P0001
[17:40:06.176]         ✓ GET Activity completed: TEST-P0001
[17:40:06.472]         → PUT Activity: TEST-P0001
[17:40:06.535]         ✓ PUT Activity completed: TEST-P0001

[17:40:06.175]         → GET Activity: TEST-P0002
[17:40:06.236]         ✓ GET Activity completed: TEST-P0002
[17:40:06.490]         → PUT Activity: TEST-P0002
[17:40:06.550]         ✓ PUT Activity completed: TEST-P0002

[17:40:06.208]         → GET Activity: TEST-P0003
[17:40:06.254]         ✓ GET Activity completed: TEST-P0003
[17:40:06.695]         → PUT Activity: TEST-P0003
[17:40:06.758]         ✓ PUT Activity completed: TEST-P0003

[17:40:06.236]         → GET Activity: TEST-P0004
[17:40:06.287]         ✓ GET Activity completed: TEST-P0004
[17:40:06.723]         → PUT Activity: TEST-P0004
[17:40:06.774]         ✓ PUT Activity completed: TEST-P0004

[17:40:06.197]         → GET Activity: TEST-P0005
[17:40:06.251]         ✓ GET Activity completed: TEST-P0005
[17:40:06.714]         → PUT Activity: TEST-P0005
[17:40:06.769]         ✓ PUT Activity completed: TEST-P0005

[17:40:07.060]     │   ✓ Chunk 1 completed: 5 success, 0 failed
```

**Key Observations:**
1. **GET→PUT Sequential per Record**: Each record completes GET before starting PUT
2. **Parallel Execution**: All 5 records process concurrently (note overlapping timestamps)
3. **Two Sub-Orchestrators Concurrent**: #1 and #2 run simultaneously in Round 1

## Project Structure

```
DurableFunctionPoc/
├── Program.cs                      # DI setup, HttpClientFactory registration
├── Function1.cs                    # Sample hello orchestration
├── ParticipantProcessing.cs        # Production orchestration (80K records)
├── ParticipantProcessingTest.cs    # Test orchestration (100 records with logging)
├── Models.cs                       # Data models (ParticipantRecord, etc.)
├── host.json                       # Azure Functions host configuration
├── local.settings.json             # Local development settings
└── DurableFunction_Test_*.log      # Test execution logs
```

## Data Models

```csharp
// Input record
public class ParticipantRecord
{
    public string ParticipantId { get; set; }
    public string Name { get; set; }
    public string Email { get; set; }
}

// GET Activity output
public class ParticipantDetails
{
    public string ParticipantId { get; set; }
    public string FullName { get; set; }
    public string Email { get; set; }
    public string Phone { get; set; }
    public string Address { get; set; }
    public DateTime DateOfBirth { get; set; }
}

// PUT Activity input
public class ParticipantUpdateDto
{
    public string ParticipantId { get; set; }
    public string ProcessedName { get; set; }
    public string NormalizedEmail { get; set; }
    public string FormattedPhone { get; set; }
    public string FormattedAddress { get; set; }
    public DateTime ProcessedAt { get; set; }
    public string Status { get; set; }
}

// Processing result
public class ParticipantProcessingResult
{
    public string ParticipantId { get; set; }
    public bool Success { get; set; }
    public string? ErrorMessage { get; set; }
    public DateTime ProcessedAt { get; set; }
}

// Final summary
public class ProcessingSummary
{
    public int TotalRecords { get; set; }
    public int SuccessCount { get; set; }
    public int FailureCount { get; set; }
    public TimeSpan Duration { get; set; }
    public List<string> FailedParticipantIds { get; set; }
}
```

## Customization

### Replace Mock API Calls

In `ParticipantProcessing.cs`, replace the mock implementations:

**GET Activity:**
```csharp
// Replace this:
await Task.Delay(50);
var details = new ParticipantDetails { ... };

// With actual API call:
var client = _httpClientFactory.CreateClient("ParticipantApi");
var response = await client.GetAsync($"/api/participants/{participantId}");
response.EnsureSuccessStatusCode();
return await response.Content.ReadFromJsonAsync<ParticipantDetails>();
```

**PUT Activity:**
```csharp
// Replace this:
await Task.Delay(50);
var success = Random.Shared.NextDouble() > 0.01;

// With actual API call:
var client = _httpClientFactory.CreateClient("ParticipantApi");
var response = await client.PutAsJsonAsync($"/api/participants/{updateDto.ParticipantId}", updateDto);
return response.IsSuccessStatusCode;
```

### Configure HttpClient

In `Program.cs`:
```csharp
builder.Services.AddHttpClient("ParticipantApi", client =>
{
    client.BaseAddress = new Uri("https://your-api.example.com");
    client.DefaultRequestHeaders.Add("Authorization", "Bearer <token>");
    client.Timeout = TimeSpan.FromSeconds(30);
});
```

## Performance Tuning

| Parameter | Impact | Recommendation |
|-----------|--------|----------------|
| `RECORDS_PER_SUB_ORCHESTRATOR` | Memory per orchestrator | 500-2000 based on record size |
| `MAX_CONCURRENT_SUB_ORCHESTRATORS` | Overall throughput | 5-10 based on API rate limits |
| `PARALLEL_DEGREE` | Fan-out parallelism | 5-10 based on API capacity |

## Error Handling

- **Activity Failures**: Captured in `ParticipantProcessingResult.ErrorMessage`
- **Retries**: Configure in `host.json` using Durable Functions retry policies
- **Failed Records**: Collected in `ProcessingSummary.FailedParticipantIds`

## License

MIT
