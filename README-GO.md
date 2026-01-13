# kafkatop - Go Implementation

## Overview

kafkatop is a real-time monitoring tool for Apache Kafka that displays consumer lag and event rates in a clean, top-like interface. Version 2.x is a complete Go rewrite of the original Python implementation (v1.x), providing feature-parity with additional features and better compatibility.

## Key Benefits of Go Implementation

- **Static binaries** with no external dependencies
- **No CGO dependencies** (pure Go Kafka clients: kafka-go + franz-go, no librdkafka)
- **Compatible with older systems** like CentOS 7
- **Better performance** through parallel API calls and efficient concurrency
- **No Python/PEX distribution issues**

## Architecture Overview

This section provides visual diagrams to help you understand kafkatop's architecture and how components interact. The diagrams use Mermaid syntax and will render on GitHub and most modern markdown viewers.

### High-Level Component Diagram

Shows the layered architecture: UI Layer → Core Logic → Kafka Integration → Kafka Cluster.

```mermaid
flowchart TB
    subgraph User["User Interface Layer"]
        CLI[CLI Arguments<br/>Cobra]
        TUI[Interactive TUI<br/>Bubble Tea]
        TEXT[Plain Text Output]
        JSON[JSON Output]
    end

    subgraph Core["Core Logic Layer"]
        LAG[Lag Calculator<br/>internal/kafka/lag.go]
        CALC[Statistics Engine<br/>Min/Max/Mean/Median/PAR/Cv]
        TYPES[Data Structures<br/>internal/types]
    end

    subgraph Kafka["Kafka Integration Layer"]
        ADMIN[Admin Client<br/>internal/kafka/admin.go]

        subgraph Clients["Client Libraries"]
            KG[kafka-go<br/>Primary Client]
            FG[franz-go<br/>Config Client]
        end
    end

    subgraph Cluster["Kafka Cluster"]
        BROKERS[Brokers]
        TOPICS[Topics]
        GROUPS[Consumer Groups]
        OFFSETS[Offsets]
    end

    CLI --> LAG
    LAG --> ADMIN
    ADMIN --> KG
    ADMIN --> FG
    KG --> CLUSTER
    FG --> CLUSTER
    LAG --> CALC
    CALC --> TYPES
    TYPES --> TUI
    TYPES --> TEXT
    TYPES --> JSON

    style KG fill:#4A90E2
    style FG fill:#7B68EE
    style LAG fill:#50C878
    style ADMIN fill:#50C878
```

### Data Flow Architecture

Sequence diagram showing how data flows through the system during each polling cycle. Notice the parallel offset fetching for performance.

```mermaid
sequenceDiagram
    participant User
    participant Main
    participant LagCalc as Lag Calculator
    participant Admin as Admin Client
    participant KafkaGo as kafka-go
    participant FranzGo as franz-go
    participant Kafka as Kafka Cluster
    participant UI as UI Layer

    User->>Main: Start kafkatop<br/>--kafka-broker X
    Main->>Admin: NewAdminClient()
    Admin->>KafkaGo: Create shared client
    Admin->>FranzGo: Create admin client

    loop Every Poll Period (default: 5s)
        Main->>LagCalc: CalculateLag()

        LagCalc->>Admin: ListConsumerGroups()
        Admin->>KafkaGo: ListGroups()
        KafkaGo->>Kafka: ListGroups API
        Kafka-->>KafkaGo: Group list
        KafkaGo-->>Admin: Consumer groups

        LagCalc->>Admin: DescribeConsumerGroups()
        Admin->>KafkaGo: DescribeGroups()
        KafkaGo->>Kafka: DescribeGroups API
        Kafka-->>KafkaGo: Group states

        par Parallel Offset Fetching
            LagCalc->>Admin: ListConsumerGroupOffsets()
            Admin->>KafkaGo: OffsetFetch()
            KafkaGo->>Kafka: OffsetFetch API
            Kafka-->>KafkaGo: Committed offsets
        and
            LagCalc->>Admin: ListTopicOffsets()
            Admin->>KafkaGo: ListOffsets()
            KafkaGo->>Kafka: ListOffsets API
            Kafka-->>KafkaGo: Latest offsets
        and
            LagCalc->>Admin: GetTopicMetadata()
            Admin->>FranzGo: DescribeTopicConfigs()
            FranzGo->>Kafka: DescribeConfigs API
            Kafka-->>FranzGo: Topic configs
        end

        LagCalc->>LagCalc: Calculate lag = latest - committed
        LagCalc->>LagCalc: Calculate rates (events/sec)
        LagCalc->>LagCalc: Calculate statistics<br/>(PAR, Cv, ETA)

        LagCalc-->>UI: KafkaData (with metrics)
        UI-->>User: Display/Export results
    end
```

### Kafka Client Responsibility Map

Visual map showing which Kafka client library (kafka-go vs franz-go) handles each type of operation.

```mermaid
graph LR
    subgraph Operations["Kafka Operations"]
        CG[Consumer Groups<br/>List & Describe]
        OFF[Offset Management<br/>Fetch & List]
        META[Metadata<br/>Topics & Partitions]
        CLUS[Cluster Info<br/>Brokers & Controller]
        CONF[Topic Configs<br/>Retention, etc.]
        NET[Custom Networking<br/>DNS, Port Forward]
    end

    subgraph KafkaGo["kafka-go Library"]
        KG_API[Client API]
        KG_CONN[Connection API]
        KG_TRANS[Transport Layer]
    end

    subgraph FranzGo["franz-go Library"]
        FG_KADM[kadm Admin Client]
    end

    CG --> KG_API
    OFF --> KG_API
    META --> KG_API
    META --> KG_CONN
    CLUS --> KG_CONN
    NET --> KG_TRANS
    CONF --> FG_KADM

    style KG_API fill:#4A90E2
    style KG_CONN fill:#4A90E2
    style KG_TRANS fill:#4A90E2
    style FG_KADM fill:#7B68EE
```

### Component Interaction Details

Detailed view of how files and structs within each package interact. Follow the arrows to understand dependencies.

```mermaid
graph TB
    subgraph main["main.go - Entry Point"]
        M1[Parse CLI args]
        M2[Create AdminClient]
        M3[Start UI loop]
    end

    subgraph admin["internal/kafka/admin.go"]
        A1[AdminClient struct]
        A2[kafka.Client shared]
        A3[kafka.Conn direct]
        A4[franz kadm.Client]
        A5[Custom DNS Resolver]
        A6[Custom Dialer]

        A1 --> A2
        A1 --> A3
        A1 --> A4
        A1 --> A5
        A1 --> A6
    end

    subgraph lag["internal/kafka/lag.go"]
        L1[CalculateLag]
        L2[Parallel Workers]
        L3[Rate Calculator]
        L4[Statistics<br/>PAR/Cv/ETA]
    end

    subgraph types["internal/types/types.go"]
        T1[ConsumerGroup]
        T2[TopicInfo]
        T3[LagStats]
        T4[KafkaData]
    end

    subgraph ui["internal/ui/"]
        U1[rich.go<br/>Bubble Tea TUI]
        U2[text.go<br/>Plain Output]
        U3[json.go<br/>JSON Output]
        U4[summary.go<br/>Shared Logic]
    end

    M1 --> M2
    M2 --> A1
    M3 --> L1
    L1 --> A1
    L1 --> L2
    L2 --> L3
    L3 --> L4
    L4 --> T4
    T4 --> U1
    T4 --> U2
    T4 --> U3
    U1 --> U4
    U2 --> U4
    U3 --> U4

    style M2 fill:#FFD700
    style A1 fill:#50C878
    style L1 fill:#50C878
    style T4 fill:#FF6B6B
    style U1 fill:#4ECDC4
```

### Quick Navigation Guide

**For new contributors, start here:**

1. **Understanding the overall flow**: Start with the **High-Level Component Diagram** to see the layers
2. **Understanding execution**: Check the **Data Flow Architecture** to see what happens when kafkatop runs
3. **Understanding library usage**: Review the **Kafka Client Responsibility Map** to see kafka-go vs franz-go division
4. **Understanding implementation**: Dive into **Component Interaction Details** to see file-level structure

**Key files to read in order:**
1. `main.go` - Entry point and CLI setup
2. `internal/kafka/admin.go` - Kafka client wrapper (most important file)
3. `internal/kafka/lag.go` - Lag calculation logic
4. `internal/types/types.go` - Data structures
5. `internal/ui/rich.go` - Interactive TUI implementation

**Color coding in diagrams:**
- 🔵 Blue: kafka-go components
- 🟣 Purple: franz-go components
- 🟢 Green: Core business logic
- 🔴 Red: Data structures
- 🟦 Cyan: UI layer
- 🟡 Gold: Entry points

## Directory Structure

```
go/
├── main.go                          # Application entry point
├── go.mod                           # Go module definition and dependencies
├── go.sum                           # Dependency checksums
├── README.md                        # Go-specific documentation
├── SECURITY_AUDIT.md               # Security audit documentation
└── internal/
    ├── kafka/
    │   ├── admin.go                # Kafka admin operations
    │   └── lag.go                  # Consumer lag calculation logic
    ├── types/
    │   └── types.go                # Common type definitions
    └── ui/
        ├── rich.go                 # Rich TUI (terminal UI) implementation
        ├── text.go                 # Plain text output mode
        ├── json.go                 # JSON output formatter
        └── summary.go              # Summary display logic
```

## Go Dependencies

### Module Information
- **Module**: `github.com/sivann/kafkatop`
- **Go Version**: 1.25.5

### Direct Dependencies

#### Kafka Clients
- **`github.com/segmentio/kafka-go` v0.4.49**
  - **Primary Kafka client library** for most operations
  - No CGO dependencies (pure Go implementation)
  - Handles consumer groups, offsets, metadata, and cluster operations
  - Used for: ListGroups, DescribeGroups, OffsetFetch, Metadata, ListOffsets, ReadPartitions, Brokers, Controller

- **`github.com/twmb/franz-go` v1.20.1**
  - Supplementary Kafka client library
  - No CGO dependencies (pure Go implementation)
  - Used specifically for topic configuration operations

- **`github.com/twmb/franz-go/pkg/kadm` v1.17.1**
  - Kafka admin operations library
  - Built on top of franz-go
  - Used specifically for DescribeTopicConfigs API (topic configuration queries)

#### Terminal UI (TUI) Framework
- **`github.com/charmbracelet/bubbletea` v1.3.10**
  - The Elm Architecture-inspired TUI framework
  - Handles event loop, rendering, and user input

- **`github.com/charmbracelet/bubbles` v0.21.0**
  - Reusable TUI components (list, viewport, etc.)
  - Built on top of bubbletea

## Package Organization

### `/internal/kafka`
Kafka-specific functionality:
- **admin.go**: Broker connections, metadata fetching, topic/consumer group management (uses both kafka-go and franz-go)
- **lag.go**: Consumer lag calculation, offset tracking, rate calculations

### `/internal/types`
Shared type definitions used across packages:
- Data structures for consumer groups, topics, partitions
- Metrics types (lag, rates, ETA calculations)
- Configuration structures

### `/internal/ui`
User interface implementations:
- **rich.go**: Interactive TUI with bubbles/bubbletea (default mode)
- **text.go**: Plain text output (--text flag)
- **json.go**: JSON output formatter (--summary-json flag)
- **summary.go**: Summary display logic

## Kafka Client Library Usage

kafkatop uses two pure Go Kafka client libraries that work together. Both have zero CGO dependencies, enabling fully static binaries.

### kafka-go (Primary Client)

**Location**: `internal/kafka/admin.go`

The segmentio/kafka-go library handles all core Kafka operations:

#### Consumer Group Operations
- `kafka.Client.ListGroups()` - Lists all consumer groups in the cluster
- `kafka.Client.DescribeGroups()` - Gets consumer group state, members, and metadata
- `kafka.Client.OffsetFetch()` - Fetches committed offsets for consumer groups

#### Topic & Partition Operations
- `kafka.Client.Metadata()` - Gets topic metadata, partitions, and broker information
- `kafka.Client.ListOffsets()` - Gets latest offsets for topic partitions (batch API)
- `kafka.Conn.ReadPartitions()` - Reads detailed partition metadata for specific topics

#### Cluster Operations
- `kafka.Dial()` / `kafka.DialLeader()` - Establishes broker connections
- `kafka.Conn.Brokers()` - Lists all Kafka brokers in the cluster
- `kafka.Conn.Controller()` - Gets controller broker information

#### Advanced Features
- **Custom DNS Resolution**: Implements `BrokerResolver` interface for hostname-to-IP mappings
- **Port Forwarding Support**: Custom dialer redirects all connections to a single broker (useful for kubectl port-forward scenarios)
- **Connection Pooling**: Thread-safe client sharing for parallel operations

### franz-go (Supplementary Client)

**Location**: `internal/kafka/admin.go` (lines 779-811)

The franz-go library is used exclusively for topic configuration queries:

- `kadm.Client.DescribeTopicConfigs()` - Fetches topic configuration settings

**Why franz-go for configs?** The kafka-go library doesn't provide a high-level API for the DescribeConfigs Kafka protocol. franz-go's kadm admin client has excellent support for configuration management.

### Division of Responsibilities

| Operation Type | Library | Reason |
|----------------|---------|--------|
| Consumer Groups | kafka-go | Full-featured consumer group API |
| Offsets (committed/latest) | kafka-go | Excellent offset fetch APIs |
| Topic Metadata | kafka-go | Simple, efficient metadata API |
| Broker/Cluster Info | kafka-go | Low-level connection primitives |
| Topic Configurations | franz-go | Best-in-class config management API |
| Custom Networking | kafka-go | Flexible dialer and resolver interfaces |

Both libraries are pure Go with no CGO, ensuring kafkatop can be compiled as a fully static binary that runs on older systems like CentOS 7.

## Building

### Requirements
- Go 1.21+ (recommended 1.25+)

### Makefile Targets
```bash
make go-build          # Build Go binary (static, no CGO)
make go-install        # Install Go dependencies
make go-clean          # Clean Go artifacts
make go-test           # Run Go tests
make all               # Build Go version (default)
```

### Cross-Platform Building
```bash
GOOS=linux GOARCH=amd64 make go-build    # Linux
GOOS=darwin GOARCH=amd64 make go-build   # macOS Intel
GOOS=darwin GOARCH=arm64 make go-build   # macOS Apple Silicon
GOOS=windows GOARCH=amd64 make go-build  # Windows
```

### Binary Characteristics
- **Fully static**: No external dependencies required
- **No CGO**: Can run on older libc systems
- **Portable**: Single binary distribution
- **Old OS support**: Works on EOL systems like CentOS 7

## Key Features Implemented in Go

1. **Real-time Monitoring**: Event consumption/production rates
2. **Consumer Lag & ETA**: Time to catch up calculations
3. **Interactive TUI**: Keyboard shortcuts, sorting, filtering
4. **Partition Details**: Per-partition metrics and health
5. **Health Metrics**: PAR (Peak-to-Average Ratio) and Cv (Coefficient of Variation)
6. **Filtering**: Topic and consumer group regex filtering
7. **JSON Export**: Machine-parseable output for monitoring systems
8. **Anonymization**: Screen-sharing safe mode
9. **Performance**: Parallel API calls with configurable concurrency
10. **Metadata Reporting**: Topic/partition/ISR/leader information
