# 1. Complete System Architecture
```mermaid
graph TB
    subgraph "Client Layer"
        Web[Web App<br/>React]
        Mobile[Mobile App<br/>React Native]
        Admin[Admin Dashboard]
    end

    subgraph "API Gateway Layer - Kubernetes Ingress"
        Kong[Kong API Gateway<br/>- Rate Limiting<br/>- JWT Auth<br/>- CORS<br/>- Logging]
    end

    subgraph "GraphQL Layer - User Facing Only"
        Gateway[Apollo Gateway<br/>GraphQL Federation<br/>- Query Planning<br/>- Caching Redis]
        
        subgraph "GraphQL Subgraphs - Public APIs"
            ProductGQL[Product Subgraph<br/>GraphQL API]
            CartGQL[Cart Subgraph<br/>GraphQL API]
            OrderGQL[Order Subgraph<br/>GraphQL API]
            UserGQL[User Subgraph<br/>GraphQL API]
        end
    end

    subgraph "Event Bus - Service Communication"
        Kafka[Kafka Event Bus<br/>- order.created<br/>- payment.processed<br/>- inventory.updated<br/>- product.changed]
    end

    subgraph "Backend Services - Internal Only"
        subgraph "Core Services"
            ProductSvc[Product Service<br/>MongoDB]
            CartSvc[Cart Service<br/>Redis + PostgreSQL]
            OrderSvc[Order Service<br/>PostgreSQL]
            UserSvc[User Service<br/>PostgreSQL]
        end
        
        subgraph "Internal Services - No GraphQL"
            InventorySvc[Inventory Service<br/>PostgreSQL]
            PricingSvc[Pricing Engine<br/>Redis + Rules]
            TaxSvc[Tax Calculator<br/>External APIs]
            PaymentSvc[Payment Service<br/>Stripe/PayPal]
            FraudSvc[Fraud Detection<br/>ML Models]
            NotificationSvc[Notification Service<br/>Email/SMS/Push]
            ShippingSvc[Shipping Router<br/>Multi-carrier]
            AnalyticsSvc[Analytics Aggregator<br/>ClickHouse]
        end
    end

    subgraph "Data Layer"
        Postgres[(PostgreSQL<br/>Orders, Users, Inventory)]
        Mongo[(MongoDB<br/>Products, Catalog)]
        Redis[(Redis<br/>Cache, Sessions, Cart)]
        ClickHouse[(ClickHouse<br/>Analytics, Metrics)]
        Elasticsearch[(Elasticsearch<br/>Product Search)]
    end

    Web --> Kong
    Mobile --> Kong
    Admin --> Kong
    
    Kong --> Gateway
    
    Gateway --> ProductGQL
    Gateway --> CartGQL
    Gateway --> OrderGQL
    Gateway --> UserGQL
    
    ProductGQL --> ProductSvc
    CartGQL --> CartSvc
    OrderGQL --> OrderSvc
    UserGQL --> UserSvc
    
    ProductSvc --> Kafka
    CartSvc --> Kafka
    OrderSvc --> Kafka
    UserSvc --> Kafka
    
    Kafka --> InventorySvc
    Kafka --> PricingSvc
    Kafka --> PaymentSvc
    Kafka --> FraudSvc
    Kafka --> NotificationSvc
    Kafka --> ShippingSvc
    Kafka --> AnalyticsSvc
    
    InventorySvc --> Kafka
    PaymentSvc --> Kafka
    FraudSvc --> Kafka
    
    ProductSvc --> Mongo
    CartSvc --> Redis
    CartSvc --> Postgres
    OrderSvc --> Postgres
    UserSvc --> Postgres
    InventorySvc --> Postgres
    AnalyticsSvc --> ClickHouse
    ProductSvc --> Elasticsearch

    style Kong fill:#f9f,stroke:#333,stroke-width:4px
    style Gateway fill:#bbf,stroke:#333,stroke-width:3px
    style Kafka fill:#ff9,stroke:#333,stroke-width:4px
```
# 2. Request Flow: Product Page Load
```mermaid
sequenceDiagram
    participant User
    participant Kong
    participant Gateway as Apollo Gateway
    participant ProductGQL as Product Subgraph
    participant InventoryGQL as Inventory Subgraph
    participant PricingGQL as Pricing Subgraph
    participant ProductSvc as Product Service
    participant InventorySvc as Inventory Service
    participant PricingSvc as Pricing Service
    participant Cache as Redis Cache

    User->>Kong: GET /graphql?query=product(id:123)
    Kong->>Kong: Rate Limit Check
    Kong->>Kong: JWT Validation
    Kong->>Gateway: Forward Request
    
    Gateway->>Gateway: Parse & Plan Query
    
    par Parallel Subgraph Calls
        Gateway->>ProductGQL: Fetch product details
        ProductGQL->>Cache: Check cache
        alt Cache Miss
            ProductGQL->>ProductSvc: Query MongoDB
            ProductSvc-->>ProductGQL: Product data
            ProductGQL->>Cache: Store in cache
        end
        ProductGQL-->>Gateway: Product data
    and
        Gateway->>InventoryGQL: Fetch inventory
        InventoryGQL->>InventorySvc: Get stock levels
        InventorySvc-->>InventoryGQL: Stock data
        InventoryGQL-->>Gateway: Inventory data
    and
        Gateway->>PricingGQL: Fetch pricing
        PricingGQL->>PricingSvc: Calculate price
        PricingSvc-->>PricingGQL: Price data
        PricingGQL-->>Gateway: Pricing data
    end
    
    Gateway->>Gateway: Merge responses
    Gateway->>Cache: Cache merged result
    Gateway-->>Kong: GraphQL response
    Kong-->>User: JSON response

    Note over User,PricingSvc: GraphQL used only for user-facing read operations
```
# 3. Order Creation Flow (Event-Driven)
```mermaid
sequenceDiagram
    participant User
    participant Kong
    participant Gateway as Apollo Gateway
    participant OrderGQL as Order Subgraph
    participant OrderSvc as Order Service
    participant Kafka
    participant FraudSvc as Fraud Detection
    participant InventorySvc as Inventory Service
    participant PaymentSvc as Payment Service
    participant NotificationSvc as Notification
    participant AnalyticsSvc as Analytics

    User->>Kong: mutation createOrder(...)
    Kong->>Gateway: Forward mutation
    Gateway->>OrderGQL: Create order mutation
    OrderGQL->>OrderSvc: Process order
    
    Note over OrderSvc: Validate & Save to PostgreSQL
    OrderSvc->>OrderSvc: Save order (PENDING)
    
    OrderSvc->>Kafka: Publish: order.created
    OrderSvc-->>OrderGQL: Return order ID immediately
    OrderGQL-->>Gateway: Order created response
    Gateway-->>Kong: Response
    Kong-->>User: Order ID + Status: PENDING
    
    Note over Kafka,AnalyticsSvc: Event-Driven Processing (Async)
    
    Kafka->>FraudSvc: Event: order.created
    FraudSvc->>FraudSvc: Run fraud checks
    FraudSvc->>Kafka: Publish: order.fraud_checked (APPROVED)
    
    Kafka->>InventorySvc: Event: order.fraud_checked
    InventorySvc->>InventorySvc: Reserve inventory
    InventorySvc->>Kafka: Publish: inventory.reserved
    
    Kafka->>PaymentSvc: Event: inventory.reserved
    PaymentSvc->>PaymentSvc: Process payment
    PaymentSvc->>Kafka: Publish: payment.completed
    
    Kafka->>OrderSvc: Event: payment.completed
    OrderSvc->>OrderSvc: Update order status: CONFIRMED
    
    Kafka->>NotificationSvc: Event: payment.completed
    NotificationSvc->>NotificationSvc: Send confirmation email
    
    Kafka->>AnalyticsSvc: Event: payment.completed
    AnalyticsSvc->>AnalyticsSvc: Update metrics
    
    Note over User,AnalyticsSvc: User gets immediate response<br/>Backend processes asynchronously
```
# 4. Kubernetes Deployment Architecture
```mermaid
graph TB
    subgraph "External Traffic"
        Internet((Internet))
        CDN[CDN<br/>CloudFlare]
    end

    subgraph "Kubernetes Cluster"
        subgraph "Ingress Namespace"
            LB[Load Balancer<br/>External IP]
            Kong[Kong Ingress<br/>3 replicas<br/>HPA: 3-10]
        end
        
        subgraph "GraphQL Gateway Namespace"
            Gateway[Apollo Gateway<br/>5 replicas<br/>HPA: 5-20]
            RedisGW[Redis<br/>Gateway Cache]
        end
        
        subgraph "Product Service Namespace"
            ProductPod[Product Subgraph<br/>3 replicas]
            MongoDB[MongoDB<br/>StatefulSet]
            RedisProduct[Redis Cache]
        end
        
        subgraph "Order Service Namespace"
            OrderPod[Order Subgraph<br/>3 replicas]
            PostgresOrder[PostgreSQL<br/>StatefulSet]
        end
        
        subgraph "Cart Service Namespace"
            CartPod[Cart Subgraph<br/>5 replicas<br/>HPA: 5-30]
            RedisCart[Redis Cluster<br/>3 nodes]
        end
        
        subgraph "Inventory Service Namespace"
            InventoryWorker[Inventory Worker<br/>Event Consumer<br/>3 replicas]
            PostgresInv[PostgreSQL<br/>StatefulSet]
        end
        
        subgraph "Payment Service Namespace"
            PaymentWorker[Payment Worker<br/>Event Consumer<br/>3 replicas]
            PaymentDB[(PostgreSQL)]
        end
        
        subgraph "Fraud Service Namespace"
            FraudWorker[Fraud Worker<br/>ML Model<br/>5 replicas]
            FraudCache[Redis ML Cache]
        end
        
        subgraph "Messaging Namespace"
            Kafka1[Kafka Broker 1]
            Kafka2[Kafka Broker 2]
            Kafka3[Kafka Broker 3]
            Zookeeper[Zookeeper<br/>3 nodes]
        end
        
        subgraph "Analytics Namespace"
            AnalyticsWorker[Analytics Worker<br/>Stream Processing<br/>3 replicas]
            ClickHouse[ClickHouse<br/>StatefulSet]
        end
        
        subgraph "Monitoring Namespace"
            Prometheus[Prometheus]
            Grafana[Grafana]
            Jaeger[Jaeger<br/>Distributed Tracing]
        end
    end

    Internet --> CDN
    CDN --> LB
    LB --> Kong
    
    Kong --> Gateway
    Gateway --> RedisGW
    
    Gateway --> ProductPod
    Gateway --> OrderPod
    Gateway --> CartPod
    
    ProductPod --> MongoDB
    ProductPod --> RedisProduct
    
    OrderPod --> PostgresOrder
    OrderPod --> Kafka1
    
    CartPod --> RedisCart
    
    ProductPod --> Kafka1
    OrderPod --> Kafka2
    CartPod --> Kafka3
    
    Kafka1 --> Zookeeper
    Kafka2 --> Zookeeper
    Kafka3 --> Zookeeper
    
    Kafka1 --> InventoryWorker
    Kafka2 --> PaymentWorker
    Kafka3 --> FraudWorker
    Kafka1 --> AnalyticsWorker
    
    InventoryWorker --> PostgresInv
    PaymentWorker --> PaymentDB
    FraudWorker --> FraudCache
    AnalyticsWorker --> ClickHouse
    
    ProductPod -.->|Metrics| Prometheus
    OrderPod -.->|Metrics| Prometheus
    CartPod -.->|Metrics| Prometheus
    Gateway -.->|Metrics| Prometheus
    
    Prometheus --> Grafana
    
    Gateway -.->|Traces| Jaeger
    ProductPod -.->|Traces| Jaeger
    OrderPod -.->|Traces| Jaeger

    style Kong fill:#f9f,stroke:#333,stroke-width:3px
    style Gateway fill:#bbf,stroke:#333,stroke-width:3px
    style Kafka1 fill:#ff9,stroke:#333,stroke-width:2px
    style Kafka2 fill:#ff9,stroke:#333,stroke-width:2px
    style Kafka3 fill:#ff9,stroke:#333,stroke-width:2px
```
# 5. Event Flow Architecture
```mermaid
graph LR
    subgraph "Event Producers"
        OrderSvc[Order Service]
        ProductSvc[Product Service]
        CartSvc[Cart Service]
        PaymentSvc[Payment Service]
        InventorySvc[Inventory Service]
    end
    
    subgraph "Kafka Topics"
        T1[order.created]
        T2[order.updated]
        T3[payment.processed]
        T4[inventory.reserved]
        T5[inventory.updated]
        T6[product.created]
        T7[product.updated]
        T8[cart.abandoned]
    end
    
    subgraph "Event Consumers"
        FraudSvc[Fraud Detection<br/>ML Service]
        NotifSvc[Notification<br/>Email/SMS]
        AnalyticsSvc[Analytics<br/>Aggregator]
        SearchIndex[Search Indexer<br/>Elasticsearch]
        DataSync[Data Sync<br/>CDC Service]
        RecommendSvc[Recommendation<br/>Engine]
    end

    OrderSvc --> T1
    OrderSvc --> T2
    PaymentSvc --> T3
    InventorySvc --> T4
    InventorySvc --> T5
    ProductSvc --> T6
    ProductSvc --> T7
    CartSvc --> T8
    
    T1 --> FraudSvc
    T1 --> AnalyticsSvc
    T1 --> NotifSvc
    
    T3 --> NotifSvc
    T3 --> AnalyticsSvc
    
    T4 --> OrderSvc
    
    T6 --> SearchIndex
    T7 --> SearchIndex
    T7 --> DataSync
    
    T8 --> NotifSvc
    T8 --> RecommendSvc
    
    FraudSvc --> T1
    InventorySvc --> T1

    style T1 fill:#ff9,stroke:#333,stroke-width:2px
    style T2 fill:#ff9,stroke:#333,stroke-width:2px
    style T3 fill:#ff9,stroke:#333,stroke-width:2px
    style T4 fill:#ff9,stroke:#333,stroke-width:2px
    style T5 fill:#ff9,stroke:#333,stroke-width:2px
    style T6 fill:#ff9,stroke:#333,stroke-width:2px
    style T7 fill:#ff9,stroke:#333,stroke-width:2px
    style T8 fill:#ff9,stroke:#333,stroke-width:2px
```
# 6. Data Flow Architecture
```mermaid
graph TB
    subgraph "GraphQL Layer - Reads Only"
        GQL[GraphQL Gateway<br/>User Queries]
    end
    
    subgraph "Operational Databases - OLTP"
        PG[(PostgreSQL<br/>Orders, Users<br/>Inventory)]
        Mongo[(MongoDB<br/>Products<br/>Catalog)]
        Redis[(Redis<br/>Cart, Sessions<br/>Cache)]
    end
    
    subgraph "Change Data Capture"
        Debezium[Debezium CDC<br/>Capture DB Changes]
    end
    
    subgraph "Event Stream"
        Kafka[Kafka<br/>Event Bus]
    end
    
    subgraph "Stream Processing"
        Flink[Apache Flink<br/>Real-time Processing]
    end
    
    subgraph "Analytical Databases - OLAP"
        ClickHouse[(ClickHouse<br/>Analytics<br/>Dashboards)]
        ES[(Elasticsearch<br/>Product Search<br/>Full-text)]
    end
    
    subgraph "Cold Storage"
        S3[(S3 / Data Lake<br/>Historical Data<br/>ML Training)]
    end

    GQL --> PG
    GQL --> Mongo
    GQL --> Redis
    
    PG --> Debezium
    Mongo --> Debezium
    
    Debezium --> Kafka
    
    Kafka --> Flink
    
    Flink --> ClickHouse
    Flink --> ES
    Flink --> S3
    
    Kafka --> S3

    style GQL fill:#bbf,stroke:#333,stroke-width:3px
    style Kafka fill:#ff9,stroke:#333,stroke-width:3px
    style ClickHouse fill:#9f9,stroke:#333,stroke-width:2px
```
# 7. Security & Service Mesh
```mermaid
graph TB
    subgraph "External"
        Client[Client Apps]
    end
    
    subgraph "Edge Security"
        Kong[Kong Gateway<br/>- JWT Validation<br/>- Rate Limiting<br/>- IP Filtering<br/>- TLS Termination]
    end
    
    subgraph "Service Mesh - Istio"
        subgraph "GraphQL Services"
            Gateway[Apollo Gateway<br/>+ Envoy Sidecar]
            ProductGQL[Product Subgraph<br/>+ Envoy Sidecar]
            OrderGQL[Order Subgraph<br/>+ Envoy Sidecar]
        end
        
        subgraph "Internal Services"
            InventorySvc[Inventory Service<br/>+ Envoy Sidecar]
            PaymentSvc[Payment Service<br/>+ Envoy Sidecar]
            FraudSvc[Fraud Service<br/>+ Envoy Sidecar]
        end
        
        Istiod[Istio Control Plane<br/>- mTLS Certificates<br/>- Traffic Policies<br/>- Authorization Rules]
    end

    Client -->|HTTPS| Kong
    Kong -->|HTTP| Gateway
    
    Gateway <-->|mTLS| ProductGQL
    Gateway <-->|mTLS| OrderGQL
    
    ProductGQL -.->|No Direct Access| InventorySvc
    OrderGQL -.->|No Direct Access| PaymentSvc
    
    Istiod -.->|Configure| Gateway
    Istiod -.->|Configure| ProductGQL
    Istiod -.->|Configure| OrderGQL
    Istiod -.->|Configure| InventorySvc
    Istiod -.->|Configure| PaymentSvc
    Istiod -.->|Configure| FraudSvc
    
    ProductGQL -->|Events Only| Kafka[Kafka]
    OrderGQL -->|Events Only| Kafka
    Kafka -->|Events| InventorySvc
    Kafka -->|Events| PaymentSvc
    Kafka -->|Events| FraudSvc

    style Kong fill:#f9f,stroke:#333,stroke-width:4px
    style Istiod fill:#f99,stroke:#333,stroke-width:3px
    style Kafka fill:#ff9,stroke:#333,stroke-width:3px
```