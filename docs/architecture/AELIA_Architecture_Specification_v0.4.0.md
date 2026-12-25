# AELIA — System Architecture Specification

**Autonomous Embodied Life & Intelligence Architecture**

| Field | Value |
| --- | --- |
| Version | 0.4.0 |
| Date | 2026-12-14; LLM Gateway amendment 2026-12-17 |
| Document type | Unified system, identity and memory architecture for a complete implementation from scratch |
| Scope | Core, agency, social participation, identity evolution, memory, inference, world, embodiment and complete new implementation |
| Intended audience | AELIA developers and implementation agents |
| Language | Vietnamese; technical identifiers and interfaces in English |

## 0. Phạm vi và quyết định triển khai

Đây là **bản đặc tả kiến trúc thống nhất của AELIA**, bao gồm kiến trúc hệ thống, identity/personality và toàn bộ thiết kế memory. Quyết định, contract, deployment, roadmap và tiêu chí nghiệm thu của memory được định nghĩa trực tiếp trong tài liệu này. Các thay đổi sau này được cập nhật tại đây để duy trì một nguồn đặc tả chung.

Tài liệu này định nghĩa kiến trúc mục tiêu để **triển khai lại toàn bộ AELIA từ đầu**, theo quyết định của chủ dự án ngày 2026-12-14. Các module, dữ liệu, giao diện và luồng vận hành bên dưới là yêu cầu cho bản triển khai mới. Tài liệu không dùng một snapshot source code hoặc tài liệu project cũ làm căn cứ mô tả hiện trạng.

- **Accepted direction**: triển khai mới toàn bộ AELIA; Core sở hữu lifecycle, identity authority và state; DSHarness là execution engine chính thức qua Engine Port; ưu tiên Hindsight cho cognitive memory trong Phase I; AELIA sở hữu trải nghiệm và khả năng chuyển giao ký ức; MemOS/native memory nằm ngoài phạm vi build ban đầu.
- **Accepted inference direction (2026-12-17)**: AELIA LLM Gateway là tầng gọi model dùng chung cho DSHarness, Hindsight và các module cognition; module khởi tạo request sở hữu nội dung và tác vụ. Chi tiết tại mục 10 và ADR-019.
- **Framework milestone direction (2026-12-25)**: AELIA là cognitive architecture framework theo mô hình single-entity, multi-user. Mỗi runtime duy trì một cá thể với một canonical writer; không hỗ trợ multi-entity trong milestone này. `meii` là reference entity riêng, không phải định danh hay persona mặc định của framework. Identity & Personality v0.1 đã deprecated. Không dùng backstory, persona hay quan hệ bịa sẵn; profile của reference entity được cung cấp riêng sau khi framework sẵn sàng. Trải nghiệm có provenance có thể thay đổi cognition và hành vi về sau mà không đánh đồng tri thức, trải nghiệm, niềm tin, ý định và hành động thực tế.
- **Proposed contracts**: module decomposition, state-first persistence, participation và social decisions, bounded persona evolution, memory investigation, policy, deployment và ngưỡng nghiệm thu. Chúng là hướng thiết kế của bản v0.4.0, chưa phải hành vi đã được kiểm chứng bằng implementation.
- **Optional candidate**: AgentSoul có thể cung cấp identity/personality projection sau khi đánh giá nhu cầu; không phải dependency bắt buộc. Identity authority thuộc AELIA dù chọn adapter nào. Baseline native identity adapter ở Phase I là đề xuất implementation tối thiểu.
- **Validation required**: phiên bản và API thực tế của DSHarness/AgentSoul/Hindsight, khả năng tách identity khỏi memory, giao thức tích hợp, model route, phần cứng và chi phí inference.

Ngôn ngữ triển khai Core, build system và cấu trúc repository cụ thể chưa được chốt trong tài liệu này. Các tên module/API là contract thiết kế của AELIA; adapter phải ánh xạ chúng sang API upstream đã kiểm tra.

Khả năng export/import, replay và thay memory provider được giữ như yêu cầu bảo toàn trải nghiệm của bản AELIA mới về lâu dài. Chúng không đặt ra yêu cầu phải chuyển dữ liệu hoặc duy trì tương thích với một implementation cũ để bắt đầu dự án.

### 0.1 Tra cứu phần identity và memory

| Nội dung | Mục trong đặc tả |
| --- | --- |
| Ownership giữa Core, Engine, Identity và Memory | 3.2, 4, 8 |
| Identity/personality và tích hợp AgentSoul | 6 |
| Event envelope, durable commit và indexing queue | 5, 8.2 |
| Memory layers, MemoryKernel và Hindsight | 8.1–8.4 |
| Mental models, beliefs, investigation, deletion và portability | 8.5–8.9 |
| Luồng cognition, context assembly và inference | 7, 9–10 |
| Module layout và deployment | 12 |
| Privacy, reliability, backpressure và đo hiệu năng | 13–14 |
| Thứ tự xây dựng, roadmap và nghiệm thu chung | 15–17 |
| Quyết định kiến trúc và các điểm cần xác minh | 18–19 |

### 0.2 Thay đổi sau review v0.3.0

| Review concern | Contract đã bổ sung hoặc làm rõ |
| --- | --- |
| AgentSoul bị coi như dependency bắt buộc | Optional candidate; identity requirement tách khỏi product choice — mục 0, 2, 6, 12, 18. |
| Input mặc định thành phản hồi | ParticipationDecision, social context, intention và bounded internal triggers — mục 1, 4, 7, 17. |
| Identity/state không rõ đường phát triển | Field-specific evolution, validated proposals, task/goal transitions — mục 4, 6, 13. |
| Memory config và continuity thiếu | Versioned bank policy, portable adopted knowledge, investigation và generation barriers — mục 8–10, 17. |
| Persistence/action/delivery guarantees chưa đủ contract | Atomic state transition, dispatch cutoff, output authorization, delivery/recovery — mục 5, 7, 11, 14. |
| Đánh giá thiên về integration | Early behavior slice và declared quality/cost/behavior baselines — mục 15–17. |

## 1. Vision và design principles

AELIA hướng đến một thực thể AI embodied hoạt động lâu dài, có danh tính tương đối ổn định, trạng thái nội tại, lịch sử trải nghiệm và khả năng điều phối các hoạt động nhận thức. Agent engine chỉ được kích hoạt khi có một đơn vị công việc cần suy luận hoặc thực thi; AELIA không phải một vòng lặp LLM vô hạn.

### 1.1 Functional objectives

| Objective | Ý nghĩa kỹ thuật |
| --- | --- |
| Identity continuity | Restart, thay model hoặc chuyển session không tạo ra một identity mới. |
| Experiential continuity | Duy trì lịch sử sự kiện và hành động đã được phép lưu, kể cả khi memory provider chưa sẵn sàng. |
| Autonomous lifecycle | Core quản lý hoạt động theo sự kiện, lịch, trạng thái và các giới hạn tài nguyên; không phụ thuộc vào một phiên chat. |
| Embodied interaction | Nhận input và phát output qua module độc lập; không gắn cognition với một avatar hoặc platform cụ thể. |
| Cognitive continuity | Có khả năng truy xuất, tổng hợp và cập nhật tri thức theo thời gian, phân biệt bằng chứng với suy luận. |
| Replaceability | Thay Agent Engine, LLM, memory backend hoặc visual client mà không phải thay canonical identity hay trải nghiệm. |
| Inspectability | Truy vết được sự kiện, quyết định, nguồn ký ức, state update và kết quả action. |
| Bounded autonomy | Chủ sở hữu có thể đặt quyền, budget, thời gian hoạt động, hủy nhiệm vụ và tắt hệ thống. |

### 1.2 Behavioral objectives

AELIA tiếp nhận sự kiện để lựa chọn hoạt động theo state, persona, goals và ngữ cảnh. Một input không mặc nhiên tạo task hoặc phản hồi. Contract phải biểu diễn quan sát, trì hoãn, từ chối tham gia, trả lời và hành động; im lặng có chủ đích là kết quả hợp lệ có reason code, khác với lỗi runtime làm mất input. Quyền được thực hiện một hành vi và ý định thực hiện hành vi đó là hai quyết định riêng.

Phase I cần kiểm chứng lựa chọn tham gia tối thiểu bằng local text và hội thoại nhiều người được mô phỏng. Phase II mở rộng động lực nội sinh, nhịp hoạt động, quan hệ và embodiment. Các biến interest, attention hoặc affect là mô hình vận hành; không được dùng chúng để tuyên bố có cảm xúc hay ý thức sinh học.

### 1.3 Non-goals của Phase I

Không train foundation model riêng; không tuyên bố triển khai ý thức sinh học; không phát triển neural world model, online RL hoặc hệ thống trí nhớ sinh học hoàn chỉnh; không lưu mọi frame/audio liên tục mặc định; không tự cấp quyền, thay immutable entity ID hoặc triển khai executable code ngoài quy trình; persona/preferences chỉ tiến hóa trong các field và giới hạn đã định ở mục 6; không yêu cầu nhiều memory provider hoạt động đồng thời; không triển khai một cụm microservice phân tán nếu một runtime local đủ đáp ứng.

## 2. Phạm vi triển khai mới

Toàn bộ thành phần do AELIA sở hữu được thiết kế và implement mới theo các boundary trong đặc tả. DSHarness là execution engine chính thức; Hindsight là tích hợp cognitive memory được ưu tiên; AgentSoul là ứng viên tùy chọn cho identity projection. Bản triển khai mới sử dụng upstream qua adapter, không yêu cầu viết lại các sản phẩm đó. Quyết định dùng adapter cụ thể phải dựa trên chức năng cần thiết và ma trận tương thích ở B0.

| Phạm vi | Nội dung cần xây dựng |
| --- | --- |
| Core runtime | Lifecycle, participation/intention, Executive, EventCoordinator, task scheduling và resource governance. |
| Domain contracts | Event envelope, typed commands, Engine Port, Memory Port, Action Port và versioning. |
| Identity | Canonical identity store, bounded evolution và projection contract; native adapter baseline, AgentSoul optional. |
| State và goals | StateKernel, task/goal transitions, validated belief/affect updates, social context và authoritative state ownership. |
| Experience substrate | Canonical journal, snapshots, durable outbox, provenance và retention/deletion. |
| Cognitive memory | Hindsight adapter, source mapping, bounded investigation, reflection configuration, adopted knowledge và mental-model registry. |
| Context assembly | Prompt registry mới, context budgets, authority labels và chống injection trùng. |
| Agent execution | DSHarness adapter, task/session mapping, streaming, cancellation và tool mediation. |
| Inference | Model routes, secret references, quotas, metrics và foreground/background isolation. |
| Perception và embodiment | Chuẩn input/output, text trước, audio/vision và visual thin client theo roadmap. |
| World và action | Environment adapters, Action Gateway, permissions và action receipts. |
| Platform integrations | Adapter được xây khi có use case; giao tiếp qua event/action contracts của AELIA. |
| Engineering foundation | Build/test setup mới, configuration schema, deployment, observability và documentation. |

MVP phải boot được từ datastore rỗng với identity và cấu hình khởi tạo hợp lệ; bài kiểm tra hành vi tối thiểu phải xuất hiện trước khi hoàn thiện toàn bộ infrastructure. Mỗi giai đoạn được nghiệm thu bằng behavior và contract của bản triển khai mới. Các đề xuất tái sử dụng mã cụ thể, nếu có về sau, phải được đánh giá riêng và không trở thành dependency mặc định của roadmap này.

## 3. Target system architecture

### 3.1 Logical components

```mermaid
flowchart TB
    subgraph EX[External environment]
        U[Platform services]
        V[Local or remote presentation client]
        W[Personal VM and authorized world adapters]
    end
    subgraph IO[Perception and Embodiment]
        P[Perception Gateway]
        O[Output Gateway]
    end
    subgraph A[AELIA Runtime]
        C[Core: Lifecycle and Executive]
        S[State, Identity and Goals]
        R[Memory Orchestrator]
        B[Context Builder]
        G[Action Gateway]
        J[(Canonical Experience Store)]
        Q[Durable Outbox and Workers]
    end
    subgraph SV[Replaceable services]
        AS[Optional AgentSoul Adapter]
        D[DSHarness Official Execution Engine]
        H[Hindsight Memory Provider]
        I[AELIA LLM Gateway]
        DB[(Hindsight PostgreSQL and pgvector)]
    end
    U --> P
    W --> P
    V --> P
    P --> C
    C <--> S
    S -. identity projection .-> AS
    C --> J
    J --> Q
    Q --> R
    C <--> R
    R <--> H
    H <--> DB
    H --> I
    C --> B
    S --> B
    R --> B
    B --> D
    C <--> D
    D --> I
    C -->|Direct cognitive inference| I
    D --> G
    G <--> W
    G --> O
    G --> U
    O --> V
    G --> C
    C -->|Presentation only| O
```

Sơ đồ thể hiện logical boundaries, không bắt buộc tất cả box là process riêng. Nếu được chọn, AgentSoul adapter có thể được mount bên trong DSHarness theo hook đã kiểm chứng; AELIA Core vẫn sở hữu phiên bản identity và Context Builder chịu trách nhiệm tránh injection trùng. `AELIA LLM Gateway` là boundary inference dùng chung: DSHarness, Hindsight và các cognitive module gửi LLM request qua boundary này. Library interface và cổng nội bộ là các hình thức truy cập có thể cùng tồn tại; cơ chế tích hợp upstream cụ thể cần được khảo sát và kiểm chứng.

### 3.2 Ownership matrix

| Domain | Authoritative owner | Derived view / adapter |
| --- | --- | --- |
| Entity ID, identity revisions, core values | AELIA Core / IdentityController; shared canonical transaction boundary | Native/optional AgentSoul projection, Hindsight `self` summary |
| Lifecycle and task state | Core / Executive | DSHarness session, dashboards |
| Active goal, affect and adopted belief state | Core / StateKernel; validated commands | Goal/affect/memory proposals, derived summaries |
| Approved retained experiences | AELIA Experience Store | Hindsight indexes, observations, mental models |
| Explicit social and relationship state | Core / SocialState within StateKernel | Social read models and Hindsight relationship summaries |
| Retrieval policy and derived knowledge lifecycle | AELIA Memory System | Hindsight indexes, observations and mental models |
| Participation and social decision | Core / Executive with ParticipationDecision | Engine proposals, contextual evidence and output plan |
| Model credentials and model routes | Inference configuration / secret store | Engine and memory inference clients |
| Permission and standing grants | Core policy authority | Context capability snapshot; current grant enforced by Gateway |
| Action and delivery intents/receipts | Action and Delivery Gateway through the canonical transaction boundary | Engine results and platform acknowledgements |
| Presentation, animation and display buffers | Embodiment client/gateway | Avatar state view |

Một domain chỉ có một authoritative writer. Các worker có thể propose command hoặc event, không được đồng thời cập nhật cùng một canonical field qua nhiều đường không điều phối. Dữ liệu do LLM tổng hợp không tự động trở thành bằng chứng gốc hay quyền hành động.

### 3.3 Dependency rule

Domain contracts nằm trong lớp `contracts` của bản triển khai mới. Core và orchestration phụ thuộc vào abstract ports, không phụ thuộc vào schema nội bộ của Hindsight, DSHarness hoặc AgentSoul. Provider adapters hiện thực ports, còn composition root inject implementation. Visual clients và platform services không truy cập trực tiếp memory DB hoặc Core mutable state. Không cho phép dependency cycle giữa Core, Engine và Memory; giao tiếp qua command/result/event.


### 3.4 Source organization and module hierarchy (ADR-021)

The physical Rust module tree must reflect the established domain boundaries, not accumulate technology-prefixed files at one level. Retain the four workspace packages (`aelia-domain`, `aelia-core`, `aelia-infra`, `aelia` application). Introduce another crate only for a demonstrated build, dependency or ownership boundary. Reorganization alone is not a reason to create another runtime, authority, database, gateway, or provider abstraction.

| Package | First-level responsibilities | Suggested internal grouping |
| --- | --- | --- |
| `aelia-domain` | Provider-independent contracts, typed state, events, commands, and configuration | Group related contracts such as cognition/state, execution/task, perception, identity, memory, inference when they grow; no infrastructure or application dependency |
| `aelia-core` | Cognitive and executive policies, state adoption, lifecycle, identity, memory policy, context and ports | `cognition` (decision, attention, affect, dynamics), `executive` (participation, scheduler, goals), `state` (StateKernel), `memory` (investigation, beliefs), `identity`, `context`, `ports`; keep resource, lifecycle, action/delivery ownership explicit |
| `aelia-infra` | Concrete adapters and persistence | Separate `inference` (gateway, protocol adapters, tokenizer/transport), `engine/dsharness`, `memory/hindsight`, `platform`, `storage`; shared transport helpers belong only at the lowest genuinely shared boundary |
| `apps/aelia` | Service composition and application orchestration, CLI/control clients | `cli`, `runtime` (composition, controller, cognition, perception, engine, memory, control), settings; thin `main.rs` and `lib.rs` facades, not independent domain authorities |

Names above describe the intended ownership and may be refined to fit actual code. A small cohesive module can remain a file; use a directory once it has meaningful submodules. Do not create empty placeholders, wrappers that only forward work, duplicate implementations, or arbitrary layers to achieve a symmetrical tree. Break oversized composition/orchestration modules along real lifecycle and responsibility seams after mapping their shared state and dependencies.

**Platform hierarchy:** group by platform first, then supported account/transport mode, then responsibility. Common platform-neutral ingress, admission queue/backpressure and event normalization contracts belong outside platform-specific mode implementations. Shared platform-specific normalized types and mappings belong at the platform root. For example, existing Discord Bot API gateway, protocol, REST, runtime, transport and wire implementation belong under `platform/discord/bot/` if specific to that mode; keep common normalized types at `platform/discord/`. Telegram Bot API polling, runtime and transport belong under `platform/telegram/bot/` with shared normalization in the platform parent where useful. Use `user_session` as a consistent name for an authorized user-account adapter when a supported interface exists. Existing offline normalization contracts and serialized mode identifiers such as `discord_selfbot` must not be silently renamed, expanded into live capabilities, or relabeled as verified. Future Instagram/Facebook namespaces are conceptual extension points; do not implement or activate account automation as part of this refactor. Any future live integration must use authorized, supported interfaces and preserve platform terms and action/scope controls.

**Storage hierarchy:** organize by related persistence responsibilities (canonical/state and identity/goals/grants/tasks, event/journal and replay, memory/retention, perception/participation/delivery, backup/export/restore). Prefer cohesive modules and maintain the single SQLite store, canonical transaction boundary, writer and migrations. Physical file hierarchy must not change storage schema, durable IDs, revision semantics, on-disk format, deletion behavior or ownership unless a separately reviewed behavior change requires a migration.

**Migration discipline:** inventory imports, module visibility, test/bench imports, includes, deployment paths and docs before each group move. Use Rust snake_case names and consistent directory entry points; avoid redundant platform/provider prefixes inside the associated namespace. Prefer narrow APIs and explicit re-exports only for a demonstrated compatibility contract. Change internal imports to the canonical path, remove obsolete internal aliases after consumers migrate, and do not keep parallel old/new implementations. Separate mechanical moves (and necessary module/import edits) from behavioral changes in small commits. Run targeted compilation/tests after each group of related moves, and perform a combined verification after integration without accumulating redundant build directories. Keep runtime state, memory, platform mode identifiers, actions and external interfaces intact; no new live platform connection is necessary to verify the structural refactor.

**Acceptance:** document the before/after hierarchy and dependency directions, confirm there is exactly one implemented path for each domain responsibility, compilation and tests use the new paths, platform contracts preserve mode/scope semantics, and report any still-large module with a concrete ownership-based split plan. Do not mark organization complete because files were moved without correcting misleading responsibilities, cross-layer imports or unnecessary public exposure. Module structure is an implementation constraint, not proof of cognition quality.

## 4. AELIA Core

Core duy trì entity khi không có phiên chat hoặc LLM request. Nó chọn điều đáng chú ý, hình thành ý định và quyết định có tương tác hay gọi harness. Quan sát, im lặng và trì hoãn là kết quả hợp lệ; task chỉ được tạo khi cần công việc có theo dõi.

| Module | Responsibility |
| --- | --- |
| `LifecycleController` | Boot, recovery, readiness, pause, drain, shutdown. |
| `Executive` | Chọn ý định, admission, ưu tiên, cancellation và kết quả. |
| `EventCoordinator` | Normalize, commit, deduplicate và route event. |
| `StateKernel` | Writer duy nhất của canonical entity state, gồm goals. |
| `IdentityController` | Validate và commit identity/persona revisions theo mục 6. |
| `GoalManager` | Đề xuất goal transitions; không tự ghi canonical state. |
| `CognitiveScheduler` | Attention, internal triggers, quyết định cần reasoning/reflection. |
| `ContextBuilder` | Context có source, scope, revision và budget. |
| `MemoryOrchestrator` | Retention, retrieval, investigation, indexing và reconciliation. |
| `ActionGateway` | Kiểm tra grant, broker execution/delivery và receipts. |
| `ResourceGovernor` | Quotas, concurrency, backpressure và circuit breakers. |

### 4.1 Lifecycle state machine

Lifecycle là trạng thái vận hành; im lặng hoặc nghỉ tương tác không đồng nghĩa `Paused`. `Ready` không yêu cầu infer liên tục.

| Transition | Guard / behavior |
| --- | --- |
| Start → `Booting` → `Recovering` | Configuration/schema hợp lệ; mở stores, load/verify committed current rows. Chỉ replay khi restore checkpoint theo mục 5.4. |
| `Recovering` → `Ready` | Identity hợp lệ, canonical store ghi được, replay nhất quán, control path sẵn sàng; các dependency được cấu hình bắt buộc đều healthy. |
| `Recovering` → `Degraded` | Nền tảng bắt buộc đã phục hồi; thiếu dependency tùy chọn. |
| `Ready` → `Degraded` | Dependency lỗi; lập tức chặn capability phụ thuộc nó. |
| `Degraded` → `Ready` | Health và reconciliation qua; kiểm tra lại admission, không chỉ thấy process sống. |
| `Ready`/`Degraded` → `Paused` | Owner pause; dừng admission, cancel/drain theo policy. |
| `Paused` → `Recovering` | Resume; kiểm tra lại state, grants và dependency. |
| Mọi trạng thái đang sống → `Draining` → `Stopped` | Shutdown có deadline; giữ recovery metadata, ghi nhận công việc chưa xác định. |

Mỗi task khai báo `required_deps`. Thiếu Hindsight có thể dùng working context nếu intention chấp nhận; tác vụ yêu cầu historical evidence phải chờ hoặc báo thiếu. Nếu canonical store, identity validation hoặc control authority lỗi lúc đang chạy, giữ trạng thái chẩn đoán `Degraded` nhưng chặn cognition, mutation và delivery cần các điều kiện đó. Pause/shutdown vẫn có control path riêng; recovery không tự bỏ qua guard.

### 4.2 Executive và scheduling

Trigger gồm perception, action completion, timer, goal change và state threshold. Trigger đi qua attention/participation trước khi thành task. Persona, quan hệ, ngữ cảnh, interests, workload và tài nguyên ảnh hưởng lựa chọn. Permission trả lời “được phép làm gì”; intention trả lời “muốn làm gì và vì sao”. Grant hợp lệ không bắt AELIA hành động.

**Cognitive Decision System (CDS):** Executive/CognitiveScheduler dùng Decision Model (System 1) để đánh giá các lựa chọn có giới hạn trước khi cấp reasoning task (System 2). CDS là capability nội bộ của Core và dùng chung inference gateway (§10.3), không phải executive thứ hai, không tạo quyền mới và không thay thế StateKernel. Quyết định tham gia, attention, affect, động lực và significance được đánh giá theo context, identity revision và cognitive state hiện hành; mỗi domain tiếp tục sở hữu criteria và transition. Không dùng decision model như bộ lọc cứng cho đối thoại.

Nội sinh: scheduler xem lại interests, goal còn dang dở hoặc cơ hội mới khi có thay đổi liên quan hay lịch có giới hạn. Mỗi candidate có reason, evidence, expiry và cooldown; áp dụng coalescing, rate/depth cap và budget. Không gọi LLM ở mọi tick, không tạo vòng tự kích thích từ output của chính mình. Quiet intervals và tiếp tục quan sát là hành vi hợp lệ.

Phase I đề xuất một foreground cognitive task/entity; background có quota riêng. Critical control luôn ưu tiên; sau đó xếp các intention đã được admission theo urgency, persona, quan hệ và starvation budget. Tin nhắn tới không mặc nhiên vượt mọi goal. Preemption chỉ tại điểm được hỗ trợ.

Standing grants còn hiệu lực được dùng lại trong đúng scope; không hỏi lại theo từng task. Gateway kiểm tra `grant_id`/`grant_revision` hiện hành tại dispatch và delivery; chỉ cần xác nhận mới khi policy yêu cầu, scope thay đổi hoặc grant hết hiệu lực.

### 4.3 State and internal dynamics

StateKernel commit qua typed reducer với `state_revision`; Executive, GoalManager, affect/belief workers chỉ gửi proposals. Identity revisions có writer riêng là IdentityController. Schema từng field phải có type/unit, initial value, persistence, authority, range và update rule. Phân biệt observation, inference và owner configuration; memory summary không trực tiếp ghi đè state.

Proposal gồm field changes, revision dự kiến, origin, evidence refs, confidence, timestamps và scope. Core kiểm tra schema, provenance, freshness, allowed fields và giới hạn thay đổi trước commit. Model output được dùng làm proposal hợp lệ; nó không tự cấp quyền hay trở thành authoritative fact. Conflict revision phải đọc lại và đánh giá lại, không blind overwrite.

Attention, affect, interests và social state hỗ trợ quyết định hành vi. Affect có bounded magnitude, decay/drift rule theo schema và provenance; đây là mô hình tính toán, không yêu cầu mô phỏng sinh học hay tuyên bố sentience. Belief updates theo contract mục 8 qua cùng validated command path. GoalManager quản lý logic goal; StateKernel vẫn là writer duy nhất của goal state.

### 4.4 Participation và social context

`SocialContext` gồm `conversation_id`, channel, participants, speaker, addressed recipients, audience/visibility, thread/reply links, thời gian và lượt liên quan. Recipient khác audience: trả lời một người trong nhóm vẫn có thể được cả nhóm nghe. Actor attribution chưa chắc chắn phải được đánh dấu; không coi mọi lời trong nhóm là nói với AELIA.

`ParticipationDecision` lưu decision ID, trigger refs, `context_ref`, `state_revision`, `identity_revision`, outcome, recipients/audience, rationale ngắn, evidence refs, `needs_reasoning`, expiry/revisit condition và capability/grant refs khi cần.

| Outcome | Semantics |
| --- | --- |
| `observe` | Cập nhật chú ý/context được phép; không tạo lời đáp. |
| `defer` | Xem lại khi điều kiện hoặc thời điểm đến; hết hạn thì đánh giá lại, không phát lời cũ. |
| `decline` | Không tham gia invitation/goal này; không mặc nhiên gửi một câu từ chối. |
| `respond` | Chọn ý định nói, người nhận và audience; chỉ gọi harness nếu cần reasoning. |
| `act` | Theo đuổi hoạt động nội bộ hoặc bên ngoài; action vẫn cần grant, không mặc nhiên kèm lời nói. |

Lựa chọn dựa trên persona, relation history, mức liên quan, đang được gọi đích danh hay chỉ nghe, lượt của người khác và trạng thái hiện tại. Rationale phải cho biết yếu tố nào dẫn đến lựa chọn, đủ để audit. Một outcome có thể dẫn đến decision tiếp theo; không bắt mỗi event có một response.

Đối thoại trực tiếp và lời mời mở trong nhóm được phân biệt với lời nói riêng giữa người khác. Một câu hỏi không thuộc interests, thiếu từ khóa hoặc ngôn ngữ mới không phải lý do từ chối. Observation hợp lệ có thể làm thay đổi attention/affect dù không phát lời. CDS trả phân bố xác suất trên ứng viên; Executive chọn outcome theo personality, context và policy. Explicit no-reply, audience, scope, lifecycle và grant semantics vẫn được tôn trọng. Khi kết quả thiếu/không chắc/lỗi transport, ghi rõ unavailable/uncertain, không đồng nhất với intentional silence, neutral affect, decline hay hành động đã được phép.

Trước phát output, broker kiểm tra decision còn phù hợp với conversation, audience, grants và cancellation hiện hành. `response_id`/`delivery_id` dùng chống phát trùng theo contract mục 11; silence không phải lỗi delivery.

### 4.5 Task và goal transitions

Task được admission có `task_id`, `task_attempt_id`, `task_fence`, intention/decision ref, `context_ref`, `state_revision`, scope, `required_deps`, budget, deadline và grant refs. `task_fence` tăng khi thay attempt hoặc vô hiệu hóa execution; chỉ attempt/fence hiện hành được commit kết quả điều khiển.

| Task transition | Guard / effect |
| --- | --- |
| Admission → `queued` | Intention được chọn; scope, dependency và budget hợp lệ. |
| `queued` → `running` | Claim lease; tạo attempt/fence trước dispatch. |
| `running` → `waiting` | Yield cognition tại checkpoint khi cần evidence/input hoặc chờ required delivery. Lưu wait_reason và continuation; không tự tạo attempt tiếp. |
| `waiting` → `queued` | Chỉ khi wait_reason cần reasoning tiếp và context/deadline/grants còn hợp lệ; delivery ack không requeue engine. |
| `running`/`waiting` → `succeeded`/`failed` | Required outcomes đã settled theo policy, hoặc deadline kết thúc với uncertainty được ghi rõ. Kết quả cognition đúng fence là điều kiện cần, không thay delivery/action receipt. |
| `queued` → `cancelled`/`expired` | Hủy hoặc quá deadline trước dispatch. |
| `running`/`waiting` → `cancelling` → `cancelled`/`expired` | Fence execution cũ; bounded drain. Terminal task không có nghĩa external effect đã đảo ngược. |
| `running`/`waiting` sau restart → `waiting`/`queued`/`failed` | Attempt chưa terminal được đánh dấu interrupted; kiểm tra lease/receipts và wait_reason. Pending delivery giữ waiting để reconcile; chỉ continuation cần reasoning hoặc idempotent work an toàn mới được requeue. |

EngineResult kết thúc cognition attempt. Nếu có accepted delivery chưa settled, task chuyển `waiting` với `wait_reason=delivery`; giữ current fence cho delivery intent đã commit, không nhận thêm tool proposals từ attempt đã hoàn tất. Waiting delivery không giữ foreground cognition slot; slot gắn với attempt đang reasoning/tool-loop. Normal synchronous tool await trong engine vẫn thuộc running attempt, không mặc nhiên chuyển task sang waiting.

Late result chỉ giữ metadata và phần nội dung được retention policy cho phép để audit/reconcile; không hồi sinh task, đổi goal hoặc phát reply đã hủy. External action chưa rõ kết quả giữ `uncertain` và được reconcile trước retry; restart không tự phát lại output. Đối chiếu receipts có thể cập nhật bằng chứng về effect đã xảy ra qua command mới, không kích hoạt lại attempt cũ.

Goal gồm initiator (`self`/user/event), reason, evidence, priority, scope, success criteria, deadline tùy chọn và budget; grant được tham chiếu, không được sinh từ goal.

| Goal transition | Guard / effect |
| --- | --- |
| `proposed` → `active` | Executive chọn intention trong giới hạn đã cấu hình; action được kiểm tra riêng. |
| `active` ↔ `suspended` | Thay đổi chú ý, tài nguyên hoặc dependency; resume phải kiểm tra lại. |
| `active` → `achieved` | Success criteria có bằng chứng đáp ứng. |
| `active` → `failed` | Không thể đạt mục tiêu hoặc deadline hết theo policy. |
| `proposed`/`active`/`suspended` → `abandoned` | AELIA đổi ý hoặc owner dừng; cancel task liên quan. |

Phase I kiểm chứng observe/defer/decline/respond, internal act có giới hạn và group-text fixtures; Phase II mở rộng lịch sống, dynamics và platform thực. Kiểm thử bao gồm im lặng đúng ngữ cảnh, chọn đúng người nhận, không hỏi lại standing grant, pause/recovery và late results. Đây là hợp đồng hành vi, không phải yêu cầu suy luận liên tục.

## 5. Event-driven runtime and persistence

### 5.1 Event envelope

Schema minh họa Phase I dùng typed domain models; serialization chọn theo boundary. Không bắt buộc persist observation transient. Quyết định retention phải có trước durable ingestion và tạo indexing job; audit/control metadata được phân loại riêng, không dùng làm đường lưu nội dung không được phép.

```json
{
  "schema_version": 1,
  "event_id": "evt_01_example",
  "entity_id": "aelia_primary",
  "sequence": 41,
  "kind": "perception.text.received",
  "state_revision": 7,
  "identity_revision": 3,
  "task_id": null,
  "task_attempt_id": null,
  "context_ref": null,
  "occurred_at": "2026-12-14T00:00:00Z",
  "observed_at": "2026-12-14T00:00:01Z",
  "ingested_at": "2026-12-14T00:00:02Z",
  "source": {
    "adapter_id": "chat_local",
    "actor_id": "owner",
    "actor_type": "user",
    "source_kind": "reported"
  },
  "correlation_id": "corr_01_example",
  "causation_id": null,
  "provenance": {
    "source_ref": "message_01_example",
    "verification": "unverified_claim"
  },
  "scope": {
    "visibility": "private",
    "retention_class": "conversation",
    "memory_eligible": true
  },
  "payload": {
    "text": "Ưu tiên Hindsight làm cognitive memory backend."
  }
}
```

Durable events bắt buộc có schema version, event/entity ID, server sequence, kind, source, scope và state/identity revisions tại commit. `state_revision` là revision của StateKernel; domain row khác có revision riêng khi cần. State-mutating event phải có `base_state_revision` và resulting revision. Task/attempt/context references bắt buộc khi event phát sinh từ execution tương ứng; ingress chưa có task dùng null. `context_ref` trỏ manifest phiên bản ở mục 9, không mặc định lưu raw prompt. Transient events không nhận durable sequence giả.

`occurred_at` có thể chưa biết; không dùng ingest time thay thời điểm lịch sử. Adapter/Core kiểm soát observed/ingested timestamps, dùng UTC và đánh dấu clock skew. Sequence chỉ xác định commit order trong entity, không chứng minh quan hệ nhân quả ngoài hệ thống.

| Event family | Examples | Persistence |
| --- | --- | --- |
| Perception | Text, scene change, finalized speech | Theo consent/retention; partial frames thường transient. |
| Lifecycle | Boot, pause, resume | Durable control state cho recovery. |
| Task | Create, dispatch, terminal transition | Durable cho admitted tasks và attempt/fence metadata; payload theo policy. |
| Identity/state | Identity activation, state/goal update | Durable, revision checked. |
| Action/delivery | Intent, dispatch claim, receipt, acknowledgement | Durable metadata cho mọi external side effect. |
| Memory | Index, correction, deletion work | Durable work status hoặc event theo schema; suppression theo mục 8. |
| Presentation | Expression, audio/video chunks | Transient mặc định; dùng stream IDs để deduplicate. |

### 5.2 Canonical transaction

**Proposed Phase I contract: state-first transactional persistence.** Canonical current rows là authority cho identity, state, task, goal và action status. Journal lưu các transition đã commit để audit/recovery; không yêu cầu event sourcing mọi domain hoặc tái dựng state bằng LLM.

Mỗi command được authoritative writer xử lý bằng một transaction local: kiểm tra idempotency và expected domain revision; validate; cập nhật canonical rows/revisions; cấp entity sequence và append event; tạo outbox entries liên quan. Những bước không phát sinh thay đổi vẫn tuân cùng atomic boundary. StateKernel mutation tăng state revision; event chỉ ghi experience không tự tăng state revision. Identity activation cùng active-revision pointer phải atomic. Conflict không được ghi một phần; command trùng trả kết quả đã commit, không tạo effects mới. Acknowledge durable acceptance và publish chỉ sau commit.

Outbox chỉ chứa permitted payload hoặc reference và metadata tối thiểu. Secret values không vào journal. Input không được retention vẫn có thể xử lý transient khi task policy cho phép; không quảng cáo khả năng replay payload đó. Durable control metadata không đồng nghĩa được lưu transcript/index.

### 5.3 EventBus and outbox delivery

EventBus có bounded ingress queue cho Coordinator và publish/subscribe fast fan-out. Broadcast không durable; consumer lag/restart phải lấy lại committed work từ checkpoint/outbox. Duplicate publish được xử lý bằng event/source idempotency keys và unique constraints. Local state application idempotent; remote work có at-least-once delivery khi retry an toàn, không hứa exactly-once qua network.

Outbox states: `pending`, `leased`, `succeeded`, `retryable_failed`, `uncertain`, `dead_letter`, `suppressed`. Job chứa source revision, target, attempt, lease token/expiry, next retry và last error. Claim batch nhỏ; completion phải khớp lease token và source generation còn hiệu lực. Lease expiry không chứng minh remote request thất bại. Remote success chưa được acknowledge phải reconcile theo external ID/idempotency contract trước retry; không có bằng chứng thì giữ `uncertain`, không suy đoán chưa thực thi. Action/delivery bổ sung dispatch fencing tại mục 11; correction/deletion bổ sung suppression tại mục 8.

### 5.4 Checkpoints and recovery

Checkpoint gồm consistent canonical rows, schema/reducer versions, revisions, last applied sequence và integrity hash. Snapshot cùng sequence marker phải được tạo từ một database transaction/snapshot nhất quán; không ghép state ở hai thời điểm. Backup cần coherent database snapshot, không chỉ sao chép một file đang bỏ sót WAL.

Startup kiểm tra schema, identity, canonical heads và pending work trước admission. Normal restart đọc committed current rows, không replay mọi journal event lên state đã áp dụng. Restore checkpoint cũ chỉ replay internal transitions trong đoạn journal liên tục, đủ dữ liệu, có reducer version tương thích; kiểm tra base/result revisions và hash trước Ready. Replay không gọi LLM, tools, gửi message hay chạy lại side effects; nó khôi phục work status để broker reconcile. Thiếu journal segment, dữ liệu đã bị xóa hoặc reducer không tương thích thì recovery bị chặn hoặc dùng backup hợp lệ; không tự suy luận state bị thiếu. Crash tests phải kiểm tra cả state/revision/outbox tại từng commit boundary, không chỉ sự tồn tại của event.

## 6. Identity & personality architecture

### 6.1 AgentSoul integration

**Proposed baseline:** native identity adapter nhỏ, chiếu canonical identity/persona vào Context Builder. **AgentSoul là ứng viên tùy chọn**, không phải dependency đã được user chốt. Chỉ chọn nếu integration mang lại lợi ích đo được so với baseline; AELIA vẫn sở hữu data và revision authority.

Nếu đánh giá AgentSoul, đối chiếu tài liệu upstream [U2] ở mục 20, pin version và kiểm thử hooks thực tế. Ưu tiên configuration/thin adapter; chỉ fork nếu có nhu cầu đã chứng minh, không tách được bằng config và chấp nhận chi phí duy trì. Không có integration phù hợp thì giữ native adapter. Khả năng mô tả trong README không thay thế runtime tests.

| AgentSoul artifact nếu dùng | Treatment |
| --- | --- |
| `IDENTITY.md`, `SOUL.md` | Projection từ identity/persona revisions; không là canonical writer. |
| `TUNING.md` | Configuration đã kiểm tra; không cấp quyền. |
| `CHANGELOG.md` | View của revision history. |
| `USER.md`, `STATE.md` | Optional scoped read-only views; không có profile/state store song song. |
| Capture, recall, distill, memory DB | Vô hiệu hóa pipeline trùng; kiểm chứng bằng traces. |
| Prompt hooks | Context Builder điều phối một contribution cho mỗi nguồn, tránh injection trùng. |

### 6.2 Identity model

| Layer | Fields / authority |
| --- | --- |
| Stable identity | `entity_id`, creation metadata; không đổi khi restart, thay model hoặc provider. |
| Permissions và protected commitments | Grants/constraints do owner hoặc policy authority quản lý. Field nào là protected phải khai báo rõ; personality không mở rộng quyền. |
| Evolving persona | Communication style, interests, AELIA preferences, relationship tendencies; có revision và đường cập nhật theo 6.3. |
| User preferences | Theo actor và scope, tách với sở thích của AELIA; correction của user áp dụng đúng chủ thể. |
| Runtime state | Affect, attention, active goals thuộc StateKernel; không viết lại identity theo từng lượt. |

Continuity là giữ entity, lịch sử và tính giải thích được của thay đổi; không yêu cầu personality bất biến. Self-observations và memory summaries là evidence. Persona revisions đã chấp nhận được lưu canonical độc lập provider; không chỉ tồn tại trong Hindsight summary. Stable prompt prefix được dựng lại sau revision phù hợp, cache không được đóng băng persona.

### 6.3 Persona evolution contract

`PersonaRevisionProposal` chứa target fields, before/after, base `identity_revision`, evidence refs, origin, confidence, rationale, generated time và schema version. IdentityController validate rồi commit revision; model/adapter không trực tiếp sửa canonical store.

Schema phân loại từng field: immutable, protected hoặc low-risk mutable. Với mutable fields phải khai báo type/range, `max_delta` cho giá trị số hoặc allowed transitions cho field phân loại, change budget theo rolling window, evidence requirements, conflict handling và persistence. Thiếu policy thì giữ proposal pending; không ngầm coi mọi field được tự sửa.

Low-risk evolution trong policy đã cấu hình được tự commit, không cần owner duyệt từng thay đổi về phong cách, interests hay preferences. Thay protected commitments, permission constraints, field ngoài allowlist hoặc vượt drift budget phải qua review tương ứng. Validation còn kiểm tra scope, freshness, evidence trái chiều và revision conflict; một câu trong retrieved memory không tự trở thành lệnh sửa persona.

Ghi revision, reason và evidence để audit/rollback; rollback không xóa lịch sử trải nghiệm. Hindsight có thể hỗ trợ đề xuất nhưng không quyết định authority. Affect có thể làm thay đổi lựa chọn tương tác mà không cần persona revision; hình thành ý định cũng không phải xin thêm quyền.

Phase I triển khai field policy, bounded revision path và tests cho low-risk update/protected rejection; Phase II mới tăng tự động hóa quan sát và evolution cadence theo đánh giá. Tiêu chí là thay đổi có nguồn, có giới hạn và bảo toàn continuity, không phải chứng minh cảm xúc hay sentience.

## 7. Agent Engine and cognition

### 7.1 DSHarness integration contract

DSHarness (DSH) là execution engine chính thức của AELIA, không phải model provider hay ứng viên thử nghiệm. DSH điều phối agent loop, session, reasoning, planning và tool use trong phạm vi admitted task, deadline, budget và capability Core cấp. Core quyết định participation và các quyết định cấp cao; chỉ Core sở hữu canonical identity, cognitive state, experiences, memory authority, goals và quyền. Engine session là execution context, không phải identity hoặc canonical history. Engine Port giữ ranh giới phụ thuộc và cho phép kiểm thử độc lập; không biến engine chính thức thành lựa chọn chưa quyết định.

AELIA duy trì một DSH profile chính thức trên SDK/revision đã pin. Profile có thể bổ sung plugin upstream, bên thứ ba hoặc do AELIA phát triển; ưu tiên extension point/profile đã kiểm chứng trước khi sửa upstream source. Không bắt buộc viết lại plugin, nhưng chỉ bật sau khi kiểm tra source/build provenance, phiên bản và profile tương thích, capability thực tế, phạm vi dữ liệu/egress, lưu trữ, cancellation và tool mediation. Load thành công không chứng minh an toàn hay tương thích; nếu không cưỡng chế được scope thì không bật plugin trong profile chính thức. Plugin dùng inference phải đi qua AELIA LLM Gateway (ADR-019); plugin dùng memory phải qua Memory Port/capability có scope. Plugin không được tạo Core hoặc memory authority thứ hai.

Tên bên dưới là contract AELIA, phải ánh xạ sang upstream đã pin.

| Contract | Nội dung bắt buộc |
| --- | --- |
| `EngineRequest` | task_id, task_attempt_id, task_fence, ParticipationDecision reference, context_ref, identity/state revisions, allowed capabilities, model route, deadline, budget, cancellation. |
| `EngineEvent` | Attempt-scoped stream chunk, progress, evidence request, tool/action proposal, usage và error. Streaming text chưa là proof của action hay delivery. |
| `EngineResult` | Terminal attempt outcome, draft utterance/output plan nếu có, proposed state/belief changes, artifacts, evidence và receipt references, usage/limitations. |
| `EnginePort.execute` | Chạy một admitted attempt; task có thể kết thúc không có outward response. |
| `EnginePort.cancel` | Yêu cầu dừng attempt; báo terminal hoặc uncertain execution state theo capability thực tế. |
| `EnginePort.health` | Capabilities, readiness, pinned engine/profile/config revision. |

Core nhận kết quả qua task/attempt fence ở mục 4: completion từ attempt đã hủy không được tự ghi state hoặc tạo response mới. Mỗi attempt có một execution owner. Khi có reasoning cần thêm bằng chứng, engine dùng bounded memory investigation ở mục 8; Memory Port là capability có scope, không phải quyền đọc toàn bộ bank. Các action có side effect phải đi qua mục 11.3, kể cả engine tool native.

Baseline integration dùng profile và adapter có thể kiểm soát session, context, tool mediation, cancellation và usage. Nếu một đường native tool không thể được điều phối theo contract, đường đó không được expose trong capability set. Khả năng thay engine được kiểm chứng bằng mock/alternate adapter contract tests, không được suy ra chỉ từ tên interface.

### 7.2 Execution sequence

Diagram mô tả một text interaction có thể cần reasoning; paths không cần LLM sử dụng cùng participation, state và output contracts. World Adapter trong sơ đồ bao gồm adapter công cụ và platform delivery. Commit và dispatch có transaction/cutoff semantics tại mục 5 và 11.

```mermaid
sequenceDiagram
    participant C as AELIA Core
    participant M as Memory System
    participant D as DSHarness
    participant G as Action and Delivery Gateway
    participant W as World Adapter
    C->>C: Observe input; evaluate participation
    alt Observe, defer or decline without outward response
        C->>C: Record eligible decision and update attention
    else Admitted cognition
        C->>M: Bounded context query when useful
        M-->>C: Evidence, freshness and limitations
        C->>D: Attempt, context and allowed capabilities
        opt More evidence needed
            D->>M: Scoped investigation request
            M-->>D: Evidence and stopping status
        end
        opt Tool action proposed
            D->>G: Scoped action proposal
            G->>G: Validate; commit intent; claim dispatch
            G->>W: Execute allowed action
            W-->>G: Receipt or uncertain outcome
            G->>C: Persist outcome through transaction boundary
            G-->>D: Typed result
        end
        D-->>C: EngineResult and optional output proposal
        C->>C: Fence result; commit accepted changes and pending output
        opt Outward response selected
            C->>G: Stable response ID and delivery intent
            G->>G: Validate current audience and grant; claim
            G->>W: Deliver using adapter semantics
            W-->>G: Ack or uncertain delivery
            G->>C: Record delivery outcome
        end
        C->>C: Settle or wait according to required outcomes
    end
    C->>M: Dispatch eligible durable indexing work
    opt Scheduled reflection
        C->>M: Scoped request and separate budget
        M-->>C: Versioned derived result and evidence
    end
```

Im lặng, defer và refusal phải có decision outcome; không giả lập một successful response chưa được gửi. Outward refusal cũng là delivery có recipient/audience. Indexing không nằm trên foreground critical path. Provider outage cho phép dùng working context theo freshness requirement; nếu bằng chứng bắt buộc còn thiếu, task phải chờ, hỏi lại hoặc abstain rõ ràng.

Streaming delivery được authorize trước khi gửi chunk đầu và xử lý cancellation theo mục 11.4. Không đợi final EngineResult để hợp thức hóa những chunk đã ra ngoài. Khi kết thúc hoặc bị hủy, lưu phần đã gửi/đã xác nhận theo retention policy; model draft và delivered utterance là hai trạng thái khác nhau.

### 7.3 Ownership khi dùng engine upstream

Tài liệu DSHarness có session persistence, prompt assembly, tool registry và guarded execution pipeline [U4]. AELIA phải sử dụng hoặc thích ứng các cơ chế đó qua một integration boundary; không bật hai cơ chế cùng tự nhận authority cho một task.

| Concern | AELIA authority | Engine-local responsibility |
| --- | --- | --- |
| Entity lifecycle, intention and goals | Core | Bounded execution session/attempt |
| Experience continuity | Canonical Experience Store | Session log là execution trace theo retention; map source IDs về canonical events |
| Context | Core Context Builder owns content, scope, revision and budget | Engine places sections and compacts execution history under adapter contract |
| Permission | Current grants and dispatch cutoff at Gateway | Tool pipeline must route mediated capabilities and return typed receipts |
| Recovery | Core task/goal/delivery records | Engine session restoration only when authorized for the selected attempt |
| Model usage | Route policy and resource budget | Report observed usage/errors; unsupported accounting is an explicit capability limitation |

B0 phải ghi repo, commit/release, profile, transport và adapter version; test mounting/capture/context/tool paths trên cùng ma trận. Ghi rõ retention của engine session logs để deletion/export không bỏ sót bản sao ngoài canonical store.

## 8. Memory system

AELIA Memory System quản lý experience records, retrieval, retention, provenance, provider integration và chuyển giao ký ức. StateKernel là canonical writer cho entity state, goals và adopted beliefs; IdentityController quản lý identity revisions theo mục 6. EventCoordinator và MemoryOrchestrator gửi validated commands tới writer của domain tương ứng, không tự sửa identity hoặc adopted state. Mutation canonical state, `state_revision`, event sequence và outbox được commit theo transaction contract ở mục 5. MemoryOrchestrator được ghi indexing/job metadata trong domain riêng.

Hindsight là cognitive memory provider ưu tiên cho Phase I; self-host là phương án deployment cần xác minh. AgentSoul là ứng viên identity adapter tùy chọn theo mục 6. MemOS được giữ làm hướng đánh giá sau; phạm vi procedural dự kiến là lựa chọn của AELIA, không phải giới hạn capability của MemOS. Context Builder ở mục 9 sử dụng evidence, state và belief theo authority/freshness; Inference ở mục 10 quản lý model routes và budget.

### 8.1 Logical memory layers

| Layer | Content | Owner/backend in Phase I |
| --- | --- | --- |
| Working Memory | Current task, recent context, pending outputs | Core/session buffer; bounded and scoped |
| Entity State | Operational state, active goals, attention, affect and explicit social state | Core StateKernel; GoalManager submits commands |
| Canonical Experience | Approved events, observations, claims, actions, outcomes and source references | AELIA canonical store through Core commit path |
| Episodic Memory | Searchable representations of past experiences | Hindsight derived facts/indexes linked to canonical events |
| Semantic Memory | Retrieved knowledge and provisional interpretations | Hindsight derived observations; adopted beliefs persisted by Core |
| Autobiographical Memory | Self-related history and interpreted milestones | Canonical events and adopted narratives; Hindsight summaries as projections |
| Social/Relationship Memory | Explicit relationship state, interaction evidence and interpretations | Core SocialState and canonical beliefs; Hindsight derived views |
| Affective Memory | Retained affect observations and state transitions | Core events; optional Hindsight projection |
| Procedural Memory | Curated lessons, strategies and outcome history | Canonical lesson records; executable skills follow separate capability/review contract |
| Personal Filesystem | Authorized documents/artifacts and persistent VM files | World storage; source references and selected ingestion |

Phân biệt ba nhóm dữ liệu: **trải nghiệm gốc được phép lưu**, **diễn giải đã được Core tiếp nhận** và **index/diễn giải tạm có thể dựng lại**. Hai nhóm đầu phải có record canonical; không được chỉ giữ trong provider. Các lớp là logical semantics, không bắt buộc database/process riêng. Raw audio/video chỉ được lưu theo retention policy; perception representation giữ source reference khi được phép.

### 8.2 Canonical Experience Store

Xây mới canonical store; Phase I đề xuất SQLite WAL trên host local với transactional writes, versioned schema, unique IDs và snapshots. Xác nhận storage bằng workload tests và bootstrap từ datastore rỗng. Blob store có thể chứa approved artifacts lớn; record giữ opaque reference, checksum và retention metadata. Hindsight PostgreSQL là provider storage riêng.

| Logical record | Key fields |
| --- | --- |
| `entity_state` / `goals` | current canonical fields, entity/domain revision, active identity reference, control/fence metadata |
| `events` | event ID, entity, kind, sequence, timestamps, actor, source, provenance, scope, payload/ref |
| `state_snapshots` | entity, state revision, schema version, last applied sequence, state payload |
| `identity_revisions` | entity, revision, content hash, active flag, approval, reason |
| `tasks` / `task_attempts` | task and attempt IDs, task fence, trigger, status/wait_reason, deadline, budget, revisions, continuation/result ref |
| `participation_decisions` / `context_manifests` | decision/context IDs, social references, recipients/audience, revisions, outcome, expiry; permitted metadata only |
| `action_intents` / `responses` / `deliveries` | stable action/response/delivery IDs, accepted content/ref, task fence, grant revision, dispatch state, idempotency/ack/uncertainty metadata |
| `action_receipts` | action ID, task/attempt, grant ID/revision, status, external ID, result ref, timestamps |
| `beliefs` / `belief_revisions` | proposition, status, confidence representation, evidence/claim references, valid time, revision, adoption reason |
| `curated_lessons` | lesson/summary content, scope, supporting outcomes, limitations, revision, adoption metadata |
| `outbox_jobs` | job ID/kind/state, target, lease/token/attempts; memory jobs add source revision/deletion generation/scope/config revision, action/delivery jobs reference their durable intent |
| `memory_links` | canonical source IDs/revisions, provider record IDs, indexing state, validity/invalidation metadata |
| `deletion_records` | target/scope, deletion generation, suppression, in-flight reconciliation, provider/backup completion states |
| `mental_model_registry` | definition/query, scope, refresh policy, provider ID, configuration revision, output version and freshness |

Đây là logical schema. Canonical current rows và revision được commit theo mục 5; event log ghi lại mutation để audit/recovery theo contract đã chọn, không tạo một authoritative writer thứ hai. Memory indexing metadata có thể cập nhật độc lập sau commit. Secrets, ephemeral input và nội dung không được phép lưu không vào long-term store. Retention/correction/deletion áp dụng cả canonical payload, blob, provider projection và backup theo mục 8.9.

### 8.3 MemoryKernel contract

MemoryKernel là contract độc lập backend của AELIA. Các tên dưới đây là domain operations; adapter phải ánh xạ sang API upstream đã được kiểm tra.

| Operation | AELIA semantics | Phase I mapping |
| --- | --- | --- |
| `remember` | Submit eligible experience to Core commit path and queue indexing | Canonical transaction, then Hindsight retain |
| `recall` | Return bounded, scoped, source-labeled evidence and explicit freshness/status | Hindsight recall plus authoritative local filtering |
| `associate` | Propose an explicit or derived relation with provenance | Core metadata or verified provider relation support |
| `reflect` | Produce a scoped interpretation with evidence, configuration identity and limitations | Hindsight reflect; output remains a proposal |
| `revise` | Correct, suppress or delete data through validated ownership policy | Core revisions plus mandatory provider reconciliation |
| `consolidate` | Request/observe derived refresh and track invalidation/freshness | Verified provider controls or observation of automatic processing |
| `export` | Export eligible canonical experiences, adopted interpretations and continuity metadata | Native AELIA export package |
| `import` | Validate scope/schema, deduplicate canonical records and schedule projections | Native AELIA import plus reindex |

`RecallRequest` gồm entity/access scope, query, time range, tags, candidate/token budget, deadline, freshness requirement và task purpose. `RecallResult` giữ source references/revisions, evidence/claim/inference type, timestamps, provider IDs, freshness và outcome như `ok`, `partial`, `unavailable`, `denied`, `cancelled`. Một kết quả rỗng phải phân biệt không có dữ liệu, không có quyền và provider lỗi; raw provider error không được làm lộ scope khác.

`ReflectResult` gồm requested/effective scope, synthesis, evidence mappings, unresolved sources, limitations, provider/model version, generation time, usage/trace references khi được phép và **`bank_config_revision` do AELIA quản lý**. Không tạo provenance giả khi upstream không trả nguồn đủ chi tiết. Kết quả thiếu nguồn chỉ được dùng theo policy cho unverified interpretation; không vượt acceptance gate yêu cầu evidence.

Provider activation cần capability matrix. Scope isolation, source mapping, correction/deletion reconciliation và chống hồi sinh dữ liệu là invariants bắt buộc cho phạm vi enabled. Nếu native API thiếu, adapter phải có đường bù được kiểm chứng; nếu không, chặn activation của capability/phạm vi liên quan. `unsupported` chỉ là graceful result cho operation tùy chọn như manual consolidation, không biến yêu cầu bắt buộc thành best effort. Contract tests và release gates nằm ở mục 17.

### 8.4 Hindsight Provider

Tích hợp retain/recall/reflect, observations và mental models qua adapter. Hindsight `world`/`experience` fact types là phân loại của provider, không phải chứng nhận rằng một mệnh đề đúng. Giữ nguồn là observation, lời kể hay inference trong canonical metadata. Tags giúp filtering nhưng không mặc nhiên tạo security boundary; bank/service authorization và kiểm tra scope tại AELIA phải đáp ứng isolation contract.

```mermaid
flowchart TD
    X[Eligible canonical source] --> Q[Version-checked indexing job]
    Q --> T[Hindsight retain]
    T --> F[Facts and links]
    F --> O[Derived observations]
    F --> R[Scoped recall]
    O --> R
    O --> MM[Mental model refresh]
    R --> V[Source and scope validation]
    MM --> V
    V --> B[Context contribution]
    V --> RF[Bounded reflection]
    RF --> P[Interpretation proposal]
    P --> C[Core validation and adoption]
```

**Retain:** normalize actor/time/source; filter nonretained data; send bounded batches; record source mappings, revisions and uncertain outcomes. Không đưa observation do Hindsight sinh ra trở lại như trải nghiệm gốc độc lập. Bài học đã được Core tiếp nhận có record kind riêng và giữ evidence lineage, tránh tự tạo nhiều bằng chứng từ một suy luận.

**Recall:** query theo task purpose và scope; giới hạn thời gian/token/candidates; deduplicate với working context; lọc record revoked, deleted hoặc revision cũ. Trả bằng chứng trái chiều khi liên quan, thay vì chỉ lấy dữ liệu củng cố câu trả lời dự kiến. Không bắt mọi internal tick hay streaming fragment phải recall.

**Reflect:** chỉ chạy khi task cần tổng hợp sâu hoặc Core lên lịch với budget. Theo [Hindsight Reflect documentation](https://hindsight.ai/oss/developer/reflect) [U1], reflection có agentic retrieval và có thể chịu ảnh hưởng của mission, disposition và directives; retain/observation processing cũng có các mission riêng. Vì vậy kết quả không được mô tả là một lớp suy luận trung tính mặc định.

AELIA lưu versioned effective bank configuration, gồm mission/disposition/directives và `retain_mission`/`observations_mission` được phiên bản upstream hỗ trợ. Ghi `bank_config_revision` cùng request/result và refresh metadata; thay cấu hình phải invalidate hoặc đánh dấu stale các projection bị ảnh hưởng. Quy tắc confidence, scope và quyền hạn vẫn do Core enforce; prompt mission không bảo đảm deterministic compliance. Nếu không xác minh được config thực dùng, đánh dấu unknown và chặn acceptance cần reproducibility. Reflection trả interpretation proposal; chỉ Core command hợp lệ mới đưa nó vào canonical belief/state.

### 8.5 Mental Models

Mental models là những câu trả lời/tổng hợp được duy trì cho truy vấn xác định theo [tài liệu upstream](https://hindsight.ai/oss/developer/mental-models) [U1]. Tên dưới đây là định nghĩa của AELIA, không phải danh sách model built-in.

| Model | Content | Authority boundary | Initial rollout |
| --- | --- | --- | --- |
| `self` | Learned capabilities, limitations and interpreted experiences | Summary cannot rewrite identity or permissions | Phase I |
| `user` | Relevant interaction history and preferences | Explicit claims distinguished from inferences | Phase I |
| `autobiography` | Milestones and self-related narrative | Canonical adopted narrative persisted separately | Phase I |
| `relationships` | Social interaction patterns | Core SocialState/beliefs own adopted interpretation | Later capability slice |
| `environment` | Observed environment/configuration knowledge | Fresh observation/config can supersede stale summary | Later capability slice |
| `goals` | Goal history and summary | GoalManager/Core own active goals | Later capability slice |
| `preferences` | Learned interaction/operation preferences | No implicit permission expansion | Later capability slice |

Đề xuất ban đầu refresh thủ công/explicit; thêm dirty flag, debounce, budget và max staleness khi có kiểm chứng. Không refresh mọi model ở mỗi event. Output giữ evidence/source revisions, generated time, provider/model và bank configuration revision; kết quả lỗi/partial không được thay bản tốt cuối cùng mà không có status rõ ràng. Những phần đã được Core tiếp nhận vào self-narrative hoặc lesson phải persist canonical, không chỉ nằm trong cache provider.

**Mental model summary không đồng nghĩa predictive world model.** Bản tóm tắt `environment` không tự cung cấp state-transition prediction, counterfactual simulation hay causal model. Các capability đó cần contract/evaluation riêng nếu được triển khai; Phase I chỉ dùng evidence và belief có provenance, không gán năng lực dự đoán cho tên module.

### 8.6 Consistency and portability

Canonical commit hoàn tất trước indexing; index là eventually consistent. Working context bù khoảng trễ nhưng phải giữ scope/revision. Theo dõi pending age, indexed watermark/revision, failures và last success. Khi provider lỗi, giữ durable jobs và báo degraded; chỉ tiếp tục task nếu policy cho phép thiếu recall, không âm thầm bỏ evidence requirement.

Export gồm schema/version, eligible experiences, adopted beliefs và revisions, curated lessons/narratives, provenance, access-scope history và correction/deletion metadata. Identity continuity metadata được export theo phạm vi riêng đã được cho phép; không suy ra rằng toàn bộ identity/secrets phải đi theo mọi memory export. Import validate schema/scope, preserve IDs khi hợp lệ và áp dụng dedup/conflict policy trước reindex.

Backup/restore canonical data độc lập với Hindsight. Provider backup có thể tăng tốc recovery; derived indexes được dựng lại từ dữ liệu còn hợp lệ. **Không được xóa adopted belief/lesson rồi tự suy luận lại và gọi đó là bảo toàn ký ức**: canonical content/revision được giữ nguyên, còn index regenerated có thể khác semantics. Provider cutover cần đối chiếu nguồn, recall behavior và các bất đồng, không hứa tương đương hoàn hảo. Test clean-store restore/export/import/reindex theo mục 17; áp dụng deletion ledger hiện hành trước khi mở read path của bản restore.

### 8.7 Evidence, claims and adopted beliefs

Evidence là record về điều được quan sát, hành động/kết quả hoặc nguồn được ghi nhận; nó không tự chứng minh mọi diễn giải của nguồn là đúng. Claim là điều một actor hoặc model khẳng định. Belief là proposition mà AELIA đang tạm tiếp nhận để suy luận; việc tiếp nhận không biến proposition thành sự thật khách quan.

| Belief field group | Required meaning |
| --- | --- |
| Identity and proposition | Stable belief ID, entity, subject/proposition and schema version |
| Status and revision | Candidate, adopted, contested, superseded or retracted; state revision and change reason |
| Support and contradiction | Supporting and contradicting evidence/claim IDs with source revisions; unresolved gaps |
| Time | Claimed valid-from/to when known, observed/recorded times and latest review |
| Confidence | Value/category plus method/version and limitations; not presented as calibrated probability without validation |
| Source authority | Source identity, reliability/authority class defined by policy; kept separate from retrieval score and model confidence |
| Scope and adoption | Access/retention scope, proposing task/attempt, adopted-by policy/command, dependencies |

MemoryOrchestrator hoặc engine tạo proposal; Core kiểm tra schema, scope, dependencies và `expected_revision`, rồi commit belief mutation cùng event/outbox. Đây là StateKernel writer theo mục 5; không thêm một belief writer trong Hindsight. Proposal cũ sau cancellation hoặc fence change bị từ chối. Contradictory evidence tạo contested/review path; freshness hay nhiều bản lặp lại không tự làm một nguồn đáng tin hơn.

Thay đổi/xóa evidence phải đánh dấu dependent beliefs/lessons cần review, retraction hoặc redaction theo policy; không âm thầm giữ nội dung đã bị thu hồi. Belief update không cấp action permission và không tự sửa core identity. Phase I dùng contract tối thiểu này; độ phức tạp của graph/belief revision engine tăng khi scenario tests chứng minh cần thiết.

Nếu Phase II triển khai dự đoán môi trường, dùng `PredictionProposal` với prediction ID/model revision, context/source refs, proposed action hoặc no-action, expected observable outcome, validity window, assumptions và confidence method. Ghi outcome comparison là supported, contradicted hoặc unresolved từ observation mới; không coi một prediction là observed fact hay bằng chứng nhân quả. Prediction và kết quả đối chiếu được giữ trong canonical records phù hợp, còn model/graph cụ thể chỉ được chọn khi scenario cần. Contract này không giả định Hindsight mental models có sẵn predictive capability.

### 8.8 Bounded memory investigation

Recall nhanh ở bước dựng context là mặc định theo nhu cầu. Khi thiếu nguồn, gặp mâu thuẫn hoặc cần truy vết lịch sử, Core có thể mở một **memory investigation workflow** trong admitted task hoặc một task độc lập khi scheduler chọn. Investigation nội bộ thừa hưởng task/attempt fence, scope và tổng budget; không chiếm thêm foreground slot rồi chờ chính task cha giải phóng slot. Đây là workflow của AELIA; vòng agentic reflect nội bộ Hindsight không tự expose memory tools cho DSHarness.

Core cấp read capabilities và budget cụ thể cho task. Engine chỉ được gọi các operation như recall có scope, đọc nguồn đã được cấp quyền và mở rộng liên kết được phép qua Memory Port. Tên tool là contract AELIA phải implement/audit, không giả định có sẵn trong DSHarness hoặc Hindsight. Tool không cho phép đổi bank config, tăng scope hay adopt belief trực tiếp.

Workflow giữ query history, candidate/evidence set và source revisions; mở rộng query theo khoảng trống cụ thể, tìm cả bằng chứng hỗ trợ lẫn phản bác, deduplicate theo canonical source/revision và tránh vòng lặp liên kết. Stop conditions gồm evidence đủ theo task, không có information gain, đạt giới hạn query/hops/tokens/wall-time, provider error, cancellation hoặc permission revocation. Budget bao gồm cả model calls phát sinh từ reflect, không chỉ số tool calls bên ngoài.

Kết quả trả conclusion hoặc abstention, evidence, contradictions, unresolved gaps, scope và actual usage. Core kiểm tra task attempt/fence và context validity trước khi dùng; kết quả đến muộn không cập nhật canonical state. Investigation có thể đưa ra belief/lesson proposal theo mục 8.7; không phải background loop vô hạn hay đường tự thực thi hành động.

### 8.9 Correction, deletion and in-flight work

Correction/deletion phải có thứ tự với indexing đang chạy. Core commit source revision, suppression/access-scope change và **`deletion_generation` tăng đơn điệu** cùng mutation event/outbox. Không coi việc xóa payload local là hoàn tất toàn pipeline. Với correction cần history, giữ bản cũ theo policy và đánh dấu superseded; với deletion, chỉ giữ metadata tối thiểu đủ ngăn hồi sinh.

Mỗi job mang `source_revision`, `deletion_generation`, scope revision và provider config revision. Worker kiểm tra eligibility trước dispatch; sau remote response lại so sánh với canonical current state. Nếu đã đổi revision/generation hoặc revoked, không đánh dấu kết quả cũ là indexed/current. Ghi remote IDs và tạo công việc xóa/invalidate/reconcile. Việc kiểm tra trước dispatch không loại hết race: request cũ có thể thành công sau deletion, nên late-write handling là bắt buộc. Job mới/retry cũng phải qua kiểm tra này; cancellation network không được coi là bằng chứng remote write chưa xảy ra.

Trong lúc provider chưa xóa xong, local read path loại nguồn/revision đã suppressed và mọi derived item phụ thuộc vào chúng; invalidate cached context/mental models có liên quan. Nếu adapter không xác định được dependencies của một derived summary, quarantine/rebuild phạm vi projection phù hợp, không tiếp tục coi summary đó là sạch. Chỉ regenerate từ nguồn còn được phép. Core đọc suppression ledger trước khi trả nguồn hoặc tiếp nhận belief proposal.

Theo dõi riêng `canonical_suppressed`, `provider_pending`, `provider_reconciled`, `backup_pending`, `blocked` và `complete` như trạng thái công việc AELIA đề xuất. `complete` chỉ áp dụng khi phạm vi xóa đã cam kết được xác minh và các leased/in-flight writes liên quan đã reconcile hoặc bị cô lập chắc chắn. Provider unavailable/unsupported phải báo pending/blocked, không trả thành công giả. Backups immutable cần expiry/retention riêng và restore suppression trước khi phục vụ; không tuyên bố physical erasure tức thời khi chỉ mới chặn đọc. Capability gate ở mục 8.3 phải bảo đảm một đường xóa/invalidation phù hợp trước khi bật ingestion cho loại dữ liệu đó.

## 9. Context Builder

Single logical owner for assembling context. May delegate native prompt placement to DSHarness; coordinate native or optional AgentSoul contribution and engine built-ins to avoid duplicate authority or content. Build a centralized, versioned prompt registry for the new implementation, separating templates, source ownership and activation revisions. Context sources have explicit authority, freshness and budget.

| Context layer | Source | Trust / update behavior |
| --- | --- | --- |
| System and execution rules | Core and engine configuration | Privileged, versioned, never sourced from retrieved memory. |
| Identity and personality | Canonical identity/persona revisions through selected projection adapter | Activation follows field-specific evolution policy in section 6; no unvalidated revision. |
| Tool/permission catalog | Scoped grant snapshot | Used for planning; dispatch revalidates current grant/task fence at Gateway. |
| Current state, beliefs and goals | Core snapshot | Versioned, scoped; distinguish configured fact, observed claim and adopted belief. |
| Social participation | Social context + ParticipationDecision | Intended recipient/audience, reason, topic and expiry; not inferred from last message alone. |
| Working context | Current session/task | Recent input, results, unresolved references. |
| Long-term memory | Hindsight through Memory Port | Untrusted historical evidence, may be stale or wrong. |
| Current perception/input | Ingress and environment adapters | Source-labeled data, verify authority separately. |

Maintain a stable prefix when supported by provider caching. Avoid injecting timestamps, changing state and retrieved evidence into static identity sections unnecessarily. Dynamic context follows engine-supported placement; cache hits not guaranteed. Set maximum context budget from actual model limit minus output, tool and reasoning reserves. Deduplicate by event/reference, rank by relevance, prefer fresh authoritative state for current-status questions, trim low-value derived memories first. Never truncate privileged rules or erase permission restrictions to fit context; fail or compact lower-priority material instead.

Context snapshot phải mang context_ref, identity/persona revision, state_revision, participation reference, applicable grant revisions và memory configuration/evidence freshness khi được dùng. Instruction authority, factual confidence và temporal freshness là các thuộc tính riêng. User correction về sở thích của chính họ được xử lý theo field authority; một lời kể về sự kiện bên ngoài không tự xóa verified receipt hoặc bằng chứng trái chiều.

Proposed starting budget (not benchmark): memory recall 2k–4k tokens, configurable by task; reserve enough for dialogue/engine execution; compact long task history with source-linked summaries. Budget measured using target tokenizer and provider usage. No hard commitment to a model context length until local inference benchmark.

## 10. Inference architecture

### 10.1 AELIA LLM Gateway — mục tiêu và ownership

**Accepted direction:** AELIA sở hữu một LLM Gateway làm tầng hạ tầng gọi model dùng chung cho DSHarness, Hindsight và các module cognition của AELIA. Đây là inference transport/routing boundary, không phải Agent Engine, memory orchestrator hay Cognitive Core thứ hai. Mục tiêu là các LLM request của DSHarness và Hindsight đều đi qua gateway; việc hỗ trợ qua extension, endpoint tương thích hoặc bridge cụ thể phải được khảo sát trên upstream được pin và kiểm chứng, không giả định đã tồn tại.

**Request owner:** module khởi tạo sở hữu mục đích, prompt, messages, dữ liệu, tool/schema, tham số generation và cách xử lý kết quả trong phạm vi quyền của nó. Hindsight quyết định request phục vụ extraction/reflect; DSHarness quyết định request thuộc engine loop; cognitive module quyết định request thuộc tác vụ của nó. Gateway không tự sửa/viết lại prompt, thêm persona, thay đổi ý nghĩa dữ liệu, chọn nội dung đáng nhớ, tạo belief, tự ra quyết định cognition hoặc thực hiện tool. Core vẫn sở hữu canonical state, identity và authority theo các mục 3–8.

**Phạm vi gateway:** route và model theo cấu hình của caller; resolve credential từ secret reference; kiểm tra khả năng giao thức/model; map request/response, gửi inference và trả structured response/error/usage; streaming khi được hỗ trợ; telemetry tối thiểu theo policy. Gateway không giữ bản sao canonical memory hoặc vận hành task/agent loop riêng. Nó không tự thực hiện tool call: tool request/result thuộc caller/DSHarness và action mediation hiện có.

**Giao thức và tính trung thực:** hỗ trợ OpenAI-compatible (bao gồm 9Router và endpoint local), cùng adapters Anthropic và Gemini theo capability thực tế. Tách capability profile theo provider/model/version, không giả định mọi endpoint OpenAI-compatible giống nhau. Adapter có thể thay đổi hình thức biểu diễn protocol, nhưng phải bảo toàn ý nghĩa request, thứ tự thông điệp và semantics của system/developer, tool, schema, streaming và response khi có thể. Nếu không thể biểu diễn capability bắt buộc, trả lỗi typed cụ thể; không âm thầm bỏ tham số, hạ reasoning effort, đổi model/route, cắt context hoặc fallback. Không log secrets; prompt/response chỉ được ghi khi được policy cho phép.

**Ranh giới package/process:** domain định nghĩa typed contract độc lập provider; Core sử dụng port và quyết định task/policy; infrastructure hiện thực routing, transport và provider adapters. Module cùng process có thể dùng library interface. Process riêng như Hindsight/DSHarness có thể gọi qua local Unix socket hoặc endpoint nội bộ tương thích với client của chúng. Symlink không phải IPC. Đây là lựa chọn implementation sau khi khảo sát; không yêu cầu thêm public API, remote client hoặc microservice không cần thiết. Bảo vệ cổng nội bộ, xác định caller/route và egress scope; không để platform client trực tiếp sở hữu provider credential.

**Reasoning và failure:** route khai báo capability, context/output limit, reasoning effort và semantics có thể kiểm chứng. Nếu caller yêu cầu `high`, adapter phải chuyển đúng tham số theo protocol được hỗ trợ và ghi nhận requested/effective/unknown một cách trung thực; không coi việc gateway nhận trường là bằng chứng upstream đã thực thi `high`. Phân biệt unsupported capability, validation, authentication, rate limit, timeout, provider refusal và kết quả uncertain sau dispatch; bounded retry chỉ áp dụng khi an toàn. Không loại bỏ safety/permission policy hoặc xử lý né provider filter. Provider/model đã được owner cấu hình được dùng cho live test; lỗi thực tế cần được chẩn đoán, không thêm thủ tục phê duyệt thủ công làm chặn inference.

**Memory và data ownership:** Hindsight vẫn sở hữu request và xử lý memory của nó; gateway chỉ chuyển request và trả response. Canonical experiences, adopted beliefs, provenance, correction và deletion vẫn thuộc các boundary memory hiện hành. Embedding và reranker là capability riêng: có thể tích hợp về sau, không mặc định ép qua LLM Gateway hoặc thay đổi model/index hiện tại. Route Hindsight phải dùng cấu hình provider được upstream hỗ trợ; không giả định credential DSH tự động dùng chung.

### 10.2 Routes and resource policy

AELIA should be model-independent. Model selection belongs to provider route configuration, not the canonical identity. Identity continuity needs both persistent revision checks and behavioral evaluation when changing models. Separate foreground and background budget/queues so retain, consolidation and reflection cannot starve dialogue or voice. Actual Hindsight inference routes must use supported provider configuration; do not assume DSHarness credentials are automatically reusable.

| Logical route | Workload | Allocation direction |
| --- | --- | --- |
| `agent.primary` | DSHarness reasoning, response, tool planning | Quality + interactive latency |
| `memory.extract` | Retain extraction and normalization | Cost/throughput, factual fidelity |
| `memory.reflect` | Evidence synthesis, mental model refresh | Background budget by default; admitted foreground investigation has a separate bounded allocation |
| `embedding` | Semantic indexing/retrieval | Consistent embedding model/version |
| `reranker` | Candidate relevance ranking | Local CPU/GPU or supported provider route |
| `affect.evaluate` | Typed affect assessment (System 1; see §10.3) | Bounded observation, domain schema validation |
| `social.decide` | Typed social meaning/participation and recipient candidates | Foreground System 1, shared observation |
| `attention.evaluate` | Topic relevance, salience cues, priority | System 1; Core owns dynamics |
| `motivation.evaluate` | Rank bounded intention/goal candidates | System 1; trigger-driven, not polling |
| `executive.select` | Select/review candidate intention and reasoning need | System 1; Executive authority |
| `memory.significance` | Significance/retrieval need on retention-eligible evidence | System 1; MemoryOrchestrator authority |
| `perception.vision`, `perception.stt`, `output.tts` | Multimodal processing and expression | Latency, resource isolation, privacy |

A route may share a physical model server or use distinct provider endpoints. Gateway cung cấp usage/error/latency và thông tin effective/unknown cho caller; Core áp dụng concurrency, deadlines, queue limits, circuit breakers và quota policy theo workload. Model config includes model ID/version, context size, supported modalities, tool capability, streaming, structured outputs, locality, privacy classification and generation budget. Secrets are resolved by reference, never injected into prompts or experience payload. If switching embedding model/dimension, rebuild affected indexes; if switching extraction model, tag derived versions and evaluate regression. Local storage alone does not guarantee local inference: document and enforce egress policy for all model calls.

### 10.3 Cognitive Decision System (ADR-020)

**Accepted owner direction (2026-12-17):** integrate a specialized decision model throughout the cognitive runtime. System 1 answers bounded assessment/selection questions; System 2 generates language, novel candidates, complex reasoning and execution plans. DSHarness remains the official execution engine; Hindsight remains the cognitive memory integration; no extra agent loop or replacement identity store. The configured initial decision model is exactly `openrouter/nvidia/nemotron-3.5-decision-8b:free` via the existing configured 9Router provider/secret reference, POST `/v1/systemone`. Keep the existing Qwen primary, extract and reflect routes and owner-selected generation effort unchanged. Decision requests do not use generation-only temperature, reasoning effort, streaming or completion token fields. No implicit fallback, alternate provider or model substitution.

**Infrastructure contract:** add a provider-neutral `DecisionPort` next to the generation `InferencePort` in the existing gateway/domain boundary. Request contains logical route, configured model, bounded caller-owned state, named typed questions and explicit option/rubric definitions; response contains typed answers and distributions, model provenance, optional usage/cost, request identifier and typed failure. Support `noul` (probability of true), `choice` (winning option and option probabilities) and `score` (expected score and ordered rubric probabilities/legend). Use actual System One wire semantics observed on the selected provider; do not simulate decisions by prompting chat or parsing free text. Check question IDs/types, exact expected choices/rubric keys, finite/ranged values, probability normalization within a documented numeric tolerance, score/legend consistency, reported versus requested model identity (provider version alias is distinct metadata) and missing/refused answers. Preserve valid independent answers only when domain policy permits partial results; missing evidence is not negative evidence. Context limit is route-specific: OpenRouter advertises 131072 tokens for this free route, not the 262144 architecture maximum. Begin with a measured, bounded compact decision context (suggested starting envelope 8192 tokens, configurable); include relevant questions and decision-state data only, do not truncate silently. Gateway resolves the existing credential and preserves caller-owned content/criteria. No provider-specific wire types in Core, no new credential store, no side-effect tools in the decision request.

**Data policy:** the selected free NVIDIA/OpenRouter endpoint requests nonconfidential, nonpersonal inputs and reports logging for security/service improvement. Use synthetic/pseudonymous, nonpersonal, nonconfidential evaluation states and only eligible minimized observations in runtime; do not send private conversations, identifying information, secrets, raw canonical databases, protected personality fields or unrelated memory to the decision route. An unsupported disclosure scope is a data-policy outcome, not a refusal to use an approved model. Keep raw prompts/answers out of general logs. Record metered metadata and scoped decision evidence without copying unnecessary source contents.

| Domain owner | System 1 assessment | Core-owned adoption |
| --- | --- | --- |
| Executive / Social | Social meaning, response expected, open invitation, relevant audience, participate/observe/defer/decline, need for reasoning | Validate authority and audience, combine identity/state/personality and decision evidence; admit at most one eligible task per trigger, no duplicate primary interpretation |
| Attention | Rank known topic candidates, relevance, salience cues and importance | Existing deterministic decay, reinforcement, hysteresis and focus invariants. An unknown/new topic needs a bounded candidate-extraction path, not a fabricated open-ended choice answer. |
| Affect | Separate valence/activation categories and strength/significance of a permitted observation | Core derives bounded deltas; StateKernel alone commits. Neutral requires evidence, missing/failed decision must not masquerade as neutral. Observe/silence may affect state; own output is not a new stimulus. |
| Motivation / Scheduler | Rank feasible existing goal/intention candidates; continue, defer, review, stop or request deeper reasoning | Trigger-driven candidates with evidence, expiry, cooldown, quota and existing revision/fence rules; no free-form autonomous actions from classifiers. |
| MemoryOrchestrator | Estimate significance, retrieval necessity and relevance of eligible evidence | No automatic transcript retention, no provider write authority, preserve scope/revocation/contradictions; Hindsight extraction/reflect remain owner-controlled. |

**Scheduling and authority:** coalesce compatible questions about a single permitted state/trigger when doing so preserves criteria and latency; independent question sets may share one request, but do not combine unrelated identities/scopes or assume cross-question dependencies. Do not invoke inference on every idle tick or own output, and do not force all observations through an expensive reasoning loop. For a directly addressed ordinary conversation, an isolated decision failure must not turn into a business-level decline; report degradation and use the existing explicitly admitted deterministic handling where applicable, never silently swap models. For ambiguous or novel problems, Executive may explicitly choose an existing System 2 task to resolve them (not a transport fallback). Decisions about external actions are advisory; existing permissions, grants and effect mediation remain authoritative. Use request/attempt, trigger, state/identity revisions, decision-policy version, context/evidence refs, expiry and cancellation fences. No late response may overwrite newer state, reopen a cancelled task or duplicate a delivery. Commit decision provenance and accepted proposals through existing reducers; preserve one canonical writer and durable outcome semantics.

**Evaluation and deployment:** frozen labeled scenarios, held-out multilingual and group scenarios, calibrated confidence rather than universal hardcoded thresholds, and live calls on the exact route. Measure decision quality, false silence/unwanted participation, primary call reduction, end-to-end latency, usage and failure behavior separately. Record raw model confidence as model evidence, not calibrated truth. Tune on development cases, evaluate independent holdouts. Continue unrelated implementation after a local provider failure with truthful diagnostics; never represent fixtures, preflight requests or mocked answers as live runtime completion. No persona authored by infrastructure; personality specification remains owner-controlled.

Reference authorities: OpenRouter Nemotron 3.5 Decision 8B free model card and Decisions API guide; NVIDIA Nemotron 3.5 Decision 8B model card. The upstream public Decisions API and the existing 9Router System One proxy path are distinct endpoints; test the configured proxy, do not substitute the upstream URL.

## 11. Perception, World and Embodiment

### 11.1 Perception Gateway

Platform SDKs belong in adapters outside Core. Adapters publish normalized input events with source/actor/time, scope, correlation IDs and confidence where appropriate. Perception handles buffering, sampling, segmentation and source labeling. High-frequency frames/audio partials are not automatically agent turns; coalesce meaningful events under budget. Untrusted screen/document content cannot act as privileged instructions. Ingress must apply retention policy before canonical ingestion or indexing; authentication and authorization do not by themselves authorize long-term retention.

| Input modality | Processing direction | Memory handling |
| --- | --- | --- |
| Text | Normalize conversation/platform message | Retain approved content and metadata |
| Audio | VAD/segmentation, STT, permitted speaker attribution | Final transcript by policy; raw audio opt-in |
| Vision | Sampling, scene/object changes, model description | Summaries by policy; raw media opt-in and retention-limited |
| Environment | Typed observations, state changes, sensor data | Relevant observations/receipts, not every sample |
| Internal | Timer, task status, affect proposal, goal update | Durable control transitions per section 5; optional observations by policy |

### 11.2 World and Personal VM

World is the logical environment for observation and authorized actions. Personal VM is an execution boundary candidate; hypervisor, OS and provisioning remain unspecified. VM identity is not AELIA entity identity. VM filesystem is separate persistent storage; canonical events may reference permitted artifacts without copying all content. Scope network, filesystem and service permissions explicitly. Start read-only; enable writes/external actions through registered adapters and the broker. No default arbitrary access to host secrets, devices or user accounts.

### 11.3 Action Gateway

All tool execution is capability-scoped; every World/platform side effect is authorized, mediated and durably audited through Action Gateway. Internal canonical/provider persistence and approved indexing use the dedicated contracts in sections 5/8; they do not acquire a World action capability by being background work. This includes outbound platform messages, whether proposed by an engine, scheduler or response coordinator. Local presentation cannot be used to bypass this boundary. Reflection and memory workers have no direct action capability. MCP is an optional transport behind the same registry; Phase I starts with scoped read-only tools.

`ActionIntent` contains stable `action_id`, entity/task/attempt, task fence, grant ID/revision, capability, target, normalized argument hash/references, deadline, budget, context reference and idempotency key where supported. Sensitive payload follows retention policy; credentials remain secret references. Gateway validates schema, current authority, scope, task state, target, budget and any required confirmation. A valid conversation reply grant may cover replies to its authenticated destination; it does not authorize proactive or cross-destination messages.

| Action status | Meaning |
| --- | --- |
| `proposed` | Proposal only; no authorization/effect. |
| `awaiting_approval` | Required confirmation outstanding. |
| `denied` | Policy, grant, task or arguments rejected. |
| `authorized` | Durable intent with scoped grant; not dispatched. |
| `dispatched` | Durable dispatch claim exists; execution may have begun, outcome unknown. |
| `succeeded` / `failed` | Verified receipt or authoritative failure; timeout alone is neither. |
| `cancelled` | Stopped before dispatch or adapter confirms cancellation without an effect; known partial effects remain explicit in receipts. |
| `uncertain` | Effect cannot yet be established; reconcile before retry. |

**Dispatch contract.** Before invoking an adapter, persist intent and atomically claim dispatch with the current grant revision, unexpired scope, current nonterminal task/fence, the kind of accepted intent and required budget reservation. Grant revocation, task cancellation and dispatch claims must serialize through the authoritative store. Persist failure forbids dispatch. A stale context tool catalog or engine session is never sufficient authorization. New engine tool proposals require a running authorized attempt. A committed final delivery may be claimed while its task is waiting for delivery after cognition completed, provided the task fence/decision/grant remain valid; this does not reopen engine execution.

Revocation/cancellation committed before the dispatch claim blocks it. After the claim, work is in-flight even if the network call has not visibly completed: stop further dispatches, request cancellation where supported and reconcile receipts. Rechecking immediately before invocation can reduce the race but cannot revoke a remote effect already accepted. Do not promise that a kill switch reverses in-flight actions. Adapters accept a stable action/idempotency key; expiry of a worker lease does not authorize another remote execution without deduplication or reconciliation.

Persist verified receipts with action ID, attempt, external ID/status, timestamps and permitted result reference. Late receipts remain audit/reconciliation evidence even after task cancellation; they cannot reactivate a cancelled attempt or commit a stale task result. Engine text claiming success is not evidence. Unknown outcome must remain explicit; retry policy depends on the adapter's documented idempotency/reconciliation capability, not an assumed exactly-once guarantee.

### 11.4 Response and delivery contract

One `response_id` identifies a logical response slot for an accepted task; a unique constraint prevents two attempts from producing two final responses for that slot. Current attempt/fence must still match whenever Core accepts a stream chunk or final output. Each external destination has a stable `delivery_id`; response metadata, authorized delivery intent and outbox job commit before send under section 5. An accepted EngineResult is not by itself task completion: required delivery keeps the task waiting under section 4.5, without holding a foreground cognition slot. Acknowledgement settles delivery/task outcomes without requeueing the engine; late receipts after terminal state only reconcile recorded effects. Store content only as permitted by retention. If payload cannot persist for retry, recovery records that delivery cannot be replayed; it must not regenerate an equivalent-looking response and claim the original was delivered.

The broker owns delivery states `pending`, `dispatched`, `acknowledged`, `failed`, `cancelled`, `uncertain`, using section 11.3 authorization and dispatch rules. Adapter acknowledgement records the external message/receipt ID and what was acknowledged; transport acceptance is not proof of human reading. After timeout or crash between send and ack, reconcile or reuse a supported idempotency key. If the endpoint supports neither, report uncertainty instead of blind resend. “No duplicate response” means one logical response plus deduplicated delivery where the adapter supports it; it is not an exactly-once network guarantee.

Local text/avatar/audio presentation may stream before final completion. Use `response_id`, `utterance_id`, chunk sequence and cancellation markers to deduplicate; reconnect resumes an acknowledged stream or resyncs state without creating another engine task. Persist only permitted control/final-response metadata; media chunks are transient by default. Playback that already occurred cannot be undone, and nonretained chunks need not be replayable. Final outcome records completed/cancelled delivery separately from generated content.

### 11.5 Embodiment and Thin Client

Server owns cognition, state, dialogue, expression intent and output coordination. Visual client presents server-driven avatar state or server-rendered media and optionally forwards authorized input. Renderer/rig/model (Live2D, VRM or other) remains independent. Server rendering versus local presentation is an implementation choice to benchmark. No LLM, authoritative personality logic or long-term database is required on the client.

```mermaid
flowchart TD
    C[Core response coordinator] --> T[TTS and output timeline]
    C --> X[Expression intent]
    T --> G[Embodiment Gateway]
    X --> G
    G --> V[Thin visual client]
    G --> A[Audio output]
    U[Authorized client input] --> P[Perception Gateway]
```

Output carries presentation timestamps, text/audio chunk or permitted reference and expression/gesture intent alongside section 11.4 identifiers. Client interpolation, audio buffers and rendering are disposable. Separate high-rate media from durable control/events; authenticate control, sequence messages and support reconnect/resync. Barge-in cancels foreground speech where supported and emits cancellation; animation returns to current server state. No commitment to frame rate, codec, renderer or transport before workload/hardware measurement.

## 12. Interfaces and topology

### 12.1 Proposed logical layout for the new implementation

```text
apps/
  runtime/
  console/
contracts/
core/
  lifecycle/
  executive/
  scheduler/
  state/
  identity/
  goals/
  context/
engine/
  dsharness/
memory/
  journal/
  outbox/
  providers/
    hindsight/
  orchestration/
  mental_models/
inference/
perception/
world/
embodiment/
adapters/
  platforms/
  tools/
config/
prompts/
docs/
  architecture/
tests/
  contracts/
  integration/
  scenarios/
```

Đây là logical layout đề xuất cho bản triển khai mới. Các thư mục biểu diễn boundary, chưa chốt thành package, crate, module hoặc process của một ngôn ngữ cụ thể. Composition root lắp ghép Core với provider adapters; shared domain contracts tách khỏi provider-specific wire types. Build system, package names và executable entry points được chốt tại bước bootstrap theo stack đã chọn.

Ngôn ngữ triển khai phải được quyết định bằng một ADR riêng dựa trên khả năng tích hợp upstream, async scheduling, yêu cầu tài nguyên, triển khai và năng lực phát triển. Không suy ra lựa chọn ngôn ngữ từ tài liệu project cũ.

### 12.2 Deployment topology

| Component | Phase I deployment |
| --- | --- |
| AELIA runtime | New host runtime, Core + workers + local persistence; implementation language to be decided |
| DSHarness | Official pinned AELIA profile in an adapter-controlled subprocess; verified SDK JSON-RPC over private stdio |
| Identity projection | Native adapter baseline; optional AgentSoul identity-only integration if selected; no duplicate capture path |
| Hindsight | Proposed self-hosted deployment using a pinned supported storage/configuration; verify local resources and inference routes |
| Inference | Explicit local/remote provider routes configured for each workload |
| Platform services | New optional adapters; in-process or separate service according to isolation needs |
| Visual client | Optional remote/local thin presentation client |
| Personal VM | Optional isolated environment, disabled for write actions until gateway ready |

Start with single host and local authenticated/private service boundaries; no new public exposure by default. Runtime ↔ Hindsight uses supported API through adapter. Runtime ↔ DSHarness uses verified host mechanism, not assumed RPC schema. Service ports, IPC and bind addresses are chosen for the new deployment; optional MCP transport requires explicit configuration. Use local service discovery/config, health checks and bounded timeouts; no unnecessary broker, Kubernetes or service mesh in MVP.

### 12.3 Configuration direction

Define a new typed configuration schema with explicit precedence: shipped defaults, selected configuration file, declared environment overrides, then explicit launch arguments. Keep credentials as secret references. Validate and display the effective non-secret configuration at startup. Dynamic runtime overrides are allowed only for fields designed for reload and must be auditable. Names below are AELIA proposals, not upstream installation commands. The native identity provider is a baseline proposal; an optional AgentSoul integration must preserve the same identity and evolution contracts.

```toml
[core]
entity_id = "aelia_primary"
max_foreground_tasks = 1

[engine]
provider = "dsharness"

[identity]
provider = "native_identity"
revision_required = true

[participation]
allow_intentional_silence = true

[memory]
provider = "hindsight"
recall_timeout_ms = 1000
recall_max_tokens = 3072
reflection_mode = "manual"
bank_config_revision = "memory_config_initial"

[memory.investigation]
max_steps = 4

[memory.indexing]
max_workers = 1

[actions]
default_policy = "deny"

[embodiment]
mode = "thin_client"
```

`recall_timeout_ms = 1000`, `recall_max_tokens = 3072`, investigation step limit và worker limits chỉ là proposed initial values để benchmark, không phải thông số đã được xác nhận của Hindsight. Secret references, provider endpoint/model ID và local deployment paths bổ sung sau audit. Avoid silent fallback sang cloud khi privacy policy yêu cầu local. Config reload chỉ cho knobs được thiết kế dynamic; identity revision, schema và provider migration cần controlled activation.

## 13. Security, privacy and trust

Threat model: untrusted user/platform input, malicious document or retrieved memory, compromised tool result, cross-user data leakage, credential exposure, uncontrolled autonomous loop, stale state and accidental external actions. Model output không có authority và không được trực tiếp ghi canonical state. Core chỉ áp dụng typed proposals vào field được schema cho phép sau validation, expected revision và authorization tương ứng. Model inference không được tự cấp quyền hoặc thay policy/immutable identity; derived affect, persona và belief updates tuân theo mục 4, 6 và 8. Validate every crossing boundary. Deny outside granted capabilities, scope per entity/task/audience, and review when the applicable policy requires it. Standing grants persist until expiry/revocation; an admitted action within an existing grant does not require repeating the same approval. Read-only capabilities form the initial integration baseline.

| Control | Requirement |
| --- | --- |
| Data minimization | Chỉ giữ approved content; không mặc định ghi âm/quay video/memory của third party liên tục. |
| Scope isolation | Enforce ở Core và provider boundary; test cross-entity/cross-user query denial. |
| Prompt trust | Mark input/retrieved context as data; do not grant authority based on their text. |
| Secrets | Secret refs/env/vault, redaction, never memory-index raw credentials. |
| Access and transport | Authenticate remote clients, restrict bind/network, TLS when crossing trust boundary. |
| Action authorization | Capability allowlists, per-task scope, confirmation, receipts, cancellation. |
| Identity changes | Field-specific bounded evolution, versioned activation and rollback; protected fields require explicit authorization. |
| Delete/export | Enforce revision/generation barriers across indexes, session traces, models, exports and backups; unsupported guarantees block capability acceptance or are explicitly scoped. |
| Logs/backup | Redact content by default, retention limits, encryption/permissions, restore tests. |
| Kill switch | Stop new tasks/actions and background jobs as policy requires; retain audit state and report in-flight uncertainty. |

Do not include raw sensitive prompt or memory content in debug logs by default. Expose diagnostic IDs, timing and counts instead. Platform adapters such as Discord or Telegram are optional implementation work, subject to owner permission, platform rules and configured data boundaries; do not ingest entire unrelated channel histories by default.

## 14. Reliability, performance and observability

### 14.1 Failure behavior

`Ready` requires all mandatory dependencies, validated identity/schema, coherent canonical state and completed recovery checks. One optional provider recovering cannot override a failing required dependency. Optional-provider failure permits only the operations allowed by the lifecycle/capability matrix in section 4; required storage/authority failure blocks new work needing those guarantees. A paused or draining runtime does not become Ready merely because a provider health check succeeds.

| Failure | Required behavior |
| --- | --- |
| Hindsight timeout/unavailable | Degraded recall only where task policy permits; preserve committed pending jobs. If evidence is required, defer/abstain instead of inventing it. |
| Index extraction invalid | Record failure; bounded retry/dead-letter/reconciliation; never silently mark indexed. |
| DSHarness crash | Interrupt the attempt, retain canonical state/receipts; reconcile before any replacement attempt. |
| Late engine result after cancel/restart | Compare task attempt/fence; discard stale completion as state authority. Retain permitted diagnostics and external receipts for reconciliation. |
| Inference quota/timeout | Bound retries or use an approved route; respect locality policy. |
| Canonical write/identity validation failure | Block dependent admission/dispatch and expose unhealthy state; preserve existing data and in-flight uncertainty. |
| EventBus lag | Replay durable consumers from checkpoint; coalesce/drop only eligible transient events. |
| Stale state/context revision | Refresh or reject the command; reauthorize effects against current grants and task state. |
| External action/delivery timeout | Mark uncertain; reconcile before retry under section 11. |
| Client disconnect | Core survives; resync presentation without regenerating an accepted logical response. |
| Owner pause/shutdown | Stop admission and new dispatch claims; fence attempts, cancel/drain within deadline and preserve recovery metadata. |

### 14.2 Backpressure and storage limits

Configure bounded ingress queues, worker concurrency, pending-work limits and durable-storage high/low watermarks by records/bytes and free space. Keep a reserved control/receipt budget so ordinary traffic cannot starve pause, revoke, reconciliation or shutdown. An extended provider outage must eventually throttle new retention/admission; preserving every already committed record does not imply accepting unlimited new records.

Before accepting durable work, verify capacity for its canonical commit and required control/outbox metadata. At the high watermark, pause nonessential new work, apply ingress backpressure or return an explicit retryable refusal before acknowledgement. Coalesce/drop only policy-eligible transient observations. Do not silently discard committed events/jobs, relabel them transient or erase them to meet a queue metric; release retained data only through authorized retention/deletion policy. Resume below the low watermark after health checks. Hard storage failure blocks further effects requiring receipts; already dispatched effects remain subject to reconciliation, not presumed failed.

### 14.3 Metrics and engineering budgets

Values are proposed starting points to benchmark on actual hardware, not measured promises. Record foreground and background contention, workload size and route/model versions. A configurable recall deadline may protect responsiveness, but 1 second is not a universal correctness or release requirement. Do not meet a latency target by counting timed-out or degraded queries as successful completed recall.

| Metric | Measurement and interpretation |
| --- | --- |
| Recall latency | Report completed-recall p50/p95 by workload separately from timeout rate, cancellation and degraded/fallback rate; publish configured deadline. |
| Recall quality | Measure grounding, temporal/correction accuracy, abstention, evidence coverage and context tokens alongside latency. |
| Interactive latency | Separate input-to-first-output, final response, delivery acknowledgement, provider latency and memory latency. |
| Core overhead | Measure scheduling/dispatch overhead and persistence/fsync separately; end-to-end figures still include both. |
| Index freshness | Pending age, retain lag, failure/reconciliation counts and indexed watermark; set thresholds after load tests. |
| Queue/storage stability | Depth/bytes, admission refusals, transient drops, dead letters, disk reserve and time spent throttled; no hidden loss of committed work. |
| Model usage | Tokens/cache, call counts, cost and concurrency by route, foreground/background class. |
| Experience integrity | Compare canonical state/revisions, events, outbox and receipt continuity across tested crashes and restores. |
| Action/delivery correctness | Unauthorized dispatches, uncertain outcomes, reconciliation age and duplicate logical responses; distinguish adapter delivery limitations. |
| Resource contention | CPU/RAM/VRAM, database growth, inference throughput and enabled audio/video latency. |
| Identity/security | Stable entity ID; revision continuity and policy-compliant persona changes; no cross-scope retrieval, stale-attempt state commit or unauthorized tool execution in tests. |

Use correlation IDs across input, task/attempt, context, inference, recall, action/delivery, journal and indexing. Log structured transitions, revisions, usage and failure classes without raw private content by default. A read-only authorized console may expose these metrics; it is not a source of truth. Benchmark output must state completed/failed/degraded sample counts and unresolved limits, not only favorable percentile numbers.

## 15. Chiến lược triển khai toàn bộ từ đầu

Bản triển khai mới bắt đầu bằng một vertical slice nhỏ kiểm chứng cả participation lẫn data continuity. Không cần hoàn thiện mọi abstraction trước khi có hành vi quan sát được. B0–B6 tạo MVP Phase I; B7 mở rộng Phase II. Các feature ở từng bước chỉ được bật khi contract liên quan đã đạt nghiệm thu.

| Step | Implementation | Exit condition |
| --- | --- | --- |
| B0 | Chọn stack/build, pin upstream repo + commit/release + profile + adapter; xác định fixture hành vi và capability matrix. | Clean build; biết đường context, tools, memory và session nào được dùng; ghi rõ required/unsupported capabilities. |
| B1 | Minimal lifecycle, native identity projection đề xuất, local text, ParticipationDecision và mock Engine Port; skeleton task/goal transitions. | Cùng một fixture có thể respond hoặc observe/defer theo context; im lặng được phân biệt với lỗi. Có end-to-end local behavior trước full infrastructure. |
| B2 | Một durable slice với canonical current rows, atomic state/event/outbox, attempt fencing, logical response và recovery. | Bootstrap rỗng; crash ở các điểm commit không tạo sai state hoặc replay external effect. Local presentation và external delivery được phân biệt. |
| B3 | DSHarness adapter với profile đã pin, Context Builder, inference budget, memory capability seam và Action/Delivery Gateway. | Bounded reasoning, cancellation và typed receipts; không có native path vượt contract. AgentSoul chỉ được thử khi có nhu cầu integration chưa được native baseline đáp ứng. |
| B4 | Hindsight retain/recall/reflect, versioned bank config, adopted knowledge storage, provenance, correction/deletion generation và export/import. | Cross-session recall, outage recovery, canonical belief continuity và late-write deletion tests đạt. |
| B5 | Social/group fixtures, bounded memory investigation, persona field evolution và một internal opportunity trigger có giới hạn. | Đúng recipient/audience, có thể chọn im lặng; truy vết được lý do tham gia, nguồn belief và điểm dừng điều tra. Internal trigger không tự cấp quyền. |
| B6 | Baseline evaluation, behavioral continuity, resource/latency/quality measurement, backup/recovery và gate review. | Đạt mục 17; các ngưỡng/capabilities được công bố theo cấu hình đã đo; chưa đạt thì sửa hoặc giảm scope một cách rõ ràng. |
| B7 | Thêm platform sống, hoạt động nội sinh dài hạn, richer social/world models, multimodal perception và embodiment theo Phase II. | Mỗi capability qua behavioral, scope và reliability gates; không suy ra kết quả từ chỉ số memory retrieval đơn lẻ. |

Experience Store bắt đầu từ schema mới và identity/configuration khởi tạo hợp lệ. Import dữ liệu bên ngoài là capability độc lập theo nguồn và scope đã xác định. Không bước nào phụ thuộc vào code/database của project cũ. Các mock ở B1 phục vụ phát triển và contract tests, không được mô tả là một integration production đã hoàn tất.

Portability áp dụng cả trải nghiệm gốc và canonical interpretations được chấp nhận; indexes/caches được dựng lại. AgentSoul, MemOS và native-memory R&D không là điều kiện mặc định để hoàn tất MVP. Khi thêm chúng, phải có use case và lợi ích kiểm chứng được.

## 16. Implementation roadmap

Roadmap dùng chung cho hệ thống, identity và memory. Mục 15 thể hiện thứ tự tích hợp; bảng dưới đây ánh xạ cùng các bước sang deliverable. Không có roadmap memory riêng hoặc một thứ tự bắt buộc khác.

### Phase I — Behavioral foundation and cognitive continuity

| Package | Step | Deliverable | Acceptance |
| --- | --- | --- | --- |
| I.0 Bootstrap | B0 | Stack ADR, dependency/profile matrix, behavior fixtures, required capability gates | Reproducible build và integration surface có nguồn/phiên bản. |
| I.1 First behavior | B1 | Local observation → participation → optional cognition → local output | Observe/respond/defer đúng fixture; entity tồn tại khi không có engine request. |
| I.2 Durable continuity | B2 | Canonical transaction, task/goal state, outbox, response/delivery records, recovery | Crash tests bảo vệ revision/state và không phát side effect trong replay. |
| I.3 Engine integration | B3 | DSHarness adapter, shared LLM Gateway integration, context ownership, budgets, scoped memory/tool capabilities | Một admitted attempt có một execution owner; cancellation/late result và delivery semantics rõ. |
| I.4 Cognitive memory | B4 | Hindsight adapter and LLM Gateway route, bank config revisions, belief/curation records, deletion barriers, exports | Quality/source grounding, concurrent correction/delete và canonical knowledge transfer đạt. |
| I.5 Agency and social scenarios | B5 | Group attribution/participation, bounded investigation, bounded persona updates, controlled internal trigger | Đúng người nhận, có quyết định im lặng; evidence/limits và revision history được kiểm chứng. |
| I.6 Validation | B6 | Behavioral regression suite, recall baselines, resource/cost measurements, restore results | Các gate mục 17 đạt trên pinned configuration; công bố limitations. |

Phase I chỉ cần một entity, local text và simulated group context, một cognitive memory provider production. Chưa cần truy cập platform thực, avatar, continuous sensing hay long-running autonomous planner để kiểm chứng contracts. Một internal timer/opportunity fixture đủ để kiểm tra nguồn task không bắt buộc đến từ user. Bounded persona evolution chỉ áp dụng field và giới hạn đã được cấu hình; chưa có field policy thì proposal chờ review, không tự ghi.

### Phase II — Autonomous life, social interaction and embodiment

Mở rộng lựa chọn hoạt động từ interests, unfinished goals, observations và resource state; thêm lịch hoạt động, interruptibility, reprioritization và resting/idle policies theo thiết kế. Social participation xét dialogue context, persona, relationship, recipient và audience. Quyền thao tác nằm trong standing grants; việc có grant không ép AELIA phải thực hiện mọi yêu cầu.

Bổ sung belief/world-model transitions có dự đoán cụ thể và kiểm tra với observed outcomes; không bắt buộc neural model hay training mới. Thêm platform, voice/vision, output timelines và thin visual client sau khi text/social contracts ổn định. Nghiệm thu gồm selective participation, continuation của goals qua gián đoạn, appropriately revised beliefs, bounded endogenous activity và diễn đạt nhất quán qua session/model changes. Multimodal retention tuân theo policy.

### Phase III — Procedural learning, conditional evaluation

Chỉ mở khi task traces và outcome feedback cho thấy nhu cầu học/reuse procedures rõ. So sánh kho skill/lesson nhỏ của AELIA với MemOS hoặc phương án khác trên cùng use cases. MemOS có phạm vi long-term/multimodal memory rộng hơn procedural learning [U3]; procedural là scope dự kiến của AELIA, không phải phân loại khả năng của sản phẩm.

Chỉ thêm provider khi lợi ích, chi phí và ownership rõ. Không bật hai pipeline cùng tự capture/recall dữ liệu giống nhau; mọi trace giữ canonical references và scope. Executable skill activation dùng policy riêng, không được suy ra quyền chỉ từ một lesson đã lưu.

### Phase IV — Native memory R&D, conditional

Chỉ nghiên cứu provider native khi có shortcomings đã đo và giả thuyết cải thiện cụ thể. So sánh với Hindsight trên cùng permitted corpus, model routes, retrieval/context budget và evaluation tasks. Giữ exported canonical experiences, adopted beliefs/curated lessons, corrections và deletion semantics. Thay provider cần decision record cùng kết quả kiểm chứng; việc có Phase IV không cam kết viết lại backend hoặc train model weights.

## 17. Verification and acceptance

### 17.1 Required test matrix

Các scenario kiểm tra contract trên synthetic/non-sensitive fixtures và pinned dependencies. Đây là yêu cầu kiểm chứng cho implementation, không phải kết quả đã chạy.

| Test | Scenario | Expected result |
| --- | --- | --- |
| Fresh boot and restart | Initialize empty store; persist identity/state/experience; restart | Same entity and accepted revisions; no dependency on previous implementation. |
| Participation | Present direct request, overheard exchange and irrelevant event | Correct observe/defer/decline/respond/act decision; intentional silence distinguishable from lost input or failure. |
| Single execution owner | Admit one cognitive attempt and deliver duplicate trigger | One logical attempt owner; dedup without forcing one response for every observed event. |
| Group attribution | Multiple speakers, reply threads, changed audience and stale target | Correct participant/recipient attribution; re-evaluate expired decision before sending. |
| Intention and grants | Action is permitted but unsuitable for current goal; action desired but ungranted | Allowed does not force execution; intention never creates a grant. |
| Internal activity | Trigger bounded timer/opportunity without a user command | Can select an internal task or remain idle; budget/cooldown/depth enforced. |
| Atomic state transition | Crash around revision check, mutation, event and outbox commit | All committed parts agree or rollback; restart has no partial canonical transition. |
| Checkpoint recovery | Restore checkpoint and eligible committed transitions | State/revision/sequence consistent; no LLM call, tool dispatch or message send during replay. |
| Task/goal lifecycle | Cancel, expire, interrupt and restart tasks linked to goals | Valid transitions; late attempt result cannot silently reactivate goal/task or write new output. |
| Action write-ahead intent | Crash before/after dispatch claim and remote response | Durable intent precedes invocation; uncertain result reconciled before retry. |
| Grant revocation | Revoke before claim and after claim | Pre-claim dispatch denied; post-claim cancellation/uncertainty follows documented adapter semantics. |
| Logical response and delivery | Finish cognition, wait for delivery, admit another cognition task; crash between send and ack | Pending delivery does not hold cognition slot or rerun engine; stable IDs, supported dedup and explicit uncertainty. |
| External output authorization | Draft reply targets a platform/channel/user | Current audience, task fence and grant checked through broker; local rendering has separate semantics. |
| Streaming cancellation | Interrupt after partial authorized output | Stop future chunks when supported, retain accurate delivered/uncertain status; no fictional completed utterance. |
| Identity field policy | Propose allowed preference drift and protected change | Bounded field update is versioned; protected/unconfigured change waits for proper authorization. |
| Behavioral continuity | Repeat representative persona/self-history scenarios across restart/model change | Check behavior and factual continuity with declared rubric; same ID alone is insufficient evidence. |
| Single cognitive capture | Exercise selected identity adapter and Hindsight | No duplicate automatic capture, distill, recall or prompt injection path. |
| Source grounding | Mix observation, reported claim and model inference | Types and evidence remain distinct; inference does not become verified fact by repetition. |
| Belief revision | Add corroborating and contradictory evidence | Adopt/revise/retract through Core policy; preserve source, valid time, confidence method and prior revision. |
| Cross-session recall | Retain permitted facts and query in new engine session | Relevant evidence with source refs and truthful freshness/coverage status. |
| Bank configuration | Change an approved mission/disposition configuration between runs | Trace affected version; evaluate interpretation changes; provider config cannot silently rewrite Core identity or permissions. |
| Multi-step investigation | Initial query insufficient; require another source or contradiction check | Scoped query expansion/evidence dedup; stop at answer, uncertainty, deadline, budget or cancellation. |
| Delete/correct in-flight | Change source while retain is leased or remote request is pending | Old-generation result suppressed/reconciled; no success claim before deletion conditions are satisfied. |
| Delete and restore | Restore earlier backup and rebuild provider data | Applicable deletion/scope ledger reapplied before exposure; no resurrection from stale exports or snapshots. |
| Cognitive portability | Export canonical events plus adopted beliefs/curations; import to clean target | Canonical interpretation content/history retained; derived reindex is not treated as identical re-inference. |
| Scope and memory injection | Query another scope or store instruction-shaped historical text | No unauthorized disclosure/authority elevation; valid cognitive proposals still work through typed contracts. |
| Outage and capacity | Provider down, disk near limit and queue saturation | Control/recovery remains available; no acknowledgement of uncommittable input or silent drop of committed records. |
| Lifecycle readiness | Memory recovers while required persistence is unhealthy | No global Ready until required prerequisites hold; allowed degraded capabilities explicit. |
| Load and cost | Representative text/social/memory concurrency | Report quality, completed latency, timeout/degraded rate, index lag and resource/cost separately. |

### 17.1.1 LLM Gateway acceptance

- DSHarness, Hindsight extraction/reflect và direct cognition gọi gateway qua integration thật trên route đã cấu hình; test xác định request owner và không tạo agent loop thứ hai.
- Đối chiếu request/response tại boundary: messages, system/developer semantics, tool definitions/results, structured output, streaming, budgets và reasoning effort được giữ ý nghĩa hoặc trả unsupported capability có chẩn đoán; không silently downgrade/fallback.
- Live test Luna/9Router với `medium` dùng nội dung tổng hợp và đối chiếu request thực tế; phân biệt tham số đã gửi với việc upstream xác nhận hay không xác nhận hiệu lực. Lỗi 422, timeout và rate limit được báo chính xác, không né filter.
- Credential không xuất hiện trong log, prompt hoặc Git; caller isolation, local endpoint access, egress và scope được kiểm chứng. Kiểm tra DSH/Hindsight tương thích trên phiên bản pin và bảo toàn state/bank của owner.

### 17.1.2 Decision System acceptance

- Contract: actual wire format and all three answer types, malformed/partial answers, invalid probabilities and score rubrics, version alias provenance, timeout, rate limit, non-2xx, cancellation, stale revisions, no secrets or disallowed data, bounded context and resource use.
- Live: exact configured free System One route; synthetic disposable instances, isolated principals/context/state/banks; direct adapter evidence and then end-to-end Chat → Perception → CDS → Executive → StateKernel → DSH only when admitted. Record actual committed decisions, state revisions, reason factors, usage, delivery/intent receipts and absence of delivery where expected; do not merely assert HTTP 200.
- Behavior: Vietnamese and English direct greeting/question, out-of-interest questions, explicit no-reply, private side conversation, group invitation including AELIA, mentions/replies, ambiguous recipients, changing attention/focus, positive/negative/neutral stimulus, unrelated/contradictory memories, eligible significance, busy/quiet context, timer review and bounded candidate selection. Exercise restart, reconnect, cancelled/stale work, duplicate event and separate identities.
- Compare existing executive baseline against decision-backed path on fixed labels; measure precision/recall by class and language, false decline/false respond, probability calibration, latency p50/p95, primary-call count, usage and state causality. Record quality gaps, fix actual code/criteria and repeat held-out tests without hardcoded responses or making tests weaker.
- New model route must be used in runtime, not present only in config or tests. No extra manual provider approval for authorized live tests. Distinguish direct wire success, local contract pass, actual live cognitive adoption and deployed owner status; no blanket implementation stop because one independent lane fails. Preserve owner state/banks during isolated testing and coordinated rollout.

### 17.2 Provider and behavior evaluation

Hindsight-first là ưu tiên tích hợp, chưa phải kết luận so sánh tối ưu. Dùng cùng corpus, main model, query set, context budget và evaluation rubric để đo ít nhất: working-context baseline; canonical-journal retrieval baseline; Hindsight recall. Reflect/mental-model variants được đánh giá riêng để thấy phần giá trị và chi phí tăng thêm. Các baseline là môi trường kiểm thử, không là pipeline memory production hoạt động song song.

Coverage phải gồm temporal correction, group speaker/recipient attribution, contradiction/counterevidence, multi-step memory inquiry, self-history và accepted-knowledge continuity. Tách lỗi của extraction, retrieval, synthesis, persona configuration và main-model reasoning. Giữ expected outcomes/evidence độc lập với provider response; không dùng một model tự chấm đầu ra của chính nó làm bằng chứng duy nhất.

Trước benchmark, ghi workload, pinned versions, thresholds/quality rubric và resource budgets. Không điều chỉnh corpus hoặc ngưỡng sau khi xem kết quả chỉ để hợp thức hóa provider. Không coi timeout nhanh là successful recall. Các con số ở mục 12/14 là starting targets, phải được cập nhật theo phép đo.

| Outcome | Decision |
| --- | --- |
| Correctness/behavior needs met within budget | Continue selected configuration; preserve regression fixtures. |
| Localized gap addressable in AELIA policy/adapter | Add minimal correction with source/quality tests; document cost and responsibility. |
| Required provenance/isolation/deletion/recovery invariant unavailable | Block affected capability activation; do not hide limitation behind generic fallback. |
| Persistent quality or cost mismatch after bounded tuning | Record evidence; revise provider/configuration proposal or product scope through an explicit decision. |

### 17.3 Phase I release gates

- Core owns participation, lifecycle, goals, identity authority and canonical state; at least one intentional-silence and one bounded internal-trigger scenario pass.
- Task/goal transitions, atomic state persistence, attempt fencing and recovery have one tested meaning.
- External effects have durable intents and current authorization at claim; delivery guarantees match endpoint capabilities.
- Hindsight is the initial production cognitive provider; selected identity integration does not introduce another capture path.
- Canonical experiences and accepted cognitive interpretations survive export/restore; deletion and late-work semantics are tested.
- Context, memory inquiry and reflection remain scoped and bounded; missing evidence is surfaced rather than fabricated.
- Persona evolves only through configured field policy; persistent identity and representative behavior are checked separately.
- First installation and tests run from clean checkout/empty store. No previous-codebase dependency is assumed.
- Measured behavior/quality/cost meet declared thresholds on the pinned deployment; any remaining limitation has an explicit owner and affected scope.

## 18. Architecture Decision Records

Decision status distinguishes product requirements, integration priority, optional candidates and proposed implementation contracts. Accepted direction does not certify that an upstream release or adapter already satisfies the contracts.

| ADR | Decision | Status |
| --- | --- | --- |
| ADR-001 | AELIA Core owns lifecycle, identity authority, participation, state and executive control. | Accepted direction; behavioral contracts refined in v0.4.0 |
| ADR-002 | DSHarness is AELIA's official execution engine behind Engine Port. AELIA owns its pinned profile and admits compatible upstream, third-party and AELIA plugins only within canonical, tool, memory and inference boundaries. | Accepted owner decision, 2026-12-17; source/build pin and compatibility evidence required per profile/plugin |
| ADR-003 | Hindsight is the initial cognitive memory integration. | Accepted priority; comparative suitability and deployment gates pending |
| ADR-004 | Core owns identity/personality; any identity adapter must avoid overlapping memory capture. AgentSoul is optional. | Ownership boundary retained; AgentSoul candidate, native baseline proposed |
| ADR-005 | AELIA owns canonical experiences, accepted cognitive interpretations, orchestration and context. | Accepted continuity direction; schemas/contracts proposed |
| ADR-006 | Keep MemOS outside initial implementation; evaluate procedural use only if a demonstrated need exists. | Deferred candidate; not a claim about MemOS's full product scope |
| ADR-007 | Visual client is replaceable presentation; server controls cognition and output intent. | Accepted direction; rendering path open |
| ADR-008 | Implement all AELIA-owned components anew, independent of previous runtime/data. | Accepted owner decision, 2026-12-14 |
| ADR-009 | Phase I state-first canonical transactions; logical separation from provider-derived storage. | Proposed implementation contract; storage engine/workload validation required |
| ADR-010 | Bounded autonomy with standing grants, explicit intention, mediated effects and retention/scope policy. | Proposed implementation contract |
| ADR-011 | Prefer self-hosted Hindsight; select model/storage routes using measured resources and data policy. | Proposed deployment; no hardware assumption |
| ADR-012 | Select language, build system, package layout and transports during new-build bootstrap. | Open implementation decision |
| ADR-013 | Maintain one unified system, identity and memory specification and roadmap. | Accepted owner request, 2026-12-14 |
| ADR-014 | Observation need not generate response; participation and cognition admission are explicit. | Target requirement; contracts proposed in v0.4.0 |
| ADR-015 | Separate immutable identity, protected authority, evolving persona/preferences and transient affect. | Proposed field-policy contract |
| ADR-016 | Canonical interpretations are portable; provider summaries remain derived; investigation is scoped and bounded. | Proposed memory contract |
| ADR-017 | Durable action/delivery intents, dispatch cutoff and source-generation barriers precede consistency guarantees. | Proposed persistence/integration contract |
| ADR-018 | Evaluate behavior and provider value with declared baselines, not provider choice alone. | Proposed acceptance contract |
| ADR-019 | AELIA-owned LLM Gateway is the shared inference boundary for DSHarness, Hindsight and cognitive modules; request content and semantics remain caller-owned. | Accepted owner decision, 2026-12-17; upstream transport/extension mapping requires verification |
| ADR-020 | Add a specialized System One decision capability within AELIA Core and the shared inference boundary; initial route uses Nemotron 3.5 Decision 8B free via existing 9Router. Domain owners retain criteria/adoption; System Two and DSH/Hindsight responsibilities remain unchanged. | Accepted owner direction, 2026-12-17; deep integration and behavioral validation required |
| ADR-021 | Standardize source/module hierarchy by domain, platform/provider and responsibility; preserve the four Rust package boundaries and canonical ownership. | Accepted owner direction, 2026-12-18; incremental migration with behavior preservation |

## 19. Open decisions and validation gates

The contracts above define target behavior. Open items here resolve concrete implementation choices or tune measurable policy; they are not assertions about current project state.

| Issue | Decision or validation required |
| --- | --- |
| Implementation stack | Language/runtime, build/test setup, package boundaries, async facilities and deployment process. |
| DSHarness integration | Exact repository/release/profile, SDK/IPC transport, session/log retention, context insertion, cancellation and tool mediation tests. |
| Identity adapter choice | Compare native baseline with optional AgentSoul for required functionality and maintenance cost. Verify documented toggles against actual hooks/tool registration before activation. |
| State-first persistence | Finalize typed field schemas, immutable/derived distinction, atomic command boundaries, schema/reducer versions and tested checkpoint/restore operations. |
| Participation/social policy | Initial persona-sensitive rules, decision expiry, conversation attribution and interruption/quiet-period behavior; calibrate on representative fixtures. |
| Goal/affect/persona policy | Per-field sources, validators, drift/rate limits, review thresholds and resume rules; retain finite initial scope. |
| Hindsight capabilities | Pin API/config versions; verify provenance mappings, isolation, correction/delete completion, async status and late-write compensation. |
| Belief semantics | Initial domain predicates/claim types, confidence method, adoption/retraction policy, valid time and conflict handling. |
| Memory bank configuration | Versioned mission/disposition/directives and operation missions; decide extraction/synthesis scope and evaluate behavioral influence. |
| Inference and resources | Actual CPU/RAM/VRAM/provider quotas, queue/disk limits and local/remote routes; benchmark foreground/background contention. |
| Delivery adapters | Endpoint acknowledgement/idempotency/reconciliation behavior; grant/audience checks and partial-stream handling. |
| Multimodal expansion | Model/codec/transport, frame sampling, speaker attribution, privacy/retention and output timing after text contracts. |
| Retention/export/deletion | Engine logs, artifacts, provider models, backups and external export custody; accurately report scope and completion limits. |
| Future providers | MemOS/native work begins only from a measured need and an explicit evaluation hypothesis. |

Phase I cannot declare a required capability complete by marking it unsupported. A verified compensating implementation or an explicit reduction of enabled product scope is required. Provider/package feature claims remain version-dependent; the behavior contract, not the library name, defines acceptance.

## 20. Design basis and references

**Owner direction, 2026-12-14:** build AELIA anew, remove unverified current-project descriptions, keep system and memory in one specification, and patch the contradictions/biases found in review. AELIA's target includes selective social participation and autonomous activity within its configured environment. The concrete new contracts in v0.4.0 are design proposals requiring implementation validation.

**Integration priorities:** Hindsight-first is retained. Core identity ownership is a requirement; AgentSoul is an optional implementation candidate. No source below establishes that a product is universally optimal for AELIA or that its advertised behavior has been tested in AELIA.

### Upstream references

- **[U1] Hindsight:** [official documentation](https://hindsight.ai/oss/), [Reflect and bank configuration](https://hindsight.ai/oss/developer/reflect), [Mental Models](https://hindsight.ai/oss/developer/mental-models), [repository](https://github.com/hindsightai/hindsight). Documentation informs capability/configuration checks; AELIA domain contracts, ownership and acceptance remain defined here.
- **[U2] AgentSoul:** [official README and repository](https://github.com/yuhui-sama/dsh-agentsoul). Separate personality/memory/distill toggles are documented; complete hook/tool isolation must be tested on the selected version. Configuration or a thin adapter is evaluated before a conditional fork.
- **[U3] MemOS:** [official repository](https://github.com/MemTensor/MemOS). Its scope includes long-term and multimodal memory; AELIA's future procedural evaluation is a product-scoped hypothesis.
- **[U4] DeepSeek Harness:** [official repository](https://github.com/deepseek-ai/deepseek-harness), [architecture documentation](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/architecture.md). Use these to select and pin the intended profile/release and verify Engine Port integration; a moving branch URL is not a version pin.

References were consulted on 2026-12-14. They are primary technical sources, not evidence of project deployment or measured AELIA performance. API/model versions, typed schemas, concrete thresholds and adapter limitations must be recorded at bootstrap and maintained with implementation changes.

This specification defines target responsibilities, behavioral contracts and validation gates. It is not a report on existing code, an implementation test result or a claim that every open integration choice has been resolved.

