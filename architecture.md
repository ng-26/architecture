# Community SNS アーキテクチャ設計書

## 目次

1. [システム概要](#1-システム概要)
2. [設計方針](#2-設計方針)
3. [C4ダイアグラム](#3-c4ダイアグラム)
   - [Level 1 — System Context](#level-1--system-context)
   - [Level 2 — Container](#level-2--container)
   - [Level 3 — Component（Post Service）](#level-3--componentpost-service)
   - [Level 3 — Component（Rule / LLM Judge Service）](#level-3--componentrule--llm-judge-service)
4. [DDDドメインモデル](#4-dddドメインモデル)
   - [Bounded Context](#bounded-context)
   - [Community集約](#community集約)
   - [Post集約](#post集約)
   - [Domain Services / ACL](#domain-services--acl)
5. [通信設計](#5-通信設計)
6. [インフラ構成](#6-インフラ構成)
7. [設計判断まとめ](#7-設計判断まとめ)

---

## 1. システム概要

Twitterライクなテキストベース SNS。すべてのユーザーはいずれかのコミュニティに属し、コミュニティごとに独自の投稿ルールを設定できる。

**主要機能:**

- テキスト投稿・タイムライン閲覧
- コミュニティ作成・参加・ロール管理
- コミュニティルールの定義（禁止コンテンツのモデレーションだけでなく、特定時間の投稿制限(BeReal風)や、文体縛り(七五調など)のスタイル制約も含む）
- LLMと静的チェッカーによるルール評価（モデレーション違反と、単なる形式・スタイルエラーの分離）
- モデレーター・管理者によるレビューフロー
- ユーザーの異議申し立て

---

## 2. 設計方針

| 方針 | 内容 |
|---|---|
| クラウド非依存 | マネージドサービスを使わずOSSで代替。どのインフラでも動く |
| 疎結合 | サービス間はイベント駆動で繋ぎ、直接依存を排除 |
| 型安全 | サービス間通信はgRPC + Protobufで型を強制 |
| Onion Architecture | Ports & Adaptersパターンを採用。ドメイン層を外部依存から完全に隔離しDDDを保護 |
| テスタビリティ (Fake) | DBやLLM等の外部依存はインターフェース(Port)化し、テスト時はFake(偽実装)を注入して高速化 |
| LLM抽象化 | ACL（腐敗防止層）でLLMの詳細をドメインから隔離。モデル変更の影響ゼロ |
| シンプルさ優先 | イベントソーシングは不採用。監査ログテーブルで十分な要件を満たす |

---

## 3. C4ダイアグラム

C4モデルはシステムを4つの視点（Context / Container / Component / Code）で記述する手法。
視点を変えながら段階的に詳細化していく。

### Level 1 — System Context

システムと外部アクターの関係を示す最も粗い粒度の図。
「誰が何のためにこのシステムを使うか」「外部との境界はどこか」を明確にする。

**登場人物:**

- **ユーザー** — 投稿・閲覧・コミュニティ参加を行う一般利用者
- **コミュニティ管理者** — コミュニティのルール設定・メンバー管理・モデレートを行う
- **LLM API** — ルール逸脱検知に使用する外部AI。Ollama（セルフホスト）またはClaude APIを差し替え可能

```mermaid
C4Context
  title System Context — Community SNS

  Person(user, "ユーザー", "投稿・閲覧・コミュニティ参加")
  Person(admin, "コミュニティ管理者", "ルール設定・モデレート")

  System(sns, "Community SNS", "テキストベースSNS\nコミュニティルール管理")

  System_Ext(llm, "LLM API", "Ollama / Claude API\nルール逸脱検知")

  Rel(user, sns, "投稿・閲覧", "REST/HTTPS")
  Rel(admin, sns, "管理・設定", "REST/HTTPS")
  Rel(sns, llm, "判定依頼", "HTTP（非同期）")
```

---

### Level 2 — Container

システム内部をサービス単位で分解した図。
「どんなプロセスが動いていて、どう通信しているか」を示す。

**通信プロトコルの使い分け:**

- クライアント → API Gateway: **REST**（ブラウザ・モバイルから直接呼べる）
- API Gateway → 各Service: **gRPC**（型安全・高速・スキーマ自動生成）
- サービス間の副作用通知: **Message Broker経由の非同期イベント**（直接依存を排除）

**Outbox Pattern:**
Post ServiceはDBへの保存とOutboxテーブルへのイベント書き込みを同一トランザクションで行う。
Outbox WorkerがBrokerへ発行することで「保存されたのにイベントが消えた」を防ぐ。

```mermaid
C4Container
  title Container — Community SNS

  Person(user, "ユーザー / 管理者")

  System_Boundary(sns, "Community SNS") {
    Container(client, "Web / Mobile Client", "", "REST/JSONでAPI Gatewayと通信")

    Container(gateway, "API Gateway", "gRPC-gateway", "REST→gRPC変換\nJWT認証 / レートリミット\nLinkerd経由でmTLS")

    Container(post, "Post Service", "gRPC", "投稿受付・保存\nOutbox Pattern")
    Container(community, "Community Service", "gRPC", "コミュニティ管理\nロール管理 / GetRules RPC")
    Container(feed, "Feed Service", "gRPC", "タイムライン生成\nRedisキャッシュ")
    Container(notification, "Notification Service", "gRPC", "WebSocket / Push通知")

    Container(broker, "Message Broker", "Redis Streams → Redpanda", "非同期イベント配信\nKafka互換・Outbox経由")

    Container(rule, "Rule / LLM Judge Service", "", "ルール評価・LLM判定\nVerdict Router")

    ContainerDb(pg, "PostgreSQL", "DB", "永続化 / Outboxテーブル")
    ContainerDb(redis, "Redis", "Cache", "キャッシュ / レートリミット\n投稿間隔チェック")
    ContainerDb(vector, "pgvector", "PostgreSQL拡張", "LLM類似検索\n過去違反との比較")
    ContainerDb(minio, "MinIO", "S3互換", "オブジェクトストレージ")
    ContainerDb(vault, "HashiCorp Vault", "Secret管理", "APIキー / DB認証情報")
  }

  System_Ext(llm, "LLM API", "Ollama / Claude API")

  Rel(user, client, "利用", "HTTPS")
  Rel(client, gateway, "リクエスト", "REST")
  Rel(gateway, post, "投稿操作", "gRPC")
  Rel(gateway, community, "コミュニティ操作", "gRPC")
  Rel(gateway, feed, "タイムライン取得", "gRPC")
  Rel(gateway, notification, "通知操作", "gRPC")
  Rel(post, community, "GetRules RPC", "gRPC")
  Rel(post, broker, "PostSubmitted", "非同期", "Outbox経由")
  Rel(broker, rule, "PostSubmitted", "非同期")
  Rel(broker, feed, "PostApproved", "非同期")
  Rel(broker, notification, "PostApproved / Rejected", "非同期")
  Rel(rule, llm, "判定依頼", "HTTP")
  Rel(rule, broker, "PostApproved / Rejected", "非同期")
  Rel(post, pg, "読み書き")
  Rel(community, pg, "読み書き")
  Rel(rule, redis, "投稿間隔チェック")
  Rel(rule, vector, "類似検索")
  Rel(gateway, vault, "シークレット取得")
```

---

### Level 3 — Component（Post Service）

Post Serviceの内部コンポーネントを示す図。
DDDのレイヤードアーキテクチャに従い、Application層 → Domain層 → Infrastructure層の順に依存する。
（正確には Onion Architecture / Ports & Adapters を採用し、DBやBrokerへの依存はPortを介して逆転させています）

**ポイント:**

- `SubmitPost UseCase` がオーケストレーションを担い、Domain層を呼び出す
- `Post集約（AR）` がビジネスロジックを持つ。外部インフラには一切依存しない純粋なオブジェクト
- DB永続化やイベント発行は `Port`（インターフェース）に依存する
- テスト時はインフラ層のAdapterを `FakePostRepository` や `FakeEventPublisher` に差し替えることで、高速かつ副作用のないテストが可能

```mermaid
C4Component
  title Component — Post Service

  System_Boundary(post_svc, "Post Service") {
    Component(usecase, "SubmitPost UseCase", "Application層", "ユースケース単位のオーケストレーション")
    Component(aggregate, "Post 集約（AR）", "Domain層", "純粋なドメインロジック\nPostStatus VO / RuleEvaluationResult VO")
    Component(audit, "moderation_logs", "Infrastructure層", "監査ログテーブル\nactor / action / reason / occurred_at")
    
    Component(repo_port, "PostRepositoryPort", "Application層", "永続化のインターフェース (Port)")
    Component(pub_port, "EventPublisherPort", "Application層", "イベント発行のインターフェース (Port)")

    Component(repo_adapter, "PostRepositoryAdapter", "Infrastructure層", "PostgreSQL永続化\nテスト時は FakeRepository に差替")
    Component(pub_adapter, "EventPublisherAdapter", "Infrastructure層", "Brokerへイベント発行\nテスト時は FakePublisher に差替")
  }

  Container_Ext(broker, "Message Broker", "Redpanda")
  ContainerDb_Ext(pg, "PostgreSQL", "DB")

  Rel(usecase, aggregate, "ドメイン呼び出し")
  Rel(aggregate, audit, "ログ記録")
  Rel(usecase, repo_port, "永続化依頼")
  Rel(usecase, pub_port, "イベント発行依頼")
  Rel(repo_adapter, repo_port, "実装 (DIP)")
  Rel(pub_adapter, pub_port, "実装 (DIP)")
  
  Rel(repo_adapter, pg, "読み書き")
  Rel(pub_adapter, broker, "PostSubmitted発行", "非同期")
```

---

### Level 3 — Component（Rule / LLM Judge Service）

ルール評価からLLM判定・Verdict振り分けまでの内部構造。
3段階のフィルタリングでLLM呼び出しコストを最小化する。

**フィルタリング戦略:**

1. **Sync Rule Checker** — Redisで即時判定。投稿間隔・上限・時間帯。NGなら即reject
2. **Embedding Filter** — pgvectorで過去違反との類似度検索。閾値未満はLLMをスキップ
3. **LLM Judge** — 本当に怪しいものだけLLMへ。コスト大幅削減

**ルールの種類と判定境界:**

1. **Sync Rule Checker (静的判定):** 時間帯(BeReal風)、文字数、正規表現など、メタデータや単純文字列の検証。NG時は即座に弾く。
2. **Embedding Filter (類似検索):** 過去のモデレーション違反とのベクトル類似度検索。
3. **LLM Judge (LLM判定):** 七五調などの文体縛り、ロールプレイ、誹謗中傷など、文脈・意味の解釈が必要な検証。

**Verdict Router の挙動:**

| verdict | severity | 扱い | 挙動 |
|---|---|---|---|
| approved | - | - | post.approved イベントを発行 |
| rejected | format_error | スタイル/形式エラー | post.rejected 発行。書き直し要求（ペナルティなし） |
| rejected | moderation_hard | 悪質な違反 | post.rejected 発行。ユーザー通知＆ペナルティ加算対象 |
| flagged | moderation_soft | グレーゾーン | post.flagged 発行。管理者に通知して仮承認 |
| uncertain | - | LLM判定不能 | post.needs_review。人間レビューキューに積む |

```mermaid
C4Component
  title Component — Rule / LLM Judge Service

  System_Boundary(rule_svc, "Rule / LLM Judge Service") {
    Component(sync, "Sync Rule Checker", "Domain Service", "Redisで即時チェック\n投稿間隔 / 上限数 / 時間帯")
    Component(embed, "Embedding Filter", "Domain Service", "pgvectorで類似検索\n過去違反との比較・閾値判定")
    Component(adapter, "LLMJudgeAdapter", "ACL（腐敗防止層）", "RuleJudgePort実装\nOllama / Claude APIを隠蔽")
    Component(router, "Verdict Router", "Application層", "approved / rejected / needs_review\n形式エラー / 悪質違反の分離")
  }

  Container_Ext(broker, "Message Broker", "Redpanda")
  ContainerDb_Ext(redis, "Redis", "Cache")
  ContainerDb_Ext(vector, "pgvector")
  System_Ext(llm, "LLM API", "Ollama / Claude API")

  Rel(sync, redis, "投稿間隔・上限確認")
  Rel(embed, vector, "類似度検索")
  Rel(adapter, llm, "判定依頼・結果変換")
  Rel(sync, embed, "同期NG以外を通過")
  Rel(embed, adapter, "閾値超えのみ通過")
  Rel(adapter, router, "RuleEvaluationResult返却")
  Rel(router, broker, "PostApproved / Rejected / Flagged / NeedsReview", "非同期")
```

---

## 4. DDDドメインモデル

DDDはドメインの関心事を中心に設計する手法。
「何を知っていて何ができるか」をコードの構造として表現する。

C4が「どこで動くか」を示すのに対し、DDDは「何を作るか」を示す。

### Bounded Context

ドメインを意味的に独立した境界で分割したもの。
コンテキスト間はIDのみで参照し、オブジェクトの直接参照は行わない。

```mermaid
graph TB
  subgraph CommunityBC["Community Bounded Context"]
    CA["Community（AR）\nassignRole / ban"]
    ME["Membership\n（Entity）"]
    RO["Role\n（VO）"]
    CA --> ME
    ME --> RO
  end

  subgraph RuleBC["Rule Bounded Context"]
    RA["Rule（AR）\nupdatePrompt / toggle"]
    RT["RuleType\n（VO）"]
    RC["RuleConfig\n（VO）"]
    RA --> RT
    RA --> RC
  end

  subgraph PostBC["Post Bounded Context"]
    PA["Post（AR）\nsubmit / approve / reject"]
    PS["PostStatus\n（VO）"]
    RR["RuleEvaluationResult\n（VO）"]
    CI["CommunityId\n（VO）"]
    AI["AuthorId\n（VO）"]
    PA --> PS
    PA --> RR
    PA --> CI
    PA --> AI
  end

  subgraph DS["Domain Services"]
    RES["RuleEvaluationService\n（Domain Service）"]
    LJA["LLMJudgeAdapter\n（ACL）"]
  end

  CommunityBC -- "CommunityId のみ参照" --> PostBC
  RuleBC -- "CommunityId のみ参照" --> CommunityBC
  PostBC --> RES
  RuleBC --> RES
  RES --> LJA
```

---

### Community集約

コミュニティの設定・メンバー管理・ルール管理を一手に担う集約。
すべての変更は集約ルート（Community）を経由する。管理者が直接Membershipを操作することはできない。

**ロール設計:**

| ロール | スコープ | 主な権限 |
|---|---|---|
| Platform Admin | システム全体 | 全コミュニティ停止・BAN・LLMルール設定 |
| Community Owner | 所属コミュニティ | ルール追加・編集・Moderator任命・コミュニティ削除 |
| Moderator | 所属コミュニティ | 投稿削除・復元・メンバー一時停止・LLM判定ログ閲覧 |
| Member | 所属コミュニティ | 投稿・閲覧（ルール適用対象） |

**Owner設計方針:** Owner は1人のみ（Discordモデル）。移譲機能あり。
複数Owner制は権限競合が発生するため採用しない。

```mermaid
classDiagram
  class Community {
    +CommunityId id
    +String name
    +UserId createdBy
    +assignRole(userId: UserId, role: Role) void
    +ban(userId: UserId, reason: String) void
    +transferOwnership(newOwnerId: UserId) void
  }

  class Membership {
    +UserId userId
    +CommunityId communityId
    +Role role
    +Timestamp joinedAt
  }

  class Role {
    <<Value Object>>
    +String value
    +isOwner() bool
    +isModerator() bool
    +canEditRules() bool
  }

  class CommunityDomainEvents {
    <<Domain Events>>
    MemberJoined
    MemberBanned
    OwnerTransferred
  }

  Community "1" --> "0..*" Membership
  Membership --> Role
  Community ..> CommunityDomainEvents : 発行
```

---

### Rule集約

モデレーションルールや、コミュニティ固有のスタイル（七五調など）・イベント（時間制約など）のルールを定義する集約。
Community集約から独立させることで、ルールのバージョン管理やプロンプトの更新が、メンバー管理のトランザクションに影響を与えないようにする。

**ルールの種類 (RuleType):**
- `MODERATION`: 誹謗中傷やスパムの禁止（違反時はペナルティ）
- `STYLE`: 七五調、関西弁などの文体・形式の制約（違反時は書き直し要求のみ）
- `EVENT`: BeReal風の特定時間帯のみ投稿可能などの制約

```mermaid
classDiagram
  class Rule {
    +RuleId id
    +CommunityId communityId
    +RuleType type
    +String name
    +RuleConfig config
    +String llmPrompt
    +Int version
    +Boolean active
    +updateConfig(config: RuleConfig) void
    +updatePrompt(prompt: String) void
    +toggleActive(active: Boolean) void
  }

  class RuleType {
    <<Value Object>>
    +String value
    isModeration() bool
    isStyle() bool
    isEvent() bool
  }

  class RuleConfig {
    <<Value Object>>
    +Int minIntervalMinutes
    +Int dailyLimit
    +List allowedHours
    +List exactMatchKeywords
  }

  class RuleDomainEvents {
    <<Domain Events>>
    RuleCreated
    RuleUpdated
    RuleDeactivated
  }

  Rule --> RuleType
  Rule --> RuleConfig
  Rule ..> RuleDomainEvents : 発行
```

---

### Post集約

投稿のライフサイクル（投稿→審査→承認/却下）を管理する集約。
Community集約への直接依存を持たず、`CommunityId`（Value Object）のみを保持する。
これによりCommunity集約のロード・変更がPost集約に波及しない。

**状態遷移:**

```
pending → approved  （ルール評価通過）
pending → rejected  （hard違反）
pending → flagged   （soft違反・管理者レビュー待ち）
pending → needs_review （LLM uncertain・人間レビュー待ち）
flagged → approved  （管理者が承認）
flagged → rejected  （管理者が却下）
```

```mermaid
classDiagram
  class Post {
    +PostId id
    +AuthorId authorId
    +CommunityId communityId
    +String content
    +PostStatus status
    +submit() void
    +approve() void
    +reject(result: RuleEvaluationResult) void
    +flag(result: RuleEvaluationResult) void
  }

  class PostStatus {
    <<Value Object>>
    +String value
    isPending() bool
    isApproved() bool
    isRejected() bool
  }

  class RuleEvaluationResult {
    <<Value Object>>
    +String ruleId
    +String severity
    +String reason
    +Float confidence
    isFormatError() bool
    isModerationViolation() bool
  }

  class CommunityId {
    <<Value Object>>
    +String value
  }

  class AuthorId {
    <<Value Object>>
    +String value
  }

  class PostDomainEvents {
    <<Domain Events>>
    PostSubmitted
    PostApproved
    PostRejected
    PostFlagged
    PostNeedsReview
  }

  Post --> PostStatus
  Post --> ViolationResult
  Post --> CommunityId
  Post --> AuthorId
  Post ..> PostDomainEvents : 発行
```

---

### Domain Services / ACL と Fake実装

**RuleEvaluationService（Domain Service）:**
Community集約とPost集約をまたぐルール評価ロジックを担う。
どちらの集約にも属さないビジネスロジックはDomain Serviceに置く。

**Onion Architecture と Fake実装 (Ports & Adapters):**
ドメインロジック（`RuleEvaluationService`）は外部のLLMに直接依存せず、インターフェースである `RuleJudgePort`（Port）にのみ依存します（依存関係逆転の原則）。
これにより、テスト時やローカル開発時には本物のLLMを叩く `LLMJudgeAdapter`（Adapter）の代わりに、決定論的な結果を即座に返す `FakeLLMJudgeAdapter`（Fake）をDIで注入できます。コストや遅延を気にせず、DDDの中心となるドメインロジックのテストを高速に回すことが可能です。

```mermaid
classDiagram
  class RuleEvaluationService {
    <<Domain Service>>
    +evaluate(post: Post, rules: Rule[]) RuleEvaluationResult
  }

  class RuleJudgePort {
    <<Port / interface>>
    +judge(post: Post, rules: Rule[]) RuleEvaluationResult
  }

  class LLMJudgeAdapter {
    <<Adapter / ACL>>
    -llmClient: LLMClient
    +judge(post: Post, rules: Rule[]) RuleEvaluationResult
    -buildPrompt(post, rules) String
    -toEvaluationResult(raw) RuleEvaluationResult
  }

  class FakeLLMJudgeAdapter {
    <<Fake Adapter>>
    -mockResults: Map~RuleId, RuleEvaluationResult~
    +judge(post: Post, rules: Rule[]) RuleEvaluationResult
  }

  class OllamaClient {
    +complete(prompt: String) String
  }

  RuleEvaluationService --> RuleJudgePort
  LLMJudgeAdapter ..|> RuleJudgePort : 本番用実装
  FakeLLMJudgeAdapter ..|> RuleJudgePort : テスト・ローカル用実装
  LLMJudgeAdapter --> OllamaClient
```

---

## 5. 通信設計

### gRPC vs Message Broker の使い分け

| 通信の種類 | プロトコル | 理由 |
|---|---|---|
| クライアント → API Gateway | REST | ブラウザ・モバイルから直接呼べる |
| API Gateway → 各Service | gRPC | 型安全・高速・スキーマ自動生成 |
| Post → Community（GetRules） | gRPC | 投稿時に即座にルールが必要 |
| 投稿承認/却下 → Feed / Notification | Message Broker | 誰が受け取るか関心なし。疎結合 |
| ルール評価依頼 | Message Broker | 非同期で十分。LLMは遅い |

### Choreography vs Orchestration（Saga）

**Choreography（基本方針）:**
各サービスがイベントを受け取り次のイベントを発行する。中央管理者なし。
投稿フロー・タイムライン更新など「失敗しても補償不要」なケースに使う。

**Orchestration / Saga（例外）:**
ユーザー削除・コミュニティ削除など「部分失敗を元に戻す必要がある」ケースに使う。

```mermaid
sequenceDiagram
  participant U as ユーザー
  participant GW as API Gateway
  participant PS as Post Service
  participant CS as Community Service
  participant BR as Message Broker
  participant RS as Rule Service
  participant LJ as LLM Judge
  participant FS as Feed Service
  participant NS as Notification Service

  U->>GW: POST /posts (REST)
  GW->>PS: SubmitPost RPC (gRPC)
  PS->>CS: GetRules RPC (gRPC)
  CS-->>PS: rules[]

  PS->>PS: Post集約.submit()
  PS->>BR: PostSubmitted（Outbox経由）

  BR->>RS: PostSubmitted
  RS->>RS: Sync Rule Checker（Redis）
  RS->>RS: Embedding Filter（pgvector）
  RS->>LJ: LLMJudgeAdapter.judge()
  LJ-->>RS: ViolationResult

  alt approved
    RS->>BR: PostApproved
    BR->>FS: PostApproved
    BR->>NS: PostApproved
    FS->>FS: タイムライン更新
    NS->>U: 承認通知
  else rejected（hard）
    RS->>BR: PostRejected
    BR->>NS: PostRejected
    NS->>U: 却下通知（理由付き）
  else uncertain
    RS->>BR: PostNeedsReview
    BR->>NS: PostNeedsReview
    NS->>NS: 管理者レビューキューに積む
  end
```

---

## 6. インフラ構成

クラウド非依存を実現するためOSSを優先採用。
互換API（S3互換・Kafka互換）を活用することでコードを変えずにクラウドサービスへ移行できる。

| 役割 | 採用OSS | クラウド代替 | 互換性 |
|---|---|---|---|
| コンテナ基盤 | K3s + Helm | EKS / GKE / AKS | Kubernetes互換 |
| Service Mesh | Linkerd | AWS App Mesh | - |
| Message Broker | Redpanda | MSK / Event Hubs | Kafka互換API |
| Object Storage | MinIO | AWS S3 / GCS | S3互換API |
| Secret管理 | HashiCorp Vault | AWS Secrets Manager | - |
| Vector DB | pgvector | AWS OpenSearch | - |
| LLM | Ollama + Llama / Mistral | Claude API | ACLで差し替え |
| 監視 | Prometheus + Grafana | CloudWatch | - |

**移行戦略:**
- Message Broker: Redis Streams（開発初期）→ Redpanda（スケール時）。Kafka互換のためコード変更なし
- LLM: `LLMJudgeAdapter`（ACL）でOllama / Claude APIを切り替え。DIの設定変更のみ
- Object Storage: MinIOはS3互換APIのためSDKもエンドポイント設定のみ変更

---

## 7. 設計判断まとめ

| 判断 | 採用/不採用 | 理由 |
|---|---|---|
| イベントソーシング | **不採用** | 監査ログテーブルで要件を満たせる。運用コスト・GDPRリスクが高すぎる |
| Outbox Pattern | **採用** | DBとBrokerへの書き込みを同一トランザクションに収め、イベント消失を防ぐ |
| gRPCサービス間通信 | **採用** | 型安全・スキーマ自動生成・HTTP/2多重化 |
| Message Broker | **採用（Redpanda）** | Redis Streamsから始めてKafka互換で段階移行 |
| LLM抽象化（ACL） | **採用** | Ollama / Claude APIを切り替え可能。ドメインロジックへの影響ゼロ |
| クラウド非依存 | **採用** | MinIO(S3互換) / Redpanda(Kafka互換) / K3s。どのIaaSにも最小コストで移行可 |
| Community Owner複数 | **不採用** | 権限競合が発生する。Owner1人＋移譲機能で対応 |
| Ruleの独立集約化 | **採用** | ルールがモデレーションだけでなく、コミュニティ独自のスタイル（七五調等）やイベント（時間制約等）など複雑なライフサイクルを持つため。Community集約の肥大化を防ぐ |
| Onion Architecture | **採用** | Port&Adapterによってドメインロジックをインフラから完全に隔離する。DDDの純粋性を守るため |
| テスト用Fakeの導入 | **採用** | LLM APIやDBなどの外部依存をFake実装に差し替え可能にし、テストコストの削減と開発サイクルを高速化するため |
| DDDフル適用 | **Community / Rule / Post集約のみ** | Feed / Notification はCRUDで十分。過剰設計を避ける |
| Choreography | **基本方針** | 投稿フローなど補償不要なケースはイベントを連鎖させる |
| Saga（Orchestration） | **例外採用** | ユーザー削除・コミュニティ削除など部分失敗の補償が必要な場合のみ |
